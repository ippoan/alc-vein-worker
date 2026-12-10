//! 日報 ([`crate::report`]) の「前日の照合」と「前日の覚えの確かめ」の節 (Refs ippoan/alc-app#813)。
//!
//! 端末が送る照合 1 回ごとの記録 (`POST /vein/match-events` → `vein_match_events`) と、worker の study-check が書く
//! 覚えの確かめ (`vein_study_check_events`) の前日分を集計して、メールだけで照合の不調を分析できるようにする。
//! 4 つの節 (端末ごとの成否・点呼ごとの流れ・人ごとの成否・覚えの確かめ) を [`sections`] が組む。**警告には数えない**。
//!
//! 「点呼」は、同じ端末で前の照合から [`ROUND_GAP_SECS`] 秒以内に続いた照合のまとまり。端末は点呼の id を送らないので、
//! 時刻の近さだけで決める。**ログは出さない** (氏名・id を出さない)。

use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::report::{device_name, jst, single_line, Facts};

/// 同じ端末で、前の照合からこの秒数以内の照合は同じ点呼にまとめる
pub const ROUND_GAP_SECS: i64 = 60;

/// 「点呼ごとの流れ」に載せる点呼の上限 (超えた分は件数だけ)
pub const ROUND_LIST_MAX: usize = 100;

const DEVICE_TITLE: &str = "【前日の照合 (端末ごと)】";
const FLOW_TITLE: &str = "【前日の照合の流れ (点呼ごと)】";
const PERSON_TITLE: &str = "【前日の人ごとの成否】";
const STUDY_TITLE: &str = "【前日の覚えの確かめ】";

/// 名簿に名前が無い (削除された・別のテナントの) 乗務員の言い方
const UNKNOWN_NAME: &str = "名簿に無い乗務員";

pub mod sql {
    /// 前日の照合 (古い順)。乗務員の名前は削除済みでも引く (`deleted_at` を見ない。日報の `MISMATCHES` と同じ)。
    /// $1 tenant_id / $2 始め / $3 終わり (captured_at) → captured_at, device_id, mode, expected_employee_id, その名前,
    /// result, slot, slot_employee_id, その名前, via, rule, score, threshold, fv_slot, fp_slot, fv_score, learned_slot,
    /// gray, xg, frames, ident_ms, error。
    pub const MATCH_EVENTS: &str = "SELECT m.captured_at, m.device_id, m.mode, m.expected_employee_id, ee.name, \
                m.result, m.slot, m.slot_employee_id, se.name, m.via, m.rule, m.score, m.threshold, \
                m.fv_slot, m.fp_slot, m.fv_score, m.learned_slot, m.gray, m.xg, m.frames, m.ident_ms, m.error \
         FROM vein_match_events m \
         LEFT JOIN employees ee ON ee.id = m.expected_employee_id AND ee.tenant_id = m.tenant_id \
         LEFT JOIN employees se ON se.id = m.slot_employee_id AND se.tenant_id = m.tenant_id \
         WHERE m.tenant_id = $1 AND m.captured_at >= $2 AND m.captured_at < $3 \
         ORDER BY m.captured_at, m.id";

    /// 前日の認証ログの時刻と端末 (古い順)。`device_id` は `vein_match_events` と同じ書式 (どちらも `X-Device-Id`)。
    /// $1 tenant_id / $2 始め / $3 終わり (created_at) → created_at, device_id。
    pub const SHOT_LOG: &str = "SELECT created_at, device_id FROM vein_auth_shots \
         WHERE tenant_id = $1 AND created_at >= $2 AND created_at < $3 \
         ORDER BY created_at, id";

    /// 前日の覚えの確かめ (古い順)。$1 tenant_id / $2 始め / $3 終わり (created_at) → created_at, device_id, slot,
    /// employee_id, その名前, keep, owner_failed, others_matched, kept。
    pub const STUDY_EVENTS: &str =
        "SELECT s.created_at, s.device_id, s.slot, s.employee_id, e.name, s.keep, \
                s.owner_failed, s.others_matched, s.kept \
         FROM vein_study_check_events s \
         LEFT JOIN employees e ON e.id = s.employee_id AND e.tenant_id = s.tenant_id \
         WHERE s.tenant_id = $1 AND s.created_at >= $2 AND s.created_at < $3 \
         ORDER BY s.created_at, s.id";
}

/// 前日の照合 1 回
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatchEvent {
    pub at: DateTime<Utc>,
    pub device_id: String,
    /// `verify` (1:1) / `identify` (1:N)
    pub mode: String,
    pub expected_id: Option<Uuid>,
    pub expected_name: Option<String>,
    /// `IDENTIFIED` / `NOMATCH` / `ERROR`
    pub result: String,
    pub slot: Option<i32>,
    pub slot_id: Option<Uuid>,
    pub slot_name: Option<String>,
    pub via: Option<String>,
    pub rule: Option<String>,
    pub score: Option<i32>,
    pub threshold: Option<i32>,
    /// 0 = 静脈の層が候補を出さなかった (FV=0)
    pub fv_slot: Option<i32>,
    pub fp_slot: Option<i32>,
    pub fv_score: Option<i32>,
    pub learned_slot: Option<i32>,
    pub gray: Option<i32>,
    pub xg: Option<i32>,
    pub frames: Option<i32>,
    pub ident_ms: Option<i32>,
    pub error: Option<String>,
}

/// 前日の認証ログ 1 件 (撮影をサーバーへ送った回。不一致も入るが、撮影が取れなかった照合は入らない)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShotLog {
    pub at: DateTime<Utc>,
    pub device_id: String,
}

/// 前日の覚えの確かめ 1 回
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StudyEvent {
    pub at: DateTime<Utc>,
    pub device_id: String,
    pub slot: Option<i32>,
    pub employee_id: Uuid,
    pub name: Option<String>,
    /// 消す処理 (照合の後の手入れ・管理者の「合わない覚えを消す」) か、確かめるだけか
    pub keep: bool,
    /// 持ち主に合格しない件
    pub owner_failed: i32,
    /// 他の人とも合う件
    pub others_matched: i32,
    /// 残した件数 (keep のとき返した件数)
    pub kept: Option<i32>,
}

fn is_success(e: &MatchEvent) -> bool {
    e.result == "IDENTIFIED"
}

fn is_nomatch(e: &MatchEvent) -> bool {
    e.result == "NOMATCH"
}

/// 1:1 の照合か
fn is_verify(e: &MatchEvent) -> bool {
    e.mode == "verify"
}

/// 日報に書く名前 (改行を潰す)
fn named(name: &Option<String>) -> String {
    single_line(name.as_deref().unwrap_or(UNKNOWN_NAME))
}

/// 端末ごとに時刻順へ並べた照合 (端末の id の順)
fn by_device(events: &[MatchEvent]) -> BTreeMap<&str, Vec<&MatchEvent>> {
    let mut map: BTreeMap<&str, Vec<&MatchEvent>> = BTreeMap::new();
    for e in events {
        map.entry(e.device_id.as_str()).or_default().push(e);
    }
    for list in map.values_mut() {
        list.sort_by_key(|e| e.at);
    }
    map
}

/// 端末ごとの時刻順の照合を、点呼 (前の照合から [`ROUND_GAP_SECS`] 秒以内の続き) ごとの番号の列にする
fn rounds_of(list: &[&MatchEvent]) -> Vec<Vec<usize>> {
    let mut rounds: Vec<Vec<usize>> = Vec::new();
    for (i, e) in list.iter().enumerate() {
        let joins = i > 0 && (e.at - list[i - 1].at).num_seconds() <= ROUND_GAP_SECS;
        match rounds.last_mut() {
            Some(last) if joins => last.push(i),
            _ => rounds.push(vec![i]),
        }
    }
    rounds
}

/// 枠 `slot` の持ち主の名前。その端末の照合の中で、`at` の番号に近い (手前を先に、無ければ後ろの) 当たりの記録から引く
/// (不一致の回は枠の持ち主を送らないので、同じ日に同じ枠が当たった回があれば名前が分かる)
fn owner_of_slot(list: &[&MatchEvent], at: usize, slot: i32) -> Option<String> {
    let owner = |e: &&MatchEvent| {
        if e.slot == Some(slot) {
            e.slot_name.clone()
        } else {
            None
        }
    };
    list[..=at]
        .iter()
        .rev()
        .find_map(owner)
        .or_else(|| list[at + 1..].iter().find_map(owner))
}

/// 「10番=山田さん」(名前が分からなければ「10番」)
fn slot_text(slot: i32, name: Option<String>) -> String {
    match name {
        Some(n) => format!("{slot}番={}さん", single_line(&n)),
        None => format!("{slot}番"),
    }
}

/// 撮影と照合の値 (値があるものだけ)。「Gray 58・XG 876・1 枚・1.8 秒」
fn shot_text(e: &MatchEvent) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(g) = e.gray {
        parts.push(format!("Gray {g}"));
    }
    if let Some(x) = e.xg {
        parts.push(format!("XG {x}"));
    }
    if let Some(f) = e.frames {
        parts.push(format!("{f} 枚"));
    }
    if let Some(ms) = e.ident_ms {
        parts.push(format!("{:.1} 秒", f64::from(ms) / 1000.0));
    }
    (!parts.is_empty()).then(|| parts.join("・"))
}

/// 点呼の行の頭 (1:1 は本人の名前つき)
fn head(e: &MatchEvent) -> String {
    match (is_verify(e), &e.expected_name) {
        (true, Some(n)) => format!("1:1 {}さん", single_line(n)),
        (true, None) => "1:1".to_owned(),
        (false, _) => "1:N".to_owned(),
    }
}

/// 照合 1 回の言い方。`list[at]` がその回
fn describe(list: &[&MatchEvent], at: usize) -> String {
    let e = list[at];
    let learned = e.learned_slot.map(|s| format!("覚え→{s}番"));
    if is_success(e) {
        let who = match (&e.slot_name, e.slot) {
            (Some(n), _) => format!("{}さん", single_line(n)),
            (None, Some(s)) => format!("{s}番"),
            (None, None) => "持ち主不明".to_owned(),
        };
        let mut notes = Vec::new();
        if let (Some(_), Some(s)) = (&e.slot_name, e.slot) {
            notes.push(format!("{s}番"));
        }
        if let Some(via) = &e.via {
            notes.push(single_line(via));
        }
        if let Some(rule) = &e.rule {
            notes.push(format!("規則 {}", single_line(rule)));
        }
        match (e.score, e.threshold) {
            (Some(s), Some(t)) => notes.push(format!("点数 {s}/合格線 {t}")),
            (Some(s), None) => notes.push(format!("点数 {s}")),
            _ => {}
        }
        notes.extend(shot_text(e));
        notes.extend(learned);
        return if notes.is_empty() {
            format!("成功 {who}")
        } else {
            format!("成功 {who} ({})", notes.join("、"))
        };
    }
    if is_nomatch(e) {
        let layer = |name: &str, slot: Option<i32>, score: Option<i32>| match slot {
            None => None,
            Some(0) => Some(format!("{name}=0")),
            Some(s) => {
                let who = slot_text(s, owner_of_slot(list, at, s));
                Some(match score {
                    Some(p) => format!("{name} {who} (点数 {p})"),
                    None => format!("{name} {who}"),
                })
            }
        };
        let mut parts = Vec::new();
        parts.extend(layer("FV", e.fv_slot, e.fv_score));
        parts.extend(layer("FP", e.fp_slot, None));
        parts.extend(shot_text(e));
        parts.extend(learned);
        return if parts.is_empty() {
            "不一致".to_owned()
        } else {
            format!("不一致 ({})", parts.join(" / "))
        };
    }
    match &e.error {
        Some(err) => format!("エラー ({})", single_line(err)),
        None => "エラー".to_owned(),
    }
}

/// 端末 1 台ぶんの集計
#[derive(Default)]
struct DeviceCount {
    total: usize,
    success: usize,
    nomatch: usize,
    error: usize,
    /// 不一致のうち静脈の層が候補なし (FV=0)
    fv_none: usize,
    /// 不一致のうち静脈の層は候補を出したが点数が足りなかった
    fv_low: usize,
    /// 不一致のうち静脈の層の記録が無い (古いファーム)
    fv_unknown: usize,
    verify: usize,
    verify_ok: usize,
    identify: usize,
    identify_ok: usize,
    /// 指紋互換の層が当てて、不一致になった回 (via = FP)
    fp_only: usize,
}

fn count_device(list: &[&MatchEvent]) -> DeviceCount {
    let mut c = DeviceCount::default();
    for e in list {
        c.total += 1;
        if is_verify(e) {
            c.verify += 1;
            c.verify_ok += usize::from(is_success(e));
        } else {
            c.identify += 1;
            c.identify_ok += usize::from(is_success(e));
        }
        if is_success(e) {
            c.success += 1;
        } else if is_nomatch(e) {
            c.nomatch += 1;
            match e.fv_slot {
                Some(0) => c.fv_none += 1,
                Some(_) => c.fv_low += 1,
                None => c.fv_unknown += 1,
            }
            c.fp_only += usize::from(
                e.via
                    .as_deref()
                    .is_some_and(|v| v.eq_ignore_ascii_case("FP")),
            );
        } else {
            c.error += 1;
        }
    }
    c
}

/// 点呼 1 つ。人ごとの集計に使う値も持つ
struct Round {
    at: DateTime<Utc>,
    line: String,
    /// 点呼の持ち主 (1:1 は本人、1:N は当たった枠の持ち主)。分からなければ `None`
    person: Option<(Uuid, Option<String>)>,
    /// 最初に成功した回の順番 (1 始まり)。成功が無ければ `None`
    first_success: Option<usize>,
}

/// 端末の点呼をすべて組む
fn build_rounds(
    labels: Option<&HashMap<String, String>>,
    devices: &BTreeMap<&str, Vec<&MatchEvent>>,
) -> Vec<Round> {
    let mut out = Vec::new();
    for (device_id, list) in devices {
        let device = single_line(&device_name(device_id, labels));
        for round in rounds_of(list) {
            let first = list[round[0]];
            let time = first.at.with_timezone(&jst()).format("%H:%M");
            let mut line = format!("{time} {device} {}: ", head(first));
            let mut prev_head = head(first);
            for (n, &i) in round.iter().enumerate() {
                if n > 0 {
                    line.push_str(" → ");
                    let h = head(list[i]);
                    if h != prev_head {
                        line.push_str(&format!("{h}: "));
                        prev_head = h;
                    }
                }
                line.push_str(&describe(list, i));
            }
            let in_round = || round.iter().map(|&i| list[i]);
            let first_success = in_round().position(is_success).map(|p| p + 1);
            let person = in_round()
                .find(|e| is_verify(e) && e.expected_id.is_some())
                .and_then(|e| e.expected_id.map(|id| (id, e.expected_name.clone())))
                .or_else(|| {
                    in_round()
                        .find(|e| is_success(e) && e.slot_id.is_some())
                        .and_then(|e| e.slot_id.map(|id| (id, e.slot_name.clone())))
                });
            out.push(Round {
                at: first.at,
                line,
                person,
                first_success,
            });
        }
    }
    out.sort_by_key(|r| r.at);
    out
}

/// 端末ごとの認証ログの時刻 (時刻順)
fn shots_by_device(shots: &[ShotLog]) -> BTreeMap<&str, Vec<DateTime<Utc>>> {
    let mut map: BTreeMap<&str, Vec<DateTime<Utc>>> = BTreeMap::new();
    for s in shots {
        map.entry(s.device_id.as_str()).or_default().push(s.at);
    }
    for list in map.values_mut() {
        list.sort();
    }
    map
}

/// 端末の最初の照合の記録より前の認証ログ (照合の記録が無い端末は全部)。`(件数, 最初, 最後)`
fn unrecorded(
    events: Option<&Vec<&MatchEvent>>,
    shots: Option<&Vec<DateTime<Utc>>>,
) -> Option<(usize, DateTime<Utc>, DateTime<Utc>)> {
    let first = events.and_then(|l| l.first()).map(|e| e.at);
    let list: Vec<DateTime<Utc>> = shots?
        .iter()
        .copied()
        .filter(|t| first.is_none_or(|f| *t < f))
        .collect();
    Some((list.len(), *list.first()?, *list.last()?))
}

/// 全端末の「照合の記録が無い認証ログ」の件数の合計
fn unrecorded_total(
    devices: &BTreeMap<&str, Vec<&MatchEvent>>,
    shots: &BTreeMap<&str, Vec<DateTime<Utc>>>,
) -> usize {
    shots
        .keys()
        .filter_map(|d| unrecorded(devices.get(d), shots.get(d)))
        .map(|u| u.0)
        .sum()
}

fn device_section(
    labels: Option<&HashMap<String, String>>,
    devices: &BTreeMap<&str, Vec<&MatchEvent>>,
    shots: &BTreeMap<&str, Vec<DateTime<Utc>>>,
) -> String {
    let mut ids: Vec<&str> = devices.keys().chain(shots.keys()).copied().collect();
    ids.sort_unstable();
    ids.dedup();
    let mut s = String::new();
    for device_id in ids {
        let name = single_line(&device_name(device_id, labels));
        let shot_count = shots.get(device_id).map_or(0, Vec::len);
        let shot_note = if shot_count > 0 {
            format!(" / 認証ログ {shot_count} 回")
        } else {
            String::new()
        };
        if let Some(list) = devices.get(device_id) {
            let c = count_device(list);
            let mut layers = format!(
                "静脈の層が候補なし (FV=0) {}・候補はあったが点数不足 {}",
                c.fv_none, c.fv_low
            );
            if c.fv_unknown > 0 {
                layers.push_str(&format!("・層の記録なし {}", c.fv_unknown));
            }
            s.push_str(&format!(
                "・{name}: 照合 {} 回 = 成功 {} / 不一致 {} (うち {layers}) / エラー {}{shot_note}\n",
                c.total, c.success, c.nomatch, c.error
            ));
            s.push_str(&format!(
                "  内訳: 1:1 {} 回 (成功 {})・1:N {} 回 (成功 {})\n",
                c.verify, c.verify_ok, c.identify, c.identify_ok
            ));
            s.push_str(&format!(
                "  指紋互換の層だけの当たり (via FP で不一致) {} 回\n",
                c.fp_only
            ));
        } else {
            s.push_str(&format!("・{name}: 照合 0 回{shot_note}\n"));
        }
        if let Some((m, from, to)) = unrecorded(devices.get(device_id), shots.get(device_id)) {
            let hm = |t: DateTime<Utc>| t.with_timezone(&jst()).format("%H:%M").to_string();
            s.push_str(&format!(
                "  照合の記録が無い認証ログ {m} 回 ({}〜{}。照合の記録を送らない古い版の画面だった時間)\n",
                hm(from),
                hm(to)
            ));
        }
    }
    s
}

fn flow_section(rounds: &[Round], unrecorded: usize) -> String {
    let mut s = String::new();
    if unrecorded > 0 {
        s.push_str(&format!(
            "照合の記録が無い認証ログ {unrecorded} 回はここに入っていません (端末ごとの欄を参照)\n"
        ));
    }
    s.push_str(&format!("点呼 {} 回 (同じ端末で前の照合から {ROUND_GAP_SECS} 秒以内の照合を 1 回にまとめています)\n", rounds.len()));
    for r in rounds.iter().take(ROUND_LIST_MAX) {
        s.push_str(&r.line);
        s.push('\n');
    }
    if rounds.len() > ROUND_LIST_MAX {
        s.push_str(&format!(
            "(点呼が多いので、ほかの {} 回は書いていません)\n",
            rounds.len() - ROUND_LIST_MAX
        ));
    }
    s
}

/// 人 1 人ぶんの点呼の集計
#[derive(Default)]
struct PersonCount {
    name: Option<String>,
    rounds: usize,
    first_try: usize,
    later: usize,
    /// 2 回目以降で成功した点呼の、成功までの回数の合計
    later_attempts: usize,
    failed: usize,
}

fn person_section(rounds: &[Round]) -> String {
    let mut people: HashMap<Uuid, PersonCount> = HashMap::new();
    let (mut anonymous_fail, mut anonymous_ok) = (0, 0);
    for r in rounds {
        let Some((id, name)) = &r.person else {
            if r.first_success.is_some() {
                anonymous_ok += 1;
            } else {
                anonymous_fail += 1;
            }
            continue;
        };
        let p = people.entry(*id).or_default();
        if p.name.is_none() {
            p.name.clone_from(name);
        }
        p.rounds += 1;
        match r.first_success {
            Some(1) => p.first_try += 1,
            Some(n) => {
                p.later += 1;
                p.later_attempts += n;
            }
            None => p.failed += 1,
        }
    }
    let mut list: Vec<(String, PersonCount)> =
        people.into_values().map(|p| (named(&p.name), p)).collect();
    list.sort_by(|a, b| b.1.rounds.cmp(&a.1.rounds).then_with(|| a.0.cmp(&b.0)));
    let mut s = String::new();
    for (name, p) in &list {
        let later = if p.later > 0 {
            format!(
                "{} (平均 {:.1} 回)",
                p.later,
                p.later_attempts as f64 / p.later as f64
            )
        } else {
            "0".to_owned()
        };
        s.push_str(&format!(
            "・{name}さん: 点呼 {} 回 / 1 回目で成功 {} / 2 回目以降で成功 {later} / 通らずに終わった {}\n",
            p.rounds, p.first_try, p.failed
        ));
    }
    if anonymous_fail > 0 {
        s.push_str(&format!(
            "・誰か分からない不成功の点呼 {anonymous_fail} 回 (1:N で最後まで通らなかった点呼)\n"
        ));
    }
    if anonymous_ok > 0 {
        s.push_str(&format!(
            "・成功したが枠の持ち主が分からない点呼 {anonymous_ok} 回\n"
        ));
    }
    s
}

/// 覚えの確かめの節の中身。端末ごと・乗務員ごと
fn study_section(labels: Option<&HashMap<String, String>>, events: &[StudyEvent]) -> String {
    #[derive(Default)]
    struct Count<'a> {
        name: Option<&'a str>,
        slot: Option<i32>,
        checks: usize,
        keeps: usize,
        owner_failed: i64,
        others_matched: i64,
        last_kept: Option<i32>,
    }
    let mut devices: BTreeMap<&str, HashMap<Uuid, Count>> = BTreeMap::new();
    let mut sorted: Vec<&StudyEvent> = events.iter().collect();
    sorted.sort_by_key(|e| e.at);
    for e in sorted {
        let c = devices
            .entry(e.device_id.as_str())
            .or_default()
            .entry(e.employee_id)
            .or_default();
        c.name = e.name.as_deref();
        c.slot = e.slot.or(c.slot);
        c.checks += 1;
        c.keeps += usize::from(e.keep);
        c.owner_failed += i64::from(e.owner_failed);
        c.others_matched += i64::from(e.others_matched);
        c.last_kept = e.kept.or(c.last_kept);
    }
    let mut s = String::new();
    for (device_id, people) in &devices {
        s.push_str(&format!(
            "{}\n",
            single_line(&device_name(device_id, labels))
        ));
        let mut list: Vec<&Count> = people.values().collect();
        list.sort_by(|a, b| {
            b.checks
                .cmp(&a.checks)
                .then_with(|| a.name.cmp(&b.name))
                .then_with(|| a.slot.cmp(&b.slot))
        });
        for c in list {
            let who = named(&c.name.map(str::to_owned));
            let slot = c.slot.map(|n| format!(" ({n}番)")).unwrap_or_default();
            let kept = match c.last_kept {
                Some(k) => format!("、残した件の最後の値 {k} 件"),
                None => String::new(),
            };
            s.push_str(&format!(
                "・{who}さん{slot}: 確かめ {} 回 (うち消す処理 {})、悪い件 (持ち主に合格しない {}・他の人とも合う {}){kept}\n",
                c.checks, c.keeps, c.owner_failed, c.others_matched
            ));
        }
    }
    s
}

/// 日報に足す 4 つの節 (先頭の空行つき)。照合が 0 件なら最初の 3 節は「前日の照合はありません」。
/// 覚えの確かめが 0 件なら最後の節は「前日の覚えの確かめはありません」(照合も 0 件なら「前日の照合はありません」)
pub fn sections(facts: &Facts, labels: Option<&HashMap<String, String>>) -> String {
    let mut out = String::new();
    let devices = by_device(&facts.match_events);
    let shots = shots_by_device(&facts.shot_log);
    let unrecorded = unrecorded_total(&devices, &shots);
    if facts.match_events.is_empty() {
        for title in [DEVICE_TITLE, FLOW_TITLE, PERSON_TITLE] {
            out.push_str(&format!("\n{title}\n"));
            if title == DEVICE_TITLE && !shots.is_empty() {
                out.push_str(&device_section(labels, &devices, &shots));
                continue;
            }
            if title == FLOW_TITLE && unrecorded > 0 {
                out.push_str(&format!(
                    "照合の記録が無い認証ログ {unrecorded} 回はここに入っていません (端末ごとの欄を参照)\n"
                ));
            }
            out.push_str("前日の照合はありません\n");
        }
    } else {
        let rounds = build_rounds(labels, &devices);
        out.push_str(&format!(
            "\n{DEVICE_TITLE}\n{}",
            device_section(labels, &devices, &shots)
        ));
        out.push_str(&format!(
            "\n{FLOW_TITLE}\n{}",
            flow_section(&rounds, unrecorded)
        ));
        out.push_str(&format!("\n{PERSON_TITLE}\n{}", person_section(&rounds)));
    }
    out.push_str(&format!("\n{STUDY_TITLE}\n"));
    if !facts.study_events.is_empty() {
        out.push_str(&study_section(labels, &facts.study_events));
    } else if facts.match_events.is_empty() {
        out.push_str("前日の照合はありません\n");
    } else {
        out.push_str("前日の覚えの確かめはありません\n");
    }
    out
}

/// 「この日報の見方」に足す、照合の節の読み方 (照合か認証ログが 1 件以上ある日だけ載せる)
pub fn how_to_read() -> &'static str {
    "・点呼: 同じ端末で、前の照合から 60 秒以内に続いた照合を 1 回の点呼にまとめています。\n\
     ・FV=0: 静脈の層 (指の血管の模様) が、登録のどれも候補に挙げなかった不一致です。\
     FV 10番 は、候補は挙げたが点数が合格線に届かなかったことを表します。FP は指紋互換の層です。\n\
     ・覚え→N番: モジュールがその回の撮影を、N 番の枠の覚え (学習) に書いたことを表します。不一致の回にも書かれることがあり、\
     悪い撮影が覚えに積もると、その人が通らなくなる (FV=0 が増える) ことがあります。\n\
     ・Gray: その回の最後の撮影の明るさ。暗すぎ・明るすぎの撮影は特徴が取れません。\
     XG: 特徴データを作った値 (小さいほど撮影が悪い)。枚: 撮影した枚数。秒: モジュールの照合にかかった時間です。\n\
     ・覚えの確かめ: 登録の覚えの各件を、持ち主の登録と他の人の登録に照らした結果です。\
     「悪い件」は、持ち主に合格しない件と、他の人とも合う件の延べ数です。「うち消す処理」は、悪い件を外して残す処理でした。\n\
     ・認証ログと照合の記録: 認証ログは撮影をサーバーへ送った回で、不一致も入りますが、撮影が取れなかった照合 (時間切れなど) は入りません。\
     照合の記録は照合 1 回ごとの記録で、端末の画面が送ります。数え方が違うので、2 つの件数は一致しません。\
     端末が照合の記録を送り始める前 (古い版の画面) の認証ログは、「照合の記録が無い認証ログ」として別に数えています。\n"
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    fn base(time: &str, device: &str) -> MatchEvent {
        MatchEvent {
            at: at(time),
            device_id: device.into(),
            mode: "identify".into(),
            expected_id: None,
            expected_name: None,
            result: "NOMATCH".into(),
            slot: None,
            slot_id: None,
            slot_name: None,
            via: None,
            rule: None,
            score: None,
            threshold: None,
            fv_slot: None,
            fp_slot: None,
            fv_score: None,
            learned_slot: None,
            gray: None,
            xg: None,
            frames: None,
            ident_ms: None,
            error: None,
        }
    }

    fn ok(time: &str, device: &str, slot: i32, id: Uuid, name: &str) -> MatchEvent {
        MatchEvent {
            result: "IDENTIFIED".into(),
            slot: Some(slot),
            slot_id: Some(id),
            slot_name: Some(name.into()),
            ..base(time, device)
        }
    }

    fn facts(events: Vec<MatchEvent>) -> Facts {
        Facts {
            match_events: events,
            ..Default::default()
        }
    }

    fn study(time: &str, device: &str, id: Uuid, name: Option<&str>) -> StudyEvent {
        StudyEvent {
            at: at(time),
            device_id: device.into(),
            slot: None,
            employee_id: id,
            name: name.map(str::to_owned),
            keep: false,
            owner_failed: 0,
            others_matched: 0,
            kept: None,
        }
    }

    #[test]
    fn nothing_says_so_in_every_section() {
        let text = sections(&Facts::default(), None);
        for title in [DEVICE_TITLE, FLOW_TITLE, PERSON_TITLE, STUDY_TITLE] {
            assert!(text.contains(&format!("\n{title}\n前日の照合はありません\n")));
        }
        // 照合があって覚えの確かめだけ無い日
        let one = facts(vec![base("2026-11-09T22:12:00Z", "kiosk-1")]);
        assert!(sections(&one, None)
            .ends_with("\n【前日の覚えの確かめ】\n前日の覚えの確かめはありません\n"));
        // 照合が無くて覚えの確かめだけある日
        let mut only = Facts::default();
        only.study_events.push(study(
            "2026-11-09T22:12:00Z",
            "kiosk-1",
            Uuid::new_v4(),
            Some("山田"),
        ));
        let text = sections(&only, None);
        assert!(text.contains("\n【前日の照合 (端末ごと)】\n前日の照合はありません\n"));
        assert!(text.contains("\n【前日の覚えの確かめ】\nkiosk-1\n・山田さん: 確かめ 1 回"));
    }

    #[test]
    fn a_round_reads_from_nomatch_to_success() {
        let yamada = Uuid::new_v4();
        let honda = Uuid::new_v4();
        // 7:12 JST = 22:12 UTC の前日
        let events = vec![
            ok("2026-11-09T01:00:00Z", "kiosk-1", 10, yamada, "山田"),
            MatchEvent {
                fv_slot: Some(0),
                fp_slot: Some(10),
                gray: Some(58),
                xg: Some(876),
                frames: Some(1),
                ident_ms: Some(1800),
                ..base("2026-11-08T22:12:00Z", "kiosk-1")
            },
            MatchEvent {
                result: "IDENTIFIED".into(),
                slot: Some(10),
                slot_id: Some(honda),
                slot_name: Some("本多".into()),
                via: Some("FV".into()),
                rule: Some("A".into()),
                score: Some(66),
                threshold: Some(68),
                gray: Some(61),
                xg: Some(1018),
                frames: Some(4),
                ident_ms: Some(200),
                learned_slot: Some(10),
                ..base("2026-11-08T22:12:30Z", "kiosk-1")
            },
        ];
        let text = sections(&facts(events), None);
        assert!(text.contains(
            "07:12 kiosk-1 1:N: 不一致 (FV=0 / FP 10番=本多さん / Gray 58・XG 876・1 枚・1.8 秒) → 成功 本多さん (10番、FV、規則 A、点数 66/合格線 68、Gray 61・XG 1018・4 枚・0.2 秒、覚え→10番)\n"
        ));
        assert!(text.contains(
            "点呼 2 回 (同じ端末で前の照合から 60 秒以内の照合を 1 回にまとめています)\n"
        ));
        // 時刻順: 7:12 の点呼が 10:00 の点呼より先
        assert!(text.find("07:12 kiosk-1").unwrap() < text.find("10:00 kiosk-1").unwrap());
    }

    #[test]
    fn device_counts_split_the_nomatch_kinds() {
        let a = Uuid::new_v4();
        let events = vec![
            ok("2026-11-09T01:00:00Z", "kiosk-1", 10, a, "山田"),
            MatchEvent {
                mode: "verify".into(),
                result: "IDENTIFIED".into(),
                ..base("2026-11-09T02:00:00Z", "kiosk-1")
            },
            MatchEvent {
                fv_slot: Some(0),
                via: Some("FP".into()),
                ..base("2026-11-09T03:00:00Z", "kiosk-1")
            },
            MatchEvent {
                mode: "verify".into(),
                fv_slot: Some(12),
                ..base("2026-11-09T04:00:00Z", "kiosk-1")
            },
            base("2026-11-09T05:00:00Z", "kiosk-1"),
            MatchEvent {
                result: "ERROR".into(),
                ..base("2026-11-09T06:00:00Z", "kiosk-1")
            },
        ];
        let text = sections(&facts(events), None);
        assert!(text.contains(
            "・kiosk-1: 照合 6 回 = 成功 2 / 不一致 3 (うち 静脈の層が候補なし (FV=0) 1・候補はあったが点数不足 1・層の記録なし 1) / エラー 1\n  内訳: 1:1 2 回 (成功 1)・1:N 4 回 (成功 1)\n  指紋互換の層だけの当たり (via FP で不一致) 1 回\n"
        ));
        // 層の記録なしが無ければ書かない
        let events = vec![MatchEvent {
            fv_slot: Some(0),
            ..base("2026-11-09T03:00:00Z", "kiosk-1")
        }];
        let text = sections(&facts(events), None);
        assert!(text.contains("候補はあったが点数不足 0) / エラー 0\n"));
    }

    #[test]
    fn device_names_use_labels_and_fall_back() {
        let mut labels = HashMap::new();
        labels.insert("kiosk-1".to_owned(), "事務所\n端末".to_owned());
        let events = vec![
            base("2026-11-09T03:00:00Z", "kiosk-1"),
            base("2026-11-09T03:00:00Z", "alarm:0123456789abcdef"),
        ];
        let text = sections(&facts(events), Some(&labels));
        assert!(text.contains("・事務所 端末: 照合 1 回"));
        assert!(text.contains("・Vein Station 01234567: 照合 1 回"));
    }

    #[test]
    fn person_counts_first_try_later_and_failed() {
        let yamada = Uuid::new_v4();
        let suzuki = Uuid::new_v4();
        let events = vec![
            // 山田: 1 回目で成功
            ok("2026-11-09T01:00:00Z", "kiosk-1", 10, yamada, "山田"),
            // 山田: 不一致 → 不一致 → 成功 (3 回目)
            base("2026-11-09T02:00:00Z", "kiosk-1"),
            base("2026-11-09T02:00:20Z", "kiosk-1"),
            ok("2026-11-09T02:00:40Z", "kiosk-1", 10, yamada, "山田"),
            // 山田: 不一致 → 成功 (2 回目)
            base("2026-11-09T03:00:00Z", "kiosk-1"),
            ok("2026-11-09T03:00:10Z", "kiosk-1", 10, yamada, "山田"),
            // 鈴木 (1:1): 通らずに終わった。名前が引けない
            MatchEvent {
                mode: "verify".into(),
                expected_id: Some(suzuki),
                expected_name: None,
                ..base("2026-11-09T04:00:00Z", "kiosk-1")
            },
            // 1:N で最後まで通らなかった
            base("2026-11-09T05:00:00Z", "kiosk-1"),
            // 成功したが持ち主が分からない
            MatchEvent {
                result: "IDENTIFIED".into(),
                slot: Some(30),
                ..base("2026-11-09T06:00:00Z", "kiosk-1")
            },
        ];
        let text = sections(&facts(events), None);
        assert!(text.contains(
            "【前日の人ごとの成否】\n\
             ・山田さん: 点呼 3 回 / 1 回目で成功 1 / 2 回目以降で成功 2 (平均 2.5 回) / 通らずに終わった 0\n\
             ・名簿に無い乗務員さん: 点呼 1 回 / 1 回目で成功 0 / 2 回目以降で成功 0 / 通らずに終わった 1\n\
             ・誰か分からない不成功の点呼 1 回 (1:N で最後まで通らなかった点呼)\n\
             ・成功したが枠の持ち主が分からない点呼 1 回\n"
        ));
    }

    #[test]
    fn verify_rounds_lead_with_the_expected_name_and_mix_heads() {
        let yamada = Uuid::new_v4();
        let events = vec![
            MatchEvent {
                mode: "verify".into(),
                expected_id: Some(yamada),
                expected_name: Some("山田".into()),
                fv_slot: Some(14),
                fv_score: Some(40),
                fp_slot: Some(0),
                learned_slot: Some(12),
                ..base("2026-11-09T01:00:00Z", "kiosk-1")
            },
            // 同じ点呼で 1:N に切り替わった回 (頭を付け直す)。名前が無い当たりは枠の番号
            MatchEvent {
                result: "IDENTIFIED".into(),
                slot: Some(30),
                score: Some(70),
                ..base("2026-11-09T01:00:10Z", "kiosk-1")
            },
            MatchEvent {
                result: "IDENTIFIED".into(),
                slot_id: Some(Uuid::new_v4()),
                ..base("2026-11-09T01:00:20Z", "kiosk-1")
            },
            // 1:1 で本人の名前が引けない
            MatchEvent {
                mode: "verify".into(),
                result: "ERROR".into(),
                error: Some("timeout\n".into()),
                ..base("2026-11-09T09:00:00Z", "kiosk-1")
            },
            MatchEvent {
                mode: "verify".into(),
                result: "ERROR".into(),
                ..base("2026-11-09T09:00:10Z", "kiosk-1")
            },
        ];
        let text = sections(&facts(events), None);
        assert!(text.contains(
            "10:00 kiosk-1 1:1 山田さん: 不一致 (FV 14番 (点数 40) / FP=0 / 覚え→12番) → 1:N: 成功 30番 (点数 70) → 成功 持ち主不明\n"
        ));
        assert!(text.contains("18:00 kiosk-1 1:1: エラー (timeout ) → エラー\n"));
        // 山田さんの 1:1 の点呼は、同じ点呼の 2 回目に (1:N の) 成功があるので 2 回目で成功に数える
        assert!(text.contains(
            "・山田さん: 点呼 1 回 / 1 回目で成功 0 / 2 回目以降で成功 1 (平均 2.0 回) / 通らずに終わった 0\n"
        ));
    }

    #[test]
    fn slot_names_come_from_the_nearest_hit_of_the_same_slot() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let nm = |time: &str, fp: i32| MatchEvent {
            fp_slot: Some(fp),
            ..base(time, "kiosk-1")
        };
        let events = vec![
            // 後ろの当たりから引く (20 番は手前に無い)
            nm("2026-11-09T01:00:00Z", 20),
            ok("2026-11-09T02:00:00Z", "kiosk-1", 20, a, "山田"),
            // 手前の当たりが近い方 (20 番は山田から鈴木へ入れ替わった)
            ok("2026-11-09T03:00:00Z", "kiosk-1", 20, b, "鈴木"),
            nm("2026-11-09T04:00:00Z", 20),
            // 当たりが無い枠は番号だけ。ほかの端末の当たりは使わない
            nm("2026-11-09T05:00:00Z", 99),
            ok("2026-11-09T05:00:30Z", "kiosk-2", 99, a, "山田"),
        ];
        let text = sections(&facts(events), None);
        assert!(text.contains("10:00 kiosk-1 1:N: 不一致 (FP 20番=山田さん)\n"));
        assert!(text.contains("12:00 kiosk-1 1:N: 成功 鈴木さん (20番)\n"));
        assert!(text.contains("13:00 kiosk-1 1:N: 不一致 (FP 20番=鈴木さん)\n"));
        assert!(text.contains("14:00 kiosk-1 1:N: 不一致 (FP 99番)\n"));
    }

    #[test]
    fn the_flow_stops_at_the_limit() {
        let events: Vec<MatchEvent> = (0..=ROUND_LIST_MAX as i64)
            .map(|i| MatchEvent {
                at: at("2026-11-09T00:00:00Z") + chrono::Duration::minutes(2 * i),
                ..base("2026-11-09T00:00:00Z", "kiosk-1")
            })
            .collect();
        let text = sections(&facts(events), None);
        assert!(text.contains("点呼 101 回"));
        assert_eq!(
            text.matches("kiosk-1 1:N: 不一致\n").count(),
            ROUND_LIST_MAX
        );
        assert!(text.contains("(点呼が多いので、ほかの 1 回は書いていません)\n"));
    }

    #[test]
    fn the_gap_between_rounds_is_sixty_seconds_per_device() {
        let events = vec![
            base("2026-11-09T01:00:00Z", "kiosk-1"),
            // ちょうど 60 秒は同じ点呼
            base("2026-11-09T01:01:00Z", "kiosk-1"),
            // 61 秒で別の点呼
            base("2026-11-09T01:02:01Z", "kiosk-1"),
            // ほかの端末は別の点呼
            base("2026-11-09T01:00:05Z", "kiosk-2"),
        ];
        let text = sections(&facts(events), None);
        assert!(text.contains("点呼 3 回"));
        assert!(text.contains("10:00 kiosk-1 1:N: 不一致 → 不一致\n"));
    }

    #[test]
    fn study_checks_are_summed_per_device_and_person() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let mut e1 = study("2026-11-09T01:00:00Z", "kiosk-1", a, Some("山田"));
        e1.slot = Some(10);
        e1.owner_failed = 2;
        e1.others_matched = 1;
        let mut e2 = study("2026-11-09T02:00:00Z", "kiosk-1", a, Some("山田"));
        e2.keep = true;
        e2.kept = Some(4);
        e2.owner_failed = 1;
        let mut e3 = study("2026-11-09T03:00:00Z", "kiosk-1", a, Some("山田"));
        e3.keep = true;
        // 返さなかった回は直前の値を残す
        let e4 = study("2026-11-09T03:00:00Z", "kiosk-1", b, None);
        let e5 = study("2026-11-09T03:00:00Z", "kiosk-2", b, None);
        let mut labels = HashMap::new();
        labels.insert("kiosk-2".to_owned(), "二階".to_owned());
        let f = Facts {
            study_events: vec![e3, e1, e2, e4, e5],
            match_events: vec![base("2026-11-09T03:00:00Z", "kiosk-1")],
            ..Default::default()
        };
        let text = sections(&f, Some(&labels));
        assert!(text.contains(
            "【前日の覚えの確かめ】\nkiosk-1\n\
             ・山田さん (10番): 確かめ 3 回 (うち消す処理 2)、悪い件 (持ち主に合格しない 3・他の人とも合う 1)、残した件の最後の値 4 件\n\
             ・名簿に無い乗務員さん: 確かめ 1 回 (うち消す処理 0)、悪い件 (持ち主に合格しない 0・他の人とも合う 0)\n\
             二階\n\
             ・名簿に無い乗務員さん: 確かめ 1 回"
        ));
    }

    #[test]
    fn study_people_with_the_same_count_are_sorted_by_name_then_slot() {
        let (a, b, c) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let mut x = study("2026-11-09T01:00:00Z", "kiosk-1", a, Some("鈴木"));
        x.slot = Some(30);
        let mut y = study("2026-11-09T01:00:00Z", "kiosk-1", b, Some("鈴木"));
        y.slot = Some(20);
        let z = study("2026-11-09T01:00:00Z", "kiosk-1", c, Some("安藤"));
        let f = Facts {
            study_events: vec![x, y, z],
            ..Default::default()
        };
        let text = sections(&f, None);
        let p = |s: &str| text.find(s).unwrap();
        assert!(p("安藤さん") < p("鈴木さん (20番)"));
        assert!(p("鈴木さん (20番)") < p("鈴木さん (30番)"));
    }

    #[test]
    fn people_with_the_same_rounds_are_sorted_by_name() {
        let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
        let events = vec![
            ok("2026-11-09T01:00:00Z", "kiosk-1", 10, a, "鈴木"),
            ok("2026-11-09T02:00:00Z", "kiosk-1", 11, b, "安藤"),
        ];
        let text = sections(&facts(events), None);
        assert!(text.find("・安藤さん").unwrap() < text.find("・鈴木さん").unwrap());
    }

    #[test]
    fn how_to_read_explains_the_new_terms() {
        let text = how_to_read();
        for needle in ["FV=0", "覚え→N番", "Gray", "XG", "60 秒以内"] {
            assert!(text.contains(needle));
        }
    }

    fn shot(time: &str, device: &str) -> ShotLog {
        ShotLog {
            at: at(time),
            device_id: device.into(),
        }
    }

    /// 端末 `device` の認証ログ。日本時間の 9:36 から 10 分おきに `n` 回 (UTC に直した時刻)
    fn shots_from_0936(device: &str, n: i64) -> Vec<ShotLog> {
        let start = at("2026-12-10T00:36:00Z");
        (0..n)
            .map(|i| ShotLog {
                at: start + chrono::Duration::minutes(i * 25),
                device_id: device.into(),
            })
            .collect()
    }

    #[test]
    fn shots_before_the_first_match_record_are_counted_apart() {
        // 12/10 の形: 認証ログ 20 回 (9:36〜17:10 JST) が全部、最初の照合の記録 (22:42 JST) より前、照合は 1 回
        let dev = "alarm:0011223344556677";
        let mut shots = shots_from_0936(dev, 19);
        shots.push(shot("2026-12-10T08:10:00Z", dev)); // 17:10 JST
        let f = Facts {
            shots: 20,
            shot_log: shots,
            match_events: vec![ok("2026-12-10T13:42:00Z", dev, 10, Uuid::new_v4(), "山田")],
            ..Default::default()
        };
        let text = sections(&f, None);
        let device = text.split("\n【前日の照合の流れ").next().unwrap();
        assert!(device.contains("照合 1 回 = 成功 1 / 不一致 0"), "{device}");
        assert!(device.contains("エラー 0 / 認証ログ 20 回\n"), "{device}");
        assert!(device.contains(
            "  照合の記録が無い認証ログ 20 回 (09:36〜17:10。照合の記録を送らない古い版の画面だった時間)\n"
        ));
        assert!(text.contains(
            "\n【前日の照合の流れ (点呼ごと)】\n照合の記録が無い認証ログ 20 回はここに入っていません (端末ごとの欄を参照)\n点呼 1 回"
        ));
        println!("{text}");
    }

    #[test]
    fn only_shots_before_the_first_record_of_each_device_count() {
        // a: 照合の記録の前 2 回・後 1 回。b: 全部後ろ (M=0 で行は出ない)。c: 照合の記録が無い (全部)
        let f = Facts {
            shot_log: vec![
                shot("2026-12-10T01:00:00Z", "a"),
                shot("2026-12-10T02:00:00Z", "a"),
                shot("2026-12-10T04:00:00Z", "a"),
                shot("2026-12-10T05:00:00Z", "b"),
                shot("2026-12-10T06:00:00Z", "c"),
                shot("2026-12-10T07:00:00Z", "c"),
            ],
            match_events: vec![
                base("2026-12-10T03:00:00Z", "a"),
                base("2026-12-10T04:30:00Z", "b"),
            ],
            ..Default::default()
        };
        let text = sections(&f, None);
        assert!(text.contains("/ 認証ログ 3 回\n"));
        assert!(text.contains("・c: 照合 0 回 / 認証ログ 2 回\n"));
        // a は 10:00〜11:00 JST の 2 回、c は 15:00〜16:00 JST の 2 回、b は無し
        assert!(text.contains("照合の記録が無い認証ログ 2 回 (10:00〜11:00。"));
        assert!(text.contains("照合の記録が無い認証ログ 2 回 (15:00〜16:00。"));
        assert_eq!(text.matches("照合の記録が無い認証ログ 2 回 (").count(), 2);
        // 流れの欄は合計 4 回
        assert!(text.contains("照合の記録が無い認証ログ 4 回はここに入っていません"));
    }

    #[test]
    fn shots_without_any_match_record_still_list_the_device() {
        let f = Facts {
            shot_log: vec![
                shot("2026-12-10T01:00:00Z", "kiosk-1"),
                shot("2026-12-10T02:30:00Z", "kiosk-1"),
            ],
            ..Default::default()
        };
        let text = sections(&f, None);
        assert!(text.contains(
            "\n【前日の照合 (端末ごと)】\n・kiosk-1: 照合 0 回 / 認証ログ 2 回\n  照合の記録が無い認証ログ 2 回 (10:00〜11:30。"
        ));
        assert!(text.contains(
            "\n【前日の照合の流れ (点呼ごと)】\n照合の記録が無い認証ログ 2 回はここに入っていません (端末ごとの欄を参照)\n前日の照合はありません\n"
        ));
        assert!(text.contains("\n【前日の人ごとの成否】\n前日の照合はありません\n"));
        // 端末の行があるので、端末ごとの欄は「前日の照合はありません」ではない
        assert!(!text.contains("【前日の照合 (端末ごと)】\n前日の照合はありません"));
    }

    #[test]
    fn no_unrecorded_shots_leaves_the_flow_heading_alone() {
        // 認証ログが全部、照合の記録より後ろ
        let f = Facts {
            shot_log: vec![shot("2026-12-10T05:00:00Z", "a")],
            match_events: vec![base("2026-12-10T03:00:00Z", "a")],
            ..Default::default()
        };
        let text = sections(&f, None);
        assert!(text.contains("/ 認証ログ 1 回\n"));
        assert!(!text.contains("照合の記録が無い"));
        assert!(text.contains("\n【前日の照合の流れ (点呼ごと)】\n点呼 1 回"));
    }

    #[test]
    fn how_to_read_explains_shot_log_versus_match_records() {
        let text = how_to_read();
        for needle in [
            "認証ログは撮影をサーバーへ送った回",
            "撮影が取れなかった照合",
            "一致しません",
        ] {
            assert!(text.contains(needle));
        }
    }
}
