//! 毎朝 7:00 (日本時間) の「指静脈の日報」メール (Refs ippoan/alc-app-s3#352)。テナントの notify のグループ
//! [`REPORT_GROUP`] (「指静脈の日報」) のメンバーへ、前日 (日本時間 0:00〜24:00) の指静脈の点検を 1 人 1 通送る。
//! 血圧の日報 (ippoan/alc-measurements-worker の `report.rs`) と同じ形で、宛先は notify の既存の表
//! (`notify_groups`・`notify_recipient_groups`・`notify_recipients`) の使える宛先 (`enabled`・email あり)。
//! **警告が無い日も送る** (「警告はありません」)。指の管理は各テナントの責任なので、宛先はテナントのグループだけ。
//! グループが無い・メンバーが 0 のテナントは何もしない。画面に出したり未承認にしたりはしない (メールだけ)。
//!
//! 中身は 3 つ (1・2 が警告で、3 は数えない):
//!
//! 1. **前日の登録の見比べ** — 前日に登録・更新された module の記録 (初回の記録 `vein_templates` と端末ごとの記録
//!    `vein_device_records`。`updated_at` で判断。承認待ちも含む) ごとに、同じテナントの**他の人の承認済みの記録**と
//!    登録時の見比べ (`near`、[`crate::auth_shots::near_others`]) と同じ方法で比べ、通った人を載せる。
//! 2. **前日の照合で 2 つの見方が割れた回** — 前日の認証ログ (`vein_auth_shots`) のうち、静脈の層と指紋互換の層が
//!    別の枠を当てた回 (`module_fv_slot` と `module_fp_slot` が両方 0 でなく違う)。認証ログは一部のテナントにしか無い。
//!    枠の持ち主は PC が対応表で引いて送った乗務員 (`module_fv_employee_id`・`module_fp_employee_id`) の名前で書き、
//!    持ち主を送らない古い端末の回だけ枠の番号で書く。
//!
//! 3. **前日の照合と覚えの確かめ** — 端末が送る照合 1 回ごとの記録 (`vein_match_events`) と study-check の記録
//!    (`vein_study_check_events`) の集計と流れ ([`crate::report_events`]。警告には数えない。Refs ippoan/alc-app#813)。
//!
//! 定時実行 (wrangler.toml の `[triggers]`。本番だけ [`DAILY_CRON`]) が [`run`] を呼ぶ。テスト送信
//! (`POST /vein/daily-report-test`。admin だけ) は [`test_send`]: 同じ宛先へ前日の実際の日報を件名に「[テスト] 」を付けて送る。
//! 開発者だけの口 (auth-worker の MCP tool `vein_daily_report` から。Refs ippoan/alc-vein-worker#51) が 2 本:
//! [`preview`] (`GET /vein/daily-report`、送らずに件名と本文を返す) と [`dev_send`] (`POST /vein/daily-report/send`)。
//!
//! # 重さ
//!
//! 見比べは記録 1 件ごとに他の人の記録で検索の部品を組み直す ([`crate::auth_shots::near_others`])。CPU は
//! (見比べる記録の数) × (承認済みの人数) に比例するので、1 テナントで見比べる記録は [`COMPARE_MAX`] 件までにし、
//! 超えた分は本文に件数だけ書く。DB は 1 テナント 1 transaction で、見比べは transaction の外で回す。
//!
//! **ログは件数だけ** (氏名・id・メールアドレス・記録の中身を出さない)。

use std::collections::HashMap;
use std::sync::Arc;

use alc_core_wasm::api_error::{internal_error, ApiError};
use alc_core_wasm::TenantId;
use alc_worker_db::TxOutput;
use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use chrono::{DateTime, Datelike, Duration, FixedOffset, NaiveDate, TimeZone, Utc};
use futures_util::future::BoxFuture;
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::auth_shots::{near_others, STRICT_COARSE_MAX, STRICT_S2_MIN};
use crate::repo::VeinTemplatesRepository;
use crate::report_events::{MatchEvent, ShotLog, StudyEvent};
use crate::VeinState;

/// 宛先のグループの名前 (テナントごとに notify の画面 (nuxt-notify) で作る。`notify_groups` は (tenant_id, name) が UNIQUE。
/// nuxt-notify の同名の定数と文字列を合わせる)
pub const REPORT_GROUP: &str = "指静脈の日報";

/// テスト送信の件名の接頭辞
pub const TEST_SUBJECT_PREFIX: &str = "[テスト] ";

/// 日報の定時実行 (UTC。毎日 22:00 = 日本時間の翌朝 7:00)。wrangler.toml の本番の `[triggers]` と同じ文字列
pub const DAILY_CRON: &str = "0 22 * * *";

/// 1 テナントで見比べる記録の上限 (CPU を抑える。超えた分は本文に件数だけ書く)
pub const COMPARE_MAX: usize = 50;

// 照合モジュールが「同じ指」とみなす規則の値 (「この日報の見方」に書く)。
// private の ippoan/vein-match (search/src/verify.rs の Rule) と `CHARA_VERIFY_THRESHOLDS` を変えたら手で直す
const RULE_T1: u8 = 55;
const RULE_T2: u8 = 75;
const RULE_BC_S2_MIN: u8 = 69;
const RULE_C_S01_MIN: u8 = 49;
const RULE_C_SUM_MIN: u32 = 110;
const RULE_BC_HITS: u32 = 13;

/// 日報を AI に貼って質問するときに読ませる public のページ (URL, 何が書いてあるか)
pub const AI_REFERENCES: &[(&str, &str)] = &[
    (
        "https://github.com/ippoan/alc-vein-worker/blob/main/crates/alc-vein/src/report.rs",
        "この日報の作り",
    ),
    (
        "https://github.com/ippoan/alc-vein-worker/blob/main/crates/alc-vein/src/auth_shots.rs",
        "near_others・passes: 見比べと合格の条件",
    ),
    (
        "https://github.com/ippoan/alc-vein-worker/blob/main/.claude/skills/alc-vein-worker-map/SKILL.md",
        "repo の地図",
    ),
    (
        "https://github.com/yhonda-ohishi-alc/alc-app/blob/main/.claude/skills/alc-app-map/SKILL.md",
        "画面側の地図",
    ),
    (
        "https://github.com/yhonda-ohishi-alc/alc-app/blob/main/web/app/utils/vein-module.ts",
        "静脈の層 FV と指紋互換の層 FP",
    ),
];

pub mod sql {
    /// テナントの一覧 (`tenants` は RLS が無く、実行用ロールが読める)
    pub const TENANTS: &str = "SELECT id FROM tenants ORDER BY id";

    /// グループの使える宛先。グループ → (LEFT JOIN) メンバー → 宛先。使えない宛先 (`enabled` でない・email が NULL) は
    /// JOIN の条件で落とす。$1 グループ名 / $2 tenant_id → email (NULL の行が混ざる)。WHERE に tenant_id も明示する
    pub const RECIPIENTS: &str = "SELECT r.email \
         FROM notify_groups g \
         LEFT JOIN notify_recipient_groups m ON m.group_id = g.id \
         LEFT JOIN notify_recipients r ON r.id = m.recipient_id \
             AND r.tenant_id = $2 AND r.enabled AND r.email IS NOT NULL \
         WHERE g.name = $1 AND g.tenant_id = $2";

    /// 前日に作った module の世代 (承認待ち・承認済み・取り消しのどれも。削除済みの乗務員を除く、古い順)。
    /// $1 tenant_id / $2 始め (以上) / $3 終わり (未満) → employee_id, name, record (配る記録 = 印が効いていれば抜いた後),
    /// 2 世代目以降なら TRUE (日報の文では「端末ごとの記録」と言う。文面は今のまま), 作った時刻, 登録した端末の id (分からない世代は NULL)。
    pub const ENROLLED: &str =
        "SELECT g.employee_id, e.name, COALESCE(t.trimmed_record, g.record), g.generation > 1, g.created_at, g.registered_device_id \
         FROM vein_record_generations g \
         JOIN employees e ON e.id = g.employee_id AND e.tenant_id = g.tenant_id \
         LEFT JOIN vein_generation_trims t ON t.tenant_id = g.tenant_id AND t.generation_id = g.id AND t.reverted_at IS NULL \
         WHERE g.tenant_id = $1 AND e.deleted_at IS NULL \
           AND g.created_at >= $2 AND g.created_at < $3 \
         ORDER BY 5, 1";

    /// 見比べる相手: 承認済みの世代の記録 (配る記録。削除済みの乗務員を除く)。$1 tenant_id → employee_id, name, record。
    pub const OTHERS: &str =
        "SELECT g.employee_id, e.name, COALESCE(t.trimmed_record, g.record) \
         FROM vein_record_generations g \
         JOIN employees e ON e.id = g.employee_id AND e.tenant_id = g.tenant_id \
         LEFT JOIN vein_generation_trims t ON t.tenant_id = g.tenant_id AND t.generation_id = g.id AND t.reverted_at IS NULL \
         WHERE g.tenant_id = $1 AND e.deleted_at IS NULL AND g.status = 'approved' \
         ORDER BY g.employee_id, g.generation";

    /// 前日の認証ログの件数。$1 tenant_id / $2 始め / $3 終わり。
    pub const SHOT_COUNT: &str = "SELECT COUNT(*) FROM vein_auth_shots \
         WHERE tenant_id = $1 AND created_at >= $2 AND created_at < $3";

    /// 前日の認証ログのうち、静脈の層と指紋互換の層が別の枠を当てた回 (古い順)。
    /// $1 tenant_id / $2 始め / $3 終わり → created_at, name, fv_slot, fp_slot, fv_score, via, rule, module_hit,
    /// employee_id, 静脈の層の枠の持ち主の id と名前, 指紋互換の層の枠の持ち主の id と名前。
    pub const MISMATCHES: &str =
        "SELECT s.created_at, e.name, s.module_fv_slot, s.module_fp_slot, \
                s.module_fv_score, s.module_via, s.module_rule, s.module_hit, \
                s.employee_id, s.module_fv_employee_id, fv.name, s.module_fp_employee_id, fp.name \
         FROM vein_auth_shots s \
         JOIN employees e ON e.id = s.employee_id AND e.tenant_id = s.tenant_id \
         LEFT JOIN employees fv ON fv.id = s.module_fv_employee_id AND fv.tenant_id = s.tenant_id \
         LEFT JOIN employees fp ON fp.id = s.module_fp_employee_id AND fp.tenant_id = s.tenant_id \
         WHERE s.tenant_id = $1 AND s.created_at >= $2 AND s.created_at < $3 \
           AND s.module_fv_slot IS NOT NULL AND s.module_fv_slot <> 0 \
           AND s.module_fp_slot IS NOT NULL AND s.module_fp_slot <> 0 \
           AND s.module_fv_slot <> s.module_fp_slot \
         ORDER BY s.created_at, s.id";
}

/// 前日に登録・更新された記録 1 件
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Enrolled {
    pub employee_id: Uuid,
    pub name: String,
    /// 端末ごとの記録なら true (初回の記録は false)
    pub per_device: bool,
    pub record: String,
    /// 記録を撮った端末の id (初回の記録は NULL のことがある)
    pub device_id: Option<String>,
}

/// 見比べる相手 (同じテナントの承認済みの module の記録)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Other {
    pub employee_id: Uuid,
    pub name: String,
    pub record: String,
}

/// 静脈の層と指紋互換の層が別の枠を当てた 1 回
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mismatch {
    pub at: DateTime<Utc>,
    pub name: String,
    pub fv_slot: i32,
    pub fp_slot: i32,
    pub fv_score: Option<i32>,
    pub via: Option<String>,
    pub rule: Option<String>,
    /// モジュールの判定での枠の持ち主 (`self` / `other` / `none`)
    pub hit: String,
    /// 静脈の層が当てた枠の持ち主
    pub fv_owner: Owner,
    /// 指紋互換の層が当てた枠の持ち主
    pub fp_owner: Owner,
}

/// 層が当てた枠の持ち主
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Owner {
    /// 持ち主を送らない古い端末・PC の対応表に無い枠 (日報は枠の番号で書く)
    Unknown,
    /// 認証した本人
    Me,
    /// 他の乗務員 (名前)
    Other(String),
}

impl Owner {
    /// 認証した本人 `me` と、PC が送った持ち主 `id` と、その名前 (employees に無ければ None) から決める
    pub fn of(me: Uuid, id: Option<Uuid>, name: Option<String>) -> Self {
        match id {
            None => Self::Unknown,
            Some(id) if id == me => Self::Me,
            Some(_) => Self::Other(name.unwrap_or_else(|| "名簿に無い乗務員".to_owned())),
        }
    }

    /// 本文での言い方 (`slot` は持ち主が分からないときに出す枠の番号)
    fn label(&self, slot: i32) -> String {
        match self {
            Self::Unknown => format!("枠 {slot}"),
            Self::Me => "本人の登録".to_owned(),
            Self::Other(name) => format!("{}さんの登録", single_line(name)),
        }
    }
}

/// 1 テナントの前日の材料 (DB から 1 transaction で引く)。宛先が 0 なら残りは空
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Facts {
    pub emails: Vec<String>,
    pub enrolled: Vec<Enrolled>,
    pub others: Vec<Other>,
    /// 前日の認証ログの件数 (0 = 認証ログが無い)
    pub shots: i64,
    /// 前日の認証ログの時刻と端末 (端末ごとの欄で、照合の記録と並べる。[`crate::report_events`])
    pub shot_log: Vec<ShotLog>,
    pub mismatches: Vec<Mismatch>,
    /// 前日の照合 1 回ごとの記録 (端末が送ったもの。[`crate::report_events`])
    pub match_events: Vec<MatchEvent>,
    /// 前日の覚えの確かめ
    pub study_events: Vec<StudyEvent>,
    /// 前日の顔認証 (照合・登録。[`crate::face_events`]。警告には数えない)
    pub face_events: Vec<crate::face_events::FaceReportEvent>,
}

impl TxOutput for Facts {}

/// 登録の見比べで通った 1 組
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hit {
    pub name: String,
    pub per_device: bool,
    /// 新しい記録を撮った端末の id ([`Enrolled::device_id`])
    pub device_id: Option<String>,
    pub near_name: String,
    pub rule: String,
    pub scores: [u64; 3],
    /// 新しい記録の件のうち、相手に合格した件の数
    pub hits: u64,
    /// 新しい記録の件の総数
    pub total: u64,
}

/// 見比べの結果
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Analysis {
    /// 見比べた記録の数
    pub compared: usize,
    /// 上限 ([`COMPARE_MAX`]) で見比べなかった記録の数
    pub omitted: usize,
    pub hits: Vec<Hit>,
}

/// `now` (UTC) が日本時間で何日かを見て、その前日の (始め, 終わり, 日付)。始め以上・終わり未満が前日の 0:00〜24:00
pub fn yesterday(now: DateTime<Utc>) -> (DateTime<Utc>, DateTime<Utc>, NaiveDate) {
    let day = today(now) - Duration::days(1);
    let (from, to) = day_range(day);
    (from, to, day)
}

/// 日本時間の日付 `day` の 0:00〜24:00 を UTC で (始め, 終わり)。始め以上・終わり未満
pub fn day_range(day: NaiveDate) -> (DateTime<Utc>, DateTime<Utc>) {
    let jst = jst();
    let midnight = |d: NaiveDate| {
        jst.from_local_datetime(&d.and_hms_opt(0, 0, 0).expect("0:00"))
            .single()
            .expect("固定の offset に曖昧な時刻は無い")
            .with_timezone(&Utc)
    };
    (midnight(day), midnight(day + Duration::days(1)))
}

/// `now` (UTC) の日本時間の日付
pub(crate) fn today(now: DateTime<Utc>) -> NaiveDate {
    now.with_timezone(&jst()).date_naive()
}

pub(crate) fn jst() -> FixedOffset {
    FixedOffset::east_opt(9 * 3600).expect("+09:00")
}

/// 定時実行の時刻 (Cloudflare の `scheduled_time`。epoch ミリ秒) から
pub fn from_millis(ms: f64) -> Option<DateTime<Utc>> {
    DateTime::from_timestamp_millis(ms as i64)
}

/// 名前や値に改行が入っても本文の行が崩れないようにする
pub(crate) fn single_line(s: &str) -> String {
    s.replace(['\r', '\n'], " ")
}

/// 前日に登録・更新された記録を、他の人の承認済みの記録と見比べる (CPU を使う。transaction の外で呼ぶ)。
/// 同じ人の記録とは比べない。通った人は [`near_others`] の順 (粗い比較の近い順、1 件につき最大 3 人)
pub fn analyze(facts: &Facts) -> Analysis {
    let mut analysis = Analysis {
        omitted: facts.enrolled.len().saturating_sub(COMPARE_MAX),
        ..Default::default()
    };
    for e in facts.enrolled.iter().take(COMPARE_MAX) {
        analysis.compared += 1;
        let others: Vec<(Uuid, String)> = facts
            .others
            .iter()
            .filter(|o| o.employee_id != e.employee_id)
            .map(|o| (o.employee_id, o.record.clone()))
            .collect();
        for v in near_others(&e.record, &others) {
            if let Some(hit) = hit_of(e, &v, &facts.others) {
                analysis.hits.push(hit);
            }
        }
    }
    analysis
}

/// `near_others` の 1 件 (employee_id・rule・scores・hits・total) を載せる形にする。相手の名前が引けない・形が違うときは
/// 載せない (hits・total が無ければ 0)
fn hit_of(e: &Enrolled, v: &Value, others: &[Other]) -> Option<Hit> {
    let id: Uuid = v.get("employee_id")?.as_str()?.parse().ok()?;
    let near_name = others.iter().find(|o| o.employee_id == id)?.name.clone();
    let rule = v.get("rule")?.as_str()?.to_owned();
    let s = v.get("scores")?.as_array()?;
    let at = |i: usize| s.get(i).and_then(Value::as_u64).unwrap_or(0);
    let count = |key: &str| v.get(key).and_then(Value::as_u64).unwrap_or(0);
    Some(Hit {
        name: e.name.clone(),
        per_device: e.per_device,
        device_id: e.device_id.clone(),
        near_name,
        rule,
        scores: [at(0), at(1), at(2)],
        hits: count("hits"),
        total: count("total"),
    })
}

fn hit_label(hit: &str) -> &'static str {
    match hit {
        "self" => "本人として通過",
        "other" => "他人の登録に当たり通さず",
        _ => "誰にも当たらず通さず",
    }
}

/// 照合を通した層 (`FV` / `FP`) の言い方
fn via_label(via: &str) -> String {
    match via.to_ascii_uppercase().as_str() {
        "FV" => "静脈の模様".to_owned(),
        "FP" => "指紋互換".to_owned(),
        _ => single_line(via),
    }
}

/// 件名と本文 (text)。`labels` は端末の id → 端末名 ([`DeviceLabels`] が返したもの。引かなかった・引けなかったら `None`)
pub fn compose(
    day: NaiveDate,
    facts: &Facts,
    analysis: &Analysis,
    labels: Option<&HashMap<String, String>>,
) -> (String, String) {
    let subject = format!("指静脈の日報 ({}/{})", day.month(), day.day());
    let warnings = analysis.hits.len() + facts.mismatches.len();
    let mut body = format!("{subject}\n");
    if warnings == 0 {
        body.push_str("警告はありません\n");
    } else {
        body.push_str(&format!("警告 {warnings} 件\n"));
    }

    body.push_str("\n【前日の登録の見比べ】\n");
    if analysis.compared == 0 {
        body.push_str("前日に登録・更新された記録はありません\n");
    } else {
        body.push_str(&format!(
            "前日に登録・更新された記録 {} 件を、他の人の承認済みの記録と見比べました。\n",
            analysis.compared
        ));
        if analysis.omitted > 0 {
            body.push_str(&format!(
                "(記録が多いので、ほかの {} 件は見比べていません)\n",
                analysis.omitted
            ));
        }
        if analysis.hits.is_empty() {
            body.push_str("近い人はいません\n");
        }
        for h in &analysis.hits {
            let kind = if h.per_device {
                "端末ごとの記録"
            } else {
                "初回の記録"
            };
            let kind = match &h.device_id {
                Some(id) => format!("{kind}: {}", single_line(&device_name(id, labels))),
                None => kind.to_owned(),
            };
            body.push_str(&format!(
                "・{}さんの登録 ({kind}) が {}さん に近い ({} 枚中 {} 枚が合格・規則 {}・点数 {}/{}/{})\n",
                single_line(&h.name),
                single_line(&h.near_name),
                h.total,
                h.hits,
                single_line(&h.rule),
                h.scores[0],
                h.scores[1],
                h.scores[2]
            ));
        }
    }

    body.push_str("\n【前日の照合で 2 つの見方が割れた回】\n");
    if facts.shots == 0 {
        body.push_str("対象の記録なし (前日の認証ログがありません)\n");
    } else if facts.mismatches.is_empty() {
        body.push_str(&format!(
            "割れた回はありません (前日の認証 {} 回)\n",
            facts.shots
        ));
    } else {
        body.push_str(
            "指静脈のモジュールは、置いた指を「静脈の模様」と「指紋互換」の 2 通りで登録と見比べ、\
             それぞれ一番近い登録を選びます。普段は 2 つとも同じ人を選びます。\
             別々の登録を選んだ回は、その人の指が他の人の登録とも似ている兆しです。\n",
        );
        body.push_str(&format!(
            "前日の認証 {} 回のうち {} 回ありました。\n",
            facts.shots,
            facts.mismatches.len()
        ));
        for m in &facts.mismatches {
            let time = m.at.with_timezone(&jst()).format("%H:%M");
            let mut line = format!(
                "・{time} {}さん ({}): 静脈の模様 → {} / 指紋互換 → {}",
                single_line(&m.name),
                hit_label(&m.hit),
                m.fv_owner.label(m.fv_slot),
                m.fp_owner.label(m.fp_slot)
            );
            let mut notes = Vec::new();
            if let Some(score) = m.fv_score {
                notes.push(format!("静脈の模様の点数 {score}"));
            }
            if let (Some(via), Some(rule)) = (&m.via, &m.rule) {
                notes.push(format!(
                    "決め手は{} (規則 {})",
                    via_label(via),
                    single_line(rule)
                ));
            }
            if !notes.is_empty() {
                line.push_str(&format!(" ({})", notes.join("、")));
            }
            body.push_str(&line);
            body.push('\n');
        }
        let unknown = facts
            .mismatches
            .iter()
            .any(|m| m.fv_owner == Owner::Unknown || m.fp_owner == Owner::Unknown);
        if unknown {
            body.push_str(
                "(「枠 N」は持ち主を送らない古い端末の回です。番号はその端末のモジュールの中の登録の番号です)\n",
            );
        }
    }

    body.push_str(&crate::report_events::sections(facts, labels));
    body.push_str(&crate::face_events::report_section(&facts.face_events));

    let matched = !facts.match_events.is_empty() || !facts.shot_log.is_empty();
    if analysis.compared > 0 || matched {
        body.push_str(&how_to_read(analysis.compared > 0, matched));
    }
    body.push_str(&ai_references());
    (subject, body)
}

/// 「この日報の見方」節 (登録の見比べか照合が 1 件以上ある日だけ載せる。`compared` = 見比べた記録がある、
/// `matched` = 前日の照合がある)
fn how_to_read(compared: bool, matched: bool) -> String {
    let mut s = String::from("\n【この日報の見方】\n");
    if compared {
        s.push_str(&compare_notes());
    }
    if matched {
        s.push_str(crate::report_events::how_to_read());
    }
    s
}

/// 「この日報の見方」の、登録の見比べの読み方
fn compare_notes() -> String {
    format!(
        "・記録 1 つは、同じ指を撮った最大 6 枚です。「6 枚中 N 枚」は、そのうち相手の登録に合格した枚数です。\n\
         ・点数 s0/s1/s2 は、合格した枚のうち相手に一番近い 1 枚の値です。\n\
         ・照合モジュールが「同じ指」とみなす規則 (t1 = {t1}, t2 = {t2}):\n\
         \u{20}\u{20}A: s0 と s1 が {t1} 以上、かつ s2 が {t2} 以上の組が 3 回\n\
         \u{20}\u{20}B: s2 が {bc} 以上で、s0 / s1 の片方が緩い組 (例: s0 が 63 以上かつ s1 が 51 以上) が {n} 回\n\
         \u{20}\u{20}C: s2 が {bc} 以上、s0 と s1 が {c01} 以上、かつ s0 + s1 + 2×s2 − 150 が {sum} 以上の組が {n} 回\n\
         ・日報に載るのは、上の規則に加えて s2 が {STRICT_S2_MIN} 以上、かつ粗い比較の点数が {STRICT_COARSE_MAX} 以下のときだけです。\n\
         ・端末ごとの記録の名前は、管理画面の端末一覧の名前です (名前の無い端末は ID の頭 8 文字)。\n",
        t1 = RULE_T1,
        t2 = RULE_T2,
        bc = RULE_BC_S2_MIN,
        c01 = RULE_C_S01_MIN,
        sum = RULE_C_SUM_MIN,
        n = RULE_BC_HITS,
    )
}

/// 「AI に渡すときの参照先」節 (警告が無い日も載せる)
fn ai_references() -> String {
    let mut s = String::from(
        "\n【AI に渡すときの参照先】\n\
         この日報を AI に貼って質問するときは、次のページも読ませてください (規則の条件は上の『見方』に書いてあります)\n",
    );
    for (url, what) in AI_REFERENCES {
        s.push_str(&format!("・{url} ({what})\n"));
    }
    s
}

/// 重複の通知 (`POST /vein/enroll-collisions`) の管理画面 (alc-app の画面。Refs ippoan/alc-app#745)
pub const EXCLUSIONS_PAGE: &str = "https://alc.ippoan.org/admin/vein-exclusions";

/// 重複の通知の件名
pub const COLLISION_SUBJECT: &str = "指静脈の登録が他の人の登録と一致しました";

/// 重複の通知の件名と本文 (text)。`enrolling` = 登録しようとした人、`colliding` = 一致した相手の (id, 氏名)。
/// `device_name` は文面に出す端末の名前 ([`device_name`])。端末の id は `[A-Za-z0-9:_-]` だけ (routes の検査済み) なので、
/// リンクには id をそのまま載せる
pub fn compose_collision(
    enrolling: (Uuid, &str),
    colliding: (Uuid, &str),
    device_id: &str,
    device_name: &str,
) -> (String, String) {
    let (a_id, a) = (enrolling.0, single_line(enrolling.1));
    let (b_id, b) = (colliding.0, single_line(colliding.1));
    let name = single_line(device_name);
    let body = format!(
        "{a} さんの指静脈を登録しようとしたところ、{b} さんの登録と一致して登録できませんでした (端末 {name})。\
         {b} さんの記録が合っていない可能性があります。\
         この端末で {b} さんを一時除外すると、{a} さんを登録できます。\
         {b} さんには次にこの端末で本人確認したときに再登録を案内します。\n\n\
         {EXCLUSIONS_PAGE}?employee_id={b_id}&device_id={device_id}&from={a_id}\n"
    );
    (COLLISION_SUBJECT.to_owned(), body)
}

/// 送信の段の失敗。持つのは段の名前だけ (宛先・本文・ランタイムのエラー文を持たない)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MailError(pub &'static str);

/// 1 人宛の 1 通 (差出人は送り手 [`Mailer`] が持つ)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mail {
    pub to: String,
    pub subject: String,
    pub body: String,
}

/// メールの送り手 (Worker では Cloudflare の `send_email` の binding `ALERT_EMAIL`、テストでは偽物)。
/// axum の state と handler が要るので `Send + Sync` で `Send` な future を返す
pub trait Mailer: Send + Sync {
    fn send<'a>(&'a self, mail: &'a Mail) -> BoxFuture<'a, Result<(), MailError>>;
}

pub type SharedMailer = Arc<dyn Mailer>;

/// 端末名の引き手 (Worker では auth-worker の named entrypoint `DeviceLabelsEntrypoint` の RPC、テストでは偽物)。
/// 返すのは端末の id → 管理画面の端末一覧と同じ名前 (label)。引けなければ `None` (日報は代わりの名で書く)
pub trait DeviceLabels: Send + Sync {
    fn labels(&self, tenant_id: Uuid) -> BoxFuture<'_, Option<HashMap<String, String>>>;
}

pub type SharedDeviceLabels = Arc<dyn DeviceLabels>;

/// 端末の id の頭 8 文字 (文字の境目で切る)
fn head8(s: &str) -> String {
    s.chars().take(8).collect()
}

/// 文面に出す端末の名前。`labels` に名前があればそれ。無ければ管理画面 (alc-app の `VeinFleetManager.vue` の `deviceName`)
/// と同じ代わりの名: `alarm:` / `alarm-` で始まる (Vein Station の鍵) なら `Vein Station <後ろの頭 8 文字>`、それ以外は id の頭 8 文字
pub fn device_name(device_id: &str, labels: Option<&HashMap<String, String>>) -> String {
    if let Some(label) = labels.and_then(|l| l.get(device_id)) {
        return label.clone();
    }
    match device_id
        .strip_prefix("alarm:")
        .or_else(|| device_id.strip_prefix("alarm-"))
    {
        Some(fp) => format!("Vein Station {}", head8(fp)),
        None => head8(device_id),
    }
}

/// 日報の端末名を引く。見比べた記録 (先頭の [`COMPARE_MAX`] 件) に端末の id のあるものが 1 件以上あるとき、または
/// 前日の照合・覚えの確かめの行があるときだけ、1 回だけ引く
pub async fn report_labels(
    labels: Option<&SharedDeviceLabels>,
    tenant_id: Uuid,
    facts: &Facts,
) -> Option<HashMap<String, String>> {
    let needed = facts
        .enrolled
        .iter()
        .take(COMPARE_MAX)
        .any(|e| e.device_id.is_some())
        || !facts.match_events.is_empty()
        || !facts.study_events.is_empty();
    if !needed {
        return None;
    }
    labels?.labels(tenant_id).await
}

/// ログの出し先 (固定の語と件数だけを渡す)
pub type Log<'a> = &'a (dyn Fn(&str) + Send + Sync);

/// 宛先ごとに同じ件名・本文の 1 通ずつ送る。失敗はログ 1 行 (段の名前だけ) で、ほかの宛先へは続ける。
/// リトライしない。返すのは (送れた数, 失敗した数)
pub async fn deliver(
    mailer: &SharedMailer,
    emails: Vec<String>,
    subject: &str,
    body: &str,
    log: Log<'_>,
) -> (usize, usize) {
    let (mut sent, mut failed) = (0, 0);
    for to in emails {
        let mail = Mail {
            to,
            subject: subject.to_owned(),
            body: body.to_owned(),
        };
        match mailer.send(&mail).await {
            Ok(()) => sent += 1,
            Err(e) => {
                failed += 1;
                log(&format!("vein: report send failed: {}", e.0));
            }
        }
    }
    (sent, failed)
}

/// 1 回の実行の件数 (ログに出すのは件数だけ)
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ReportSummary {
    /// テナントの数
    pub tenants: usize,
    /// 宛先が無く、送らなかったテナント
    pub skipped: usize,
    /// 引きに失敗したテナント
    pub lookup_failed: usize,
    /// 送れた通数
    pub sent: usize,
    /// 送れなかった通数
    pub failed: usize,
}

impl ReportSummary {
    /// ログの 1 行 (件数だけ)
    pub fn line(&self) -> String {
        format!(
            "vein: report: tenants {} skipped {} lookup_failed {} sent {} failed {}",
            self.tenants, self.skipped, self.lookup_failed, self.sent, self.failed
        )
    }
}

/// 前日の日報を、宛先のあるテナントごとに送る。送り手が無い・テナントの一覧が取れなければ `None` (理由はログ 1 行)。
/// 1 テナントの失敗で残りを止めない (リトライしない)
pub async fn run(
    repo: &dyn VeinTemplatesRepository,
    mailer: Option<SharedMailer>,
    labels: Option<SharedDeviceLabels>,
    log: Log<'_>,
    now: DateTime<Utc>,
) -> Option<ReportSummary> {
    let Some(mailer) = mailer else {
        log("vein: report skipped: no mailer");
        return None;
    };
    let Ok(tenants) = repo.report_tenants().await else {
        log("vein: report list failed");
        return None;
    };
    let (from, to, day) = yesterday(now);
    let mut summary = ReportSummary {
        tenants: tenants.len(),
        ..Default::default()
    };
    for tenant_id in tenants {
        let Ok(facts) = repo.report_facts(tenant_id, from, to).await else {
            log("vein: report lookup failed");
            summary.lookup_failed += 1;
            continue;
        };
        if facts.emails.is_empty() {
            summary.skipped += 1;
            continue;
        }
        let analysis = analyze(&facts);
        let names = report_labels(labels.as_ref(), tenant_id, &facts).await;
        let (subject, body) = compose(day, &facts, &analysis, names.as_ref());
        let (sent, failed) = deliver(&mailer, facts.emails, &subject, &body, log).await;
        summary.sent += sent;
        summary.failed += failed;
    }
    Some(summary)
}

/// `POST /vein/daily-report-test` — グループ [`REPORT_GROUP`] の使える宛先へ、前日の実際の日報を件名に「[テスト] 」を付けて
/// 今すぐ送る。admin 以外 403 `forbidden`・送り手が無い 503 `mail_unavailable`・宛先が 0 (グループが無いも含む)
/// 409 `no_recipients`・引きの失敗 500・送った 200 `{"sent", "failed"}` (宛先ごとの成否・アドレスは返さない)
async fn test_send(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<alc_core_wasm::AuthUser>>,
) -> Result<Json<Value>, ApiError> {
    crate::routes::require_admin(user)?;
    let day = yesterday(Utc::now()).2;
    let (sent, failed) = send_test(&state, tenant_id, day).await?;
    Ok(Json(json!({ "sent": sent, "failed": failed })))
}

/// テナント `tenant_id` の `day` (日本時間) の日報を作る。返すのは (件名, 本文, 宛先)。宛先が 0 でも作る
async fn render(
    state: &VeinState,
    tenant_id: Uuid,
    day: NaiveDate,
) -> Result<(String, String, Vec<String>), ApiError> {
    let (from, to) = day_range(day);
    let facts = state
        .templates
        .report_facts(tenant_id, from, to)
        .await
        .map_err(|e| internal_error("vein report render", e))?;
    let analysis = analyze(&facts);
    let names = report_labels(state.labels.as_ref(), tenant_id, &facts).await;
    let (subject, body) = compose(day, &facts, &analysis, names.as_ref());
    Ok((subject, body, facts.emails))
}

/// `day` の日報を件名に「[テスト] 」を付けて宛先全員へ今すぐ送る (テスト送信の 2 口が共有)。
/// 送り手が無い 503 `mail_unavailable`・宛先が 0 は 409 `no_recipients`・引きの失敗 500。返すのは (送れた数, 失敗した数)
async fn send_test(
    state: &VeinState,
    tenant_id: Uuid,
    day: NaiveDate,
) -> Result<(usize, usize), ApiError> {
    let Some(mailer) = state.mailer.clone() else {
        return Err(error(StatusCode::SERVICE_UNAVAILABLE, "mail_unavailable"));
    };
    let (subject, body, emails) = render(state, tenant_id, day).await?;
    if emails.is_empty() {
        return Err(error(StatusCode::CONFLICT, "no_recipients"));
    }
    let subject = format!("{TEST_SUBJECT_PREFIX}{subject}");
    let log = |m: &str| tracing::error!("{m}");
    Ok(deliver(&mailer, emails, &subject, &body, &log).await)
}

/// 日報の日付。`raw` が無ければ前日、あれば `YYYY-MM-DD` として読み、今日 (日本時間) より前の日だけ受ける
/// (日報は終わった日のものだけ)。読めない・今日以降は 400 `bad_day`
fn report_day(raw: Option<&str>, now: DateTime<Utc>) -> Result<NaiveDate, ApiError> {
    let Some(raw) = raw else {
        return Ok(yesterday(now).2);
    };
    NaiveDate::parse_from_str(raw, "%Y-%m-%d")
        .ok()
        .filter(|d| *d < today(now))
        .ok_or_else(|| error(StatusCode::BAD_REQUEST, "bad_day"))
}

#[derive(Debug, Default, Deserialize)]
struct DayParam {
    day: Option<String>,
}

/// `GET /vein/daily-report?day=YYYY-MM-DD` — 開発者だけ (`X-User-Developer: 1`、無ければ 403 `developer_only`)。
/// `day` の日報 (省くと前日) の件名と本文を返す。**送らない・宛先のアドレスは返さない** (数だけ)。宛先が 0 でも 200。
/// 200 `{"day", "subject", "body", "recipients"}`・不正な day 400 `bad_day`・引きの失敗 500 (Refs ippoan/alc-vein-worker#51)
async fn preview(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    headers: HeaderMap,
    Query(param): Query<DayParam>,
) -> Result<Json<Value>, ApiError> {
    crate::auth_shots::require_developer(&headers)?;
    let day = report_day(param.day.as_deref(), Utc::now())?;
    let (subject, body, emails) = render(&state, tenant_id, day).await?;
    Ok(Json(json!({
        "day": day.to_string(),
        "subject": subject,
        "body": body,
        "recipients": emails.len(),
    })))
}

/// `POST /vein/daily-report/send` `{"day"?: "YYYY-MM-DD"}` (空の body・`{}` も可) — 開発者だけ。
/// `day` の日報 (省くと前日) を件名に「[テスト] 」を付けて宛先全員へ送る。200 `{"day", "sent", "failed"}`・
/// 送り手が無い 503 `mail_unavailable`・宛先が 0 は 409 `no_recipients`・不正な day (読めない body も) 400 `bad_day`・
/// 引きの失敗 500 (Refs ippoan/alc-vein-worker#51)
async fn dev_send(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    crate::auth_shots::require_developer(&headers)?;
    let param = if body.iter().all(u8::is_ascii_whitespace) {
        DayParam::default()
    } else {
        serde_json::from_slice::<Option<DayParam>>(&body)
            .map_err(|_| error(StatusCode::BAD_REQUEST, "bad_day"))?
            .unwrap_or_default()
    };
    let day = report_day(param.day.as_deref(), Utc::now())?;
    let (sent, failed) = send_test(&state, tenant_id, day).await?;
    Ok(Json(
        json!({ "day": day.to_string(), "sent": sent, "failed": failed }),
    ))
}

fn error(status: StatusCode, word: &'static str) -> ApiError {
    (status, Json(json!({ "error": word })))
}

/// テスト送信と開発者の口 ([`crate::routes::tenant_router`] に merge する)
pub fn router() -> Router<VeinState> {
    Router::new()
        .route("/vein/daily-report-test", post(test_send))
        .route("/vein/daily-report", get(preview))
        .route("/vein/daily-report/send", post(dev_send))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::matcher::{self, synth};

    fn at(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    fn record_of(seed: u64) -> String {
        let charas: Vec<_> = (0..3).map(|_| synth::chara(seed)).collect();
        matcher::enroll_template(&charas).unwrap()
    }

    fn other(name: &str, seed: u64) -> Other {
        Other {
            employee_id: Uuid::new_v4(),
            name: name.into(),
            record: record_of(seed),
        }
    }

    fn enrolled(name: &str, seed: u64, per_device: bool) -> Enrolled {
        Enrolled {
            employee_id: Uuid::new_v4(),
            name: name.into(),
            per_device,
            record: record_of(seed),
            device_id: None,
        }
    }

    fn mismatch(name: &str, hit: &str) -> Mismatch {
        Mismatch {
            at: at("2026-11-09T00:12:00Z"),
            name: name.into(),
            fv_slot: 12,
            fp_slot: 34,
            fv_score: None,
            via: None,
            rule: None,
            hit: hit.into(),
            fv_owner: Owner::Unknown,
            fp_owner: Owner::Unknown,
        }
    }

    /// 本文に含まれるか (assert のメッセージ引数を別の行に持たない形にする。CI の llvm-cov はその行を未実行に数える)
    fn has(body: &str, needle: &str) -> bool {
        body.contains(needle)
    }

    fn day() -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 11, 9).unwrap()
    }

    #[test]
    fn yesterday_is_the_previous_japan_day() {
        // 毎朝 7:00 (日本時間) = 前日の 22:00 UTC。11/10 7:00 に動けば 11/9 の 0:00〜24:00
        let (from, to, d) = yesterday(at("2026-11-09T22:00:00Z"));
        assert_eq!(from, at("2026-11-08T15:00:00Z"));
        assert_eq!(to, at("2026-11-09T15:00:00Z"));
        assert_eq!(d, day());
        // 日本時間の日付で決める
        assert_eq!(
            yesterday(at("2026-11-09T14:59:59Z")).2.to_string(),
            "2026-11-08"
        );
        assert_eq!(
            yesterday(at("2026-12-31T22:00:00Z")).2.to_string(),
            "2026-12-31"
        );
    }

    #[test]
    fn day_range_is_the_same_as_yesterday() {
        for now in [
            "2026-11-09T22:00:00Z",
            "2026-11-09T14:59:59Z",
            "2026-12-31T22:00:00Z",
        ] {
            let (from, to, d) = yesterday(at(now));
            assert_eq!(day_range(d), (from, to));
        }
    }

    #[test]
    fn report_day_defaults_to_yesterday_and_takes_only_past_days() {
        // 日本時間の 11/10 7:00
        let now = at("2026-11-09T22:00:00Z");
        assert_eq!(report_day(None, now).unwrap(), day());
        assert_eq!(
            report_day(Some("2026-11-01"), now).unwrap().to_string(),
            "2026-11-01"
        );
        assert_eq!(report_day(Some("2026-11-09"), now).unwrap(), day());
        // 今日 (日本時間 11/10) 以降・読めない日付は 400 bad_day
        for raw in ["2026-11-10", "2026-11-11", "yesterday", "2026-13-01", ""] {
            let (status, Json(v)) = report_day(Some(raw), now).unwrap_err();
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(v["error"], "bad_day");
        }
    }

    #[test]
    fn from_millis_reads_the_scheduled_time() {
        assert_eq!(
            from_millis(1_790_114_400_000.0),
            Some(at("2026-09-22T22:00:00Z"))
        );
        assert_eq!(from_millis(f64::MAX), None);
    }

    #[test]
    fn quiet_day_still_says_so() {
        let facts = Facts::default();
        let (subject, body) = compose(day(), &facts, &analyze(&facts), None);
        assert_eq!(subject, "指静脈の日報 (11/9)");
        let expected = format!(
            "指静脈の日報 (11/9)\n警告はありません\n\n\
             【前日の登録の見比べ】\n前日に登録・更新された記録はありません\n\n\
             【前日の照合で 2 つの見方が割れた回】\n対象の記録なし (前日の認証ログがありません)\n\n\
             【前日の照合 (端末ごと)】\n前日の照合はありません\n\n\
             【前日の照合の流れ (点呼ごと)】\n前日の照合はありません\n\n\
             【前日の人ごとの成否】\n前日の照合はありません\n\n\
             【前日の覚えの確かめ】\n前日の照合はありません\n{}",
            ai_references()
        );
        assert_eq!(body, expected);
        // 見比べが無い日は「見方」を載せず、「参照先」は警告が無くても載せる
        assert!(!has(&body, "【この日報の見方】"));
        assert!(has(&body, "\n【AI に渡すときの参照先】\nこの日報を AI に貼って質問するときは、次のページも読ませてください (規則の条件は上の『見方』に書いてあります)\n"));
        for (url, what) in AI_REFERENCES {
            assert!(has(&body, &format!("・{url} ({what})\n")));
        }
        assert!(body.ends_with("(静脈の層 FV と指紋互換の層 FP)\n"));
    }

    #[test]
    fn how_to_read_appears_only_when_records_were_compared() {
        let facts = Facts {
            enrolled: vec![enrolled("山田", 5, false)],
            others: vec![other("鈴木", 99)],
            ..Default::default()
        };
        let (_, body) = compose(day(), &facts, &analyze(&facts), None);
        assert!(has(&body, "\n【この日報の見方】\n・記録 1 つは、同じ指を撮った最大 6 枚です。「6 枚中 N 枚」は、そのうち相手の登録に合格した枚数です。\n"));
        assert!(has(
            &body,
            "・点数 s0/s1/s2 は、合格した枚のうち相手に一番近い 1 枚の値です。\n"
        ));
        assert!(has(&body, "・照合モジュールが「同じ指」とみなす規則 (t1 = 55, t2 = 75):\n  A: s0 と s1 が 55 以上、かつ s2 が 75 以上の組が 3 回\n"));
        assert!(has(&body, "  B: s2 が 69 以上で、s0 / s1 の片方が緩い組 (例: s0 が 63 以上かつ s1 が 51 以上) が 13 回\n"));
        assert!(has(&body, "  C: s2 が 69 以上、s0 と s1 が 49 以上、かつ s0 + s1 + 2×s2 − 150 が 110 以上の組が 13 回\n"));
        let strict = format!("・日報に載るのは、上の規則に加えて s2 が {STRICT_S2_MIN} 以上、かつ粗い比較の点数が {STRICT_COARSE_MAX} 以下のときだけです。\n");
        assert!(has(&body, &strict));
        // 「見方」は「参照先」より前
        let read = body.find("【この日報の見方】").unwrap();
        let refs = body.find("【AI に渡すときの参照先】").unwrap();
        assert!(read < refs);
    }

    #[test]
    fn compared_without_hits_and_shots_without_mismatch() {
        let facts = Facts {
            enrolled: vec![enrolled("山田", 5, false)],
            others: vec![other("鈴木", 99)],
            shots: 7,
            ..Default::default()
        };
        let analysis = analyze(&facts);
        assert_eq!((analysis.compared, analysis.omitted), (1, 0));
        let (_, body) = compose(day(), &facts, &analysis, None);
        assert!(has(&body, "警告はありません"));
        assert!(has(
            &body,
            "記録 1 件を、他の人の承認済みの記録と見比べました。\n近い人はいません\n"
        ));
        assert!(has(&body, "割れた回はありません (前日の認証 7 回)"));
    }

    #[test]
    fn a_near_person_is_reported_but_never_the_same_person() {
        let near = other("鈴木 花子", 7);
        let mut me = enrolled("山田\n太郎", 7, true);
        // 自分自身の承認済みの記録 (同じ指) は比べない
        let mine = Other {
            employee_id: me.employee_id,
            name: "山田 太郎".into(),
            record: me.record.clone(),
        };
        let facts = Facts {
            enrolled: vec![me.clone()],
            others: vec![mine.clone(), near.clone()],
            ..Default::default()
        };
        let analysis = analyze(&facts);
        assert_eq!(analysis.hits.len(), 1, "{analysis:?}");
        let hit = &analysis.hits[0];
        assert_eq!(hit.near_name, "鈴木 花子");
        assert!(hit.per_device);
        // 記録は同じ指の 3 件。合格した件の数はその中に収まる
        assert_eq!(hit.total, 3);
        assert!((1..=3).contains(&hit.hits), "{hit:?}");
        let (_, body) = compose(day(), &facts, &analysis, None);
        assert!(has(&body, "警告 1 件"));
        let line = format!(
            "・山田 太郎さんの登録 (端末ごとの記録) が 鈴木 花子さん に近い (3 枚中 {} 枚が合格・規則 {}・点数 {}/{}/{})\n",
            hit.hits, hit.rule, hit.scores[0], hit.scores[1], hit.scores[2]
        );
        assert!(has(&body, &line));
        assert!(has(&body, "【この日報の見方】"));
        // 初回の記録の言い方
        me.per_device = false;
        let facts = Facts {
            enrolled: vec![me],
            others: vec![near],
            ..Default::default()
        };
        let (_, body) = compose(day(), &facts, &analyze(&facts), None);
        assert!(has(&body, "(初回の記録)"));
    }

    #[test]
    fn too_many_records_are_capped_and_counted() {
        let facts = Facts {
            enrolled: (0..COMPARE_MAX + 3)
                .map(|_| enrolled("山田", 5, false))
                .collect(),
            ..Default::default()
        };
        let analysis = analyze(&facts);
        assert_eq!((analysis.compared, analysis.omitted), (COMPARE_MAX, 3));
        let (_, body) = compose(day(), &facts, &analysis, None);
        assert!(has(
            &body,
            "(記録が多いので、ほかの 3 件は見比べていません)"
        ));
    }

    #[test]
    fn hit_of_skips_malformed_near_entries() {
        let e = enrolled("山田", 5, false);
        let o = other("鈴木", 7);
        let id = o.employee_id.to_string();
        let others = [o];
        assert!(hit_of(&e, &json!({}), &others).is_none());
        assert!(hit_of(&e, &json!({"employee_id": "x"}), &others).is_none());
        // 相手が引けない
        let stranger = Uuid::new_v4().to_string();
        assert!(hit_of(
            &e,
            &json!({"employee_id": stranger, "rule": "A", "scores": []}),
            &others
        )
        .is_none());
        assert!(hit_of(&e, &json!({"employee_id": id}), &others).is_none());
        assert!(hit_of(&e, &json!({"employee_id": id, "rule": "A"}), &others).is_none());
        // 点数が足りなくても落ちない
        let hit = hit_of(
            &e,
            &json!({"employee_id": id, "rule": "B", "scores": [1, 2]}),
            &others,
        )
        .unwrap();
        assert_eq!(hit.scores, [1, 2, 0]);
        // 枚数が無い (古い形) なら 0、在れば読む
        assert_eq!((hit.hits, hit.total), (0, 0));
        let hit = hit_of(
            &e,
            &json!({"employee_id": id, "rule": "A", "scores": [60, 61, 80], "hits": 4, "total": 6}),
            &others,
        )
        .unwrap();
        assert_eq!((hit.hits, hit.total), (4, 6));
    }

    #[test]
    fn mismatches_are_listed_in_japan_time() {
        let mut full = mismatch("山田\n太郎", "self");
        full.fv_score = Some(800);
        full.via = Some("fp".into());
        full.rule = Some("C".into());
        let facts = Facts {
            shots: 30,
            mismatches: vec![full, mismatch("鈴木", "other"), mismatch("佐藤", "none")],
            ..Default::default()
        };
        let (_, body) = compose(day(), &facts, &analyze(&facts), None);
        assert!(has(&body, "警告 3 件"));
        assert!(has(&body, "一番近い登録を選びます。"));
        assert!(has(&body, "前日の認証 30 回のうち 3 回ありました。\n"));
        assert!(has(&body, "・09:12 山田 太郎さん (本人として通過): 静脈の模様 → 枠 12 / 指紋互換 → 枠 34 (静脈の模様の点数 800、決め手は指紋互換 (規則 C))\n"));
        assert!(has(
            &body,
            "・09:12 鈴木さん (他人の登録に当たり通さず): 静脈の模様 → 枠 12 / 指紋互換 → 枠 34\n"
        ));
        assert!(has(&body, "(誰にも当たらず通さず)"));
        assert!(has(&body, "(「枠 N」は持ち主を送らない古い端末の回です。"));
    }

    #[test]
    fn mismatch_owners_are_named() {
        let mut m = mismatch("本多 優鷹", "self");
        m.fv_owner = Owner::Me;
        m.fp_owner = Owner::Other("森\n明日花".into());
        m.via = Some("FV".into());
        m.rule = Some("A".into());
        let mut odd = mismatch("岡野", "self");
        odd.fv_owner = Owner::Me;
        odd.fp_owner = Owner::Me;
        odd.via = Some("X".into());
        odd.rule = Some("B".into());
        let facts = Facts {
            shots: 28,
            mismatches: vec![m, odd],
            ..Default::default()
        };
        let (_, body) = compose(day(), &facts, &analyze(&facts), None);
        assert!(has(&body, "・09:12 本多 優鷹さん (本人として通過): 静脈の模様 → 本人の登録 / 指紋互換 → 森 明日花さんの登録 (決め手は静脈の模様 (規則 A))\n"));
        // 知らない層の名前はそのまま
        assert!(has(&body, "(決め手はX (規則 B))"));
        // 持ち主が全部分かれば枠の番号の注記は出さない
        assert!(!has(&body, "「枠 N」"));
    }

    #[test]
    fn owner_of_resolves_me_other_and_unknown() {
        let me = Uuid::new_v4();
        let other = Uuid::new_v4();
        assert_eq!(Owner::of(me, None, None), Owner::Unknown);
        assert_eq!(Owner::of(me, Some(me), Some("本多".into())), Owner::Me);
        assert_eq!(
            Owner::of(me, Some(other), Some("森".into())),
            Owner::Other("森".into())
        );
        assert_eq!(
            Owner::of(me, Some(other), None),
            Owner::Other("名簿に無い乗務員".into())
        );
    }

    fn labels_of(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn device_name_uses_the_label_or_the_same_fallback_as_the_admin_page() {
        let labels = labels_of(&[
            ("0f8e2c4a-1111-4222-8333-944455556666", "テスト端末 1"),
            ("alarm:abcdef0123456789", "テスト端末 2"),
        ]);
        // 名前があればそれ (Vein Station の鍵も)
        assert_eq!(
            device_name("0f8e2c4a-1111-4222-8333-944455556666", Some(&labels)),
            "テスト端末 1"
        );
        assert_eq!(
            device_name("alarm:abcdef0123456789", Some(&labels)),
            "テスト端末 2"
        );
        // 名前が無い: UUID の形は頭 8 文字
        assert_eq!(
            device_name("1a2b3c4d-0000-4000-8000-000000000000", Some(&labels)),
            "1a2b3c4d"
        );
        // Vein Station の鍵 (alarm: / alarm-) は後ろの頭 8 文字
        assert_eq!(
            device_name("alarm:fedcba9876543210", Some(&labels)),
            "Vein Station fedcba98"
        );
        assert_eq!(
            device_name("alarm-fedcba9876543210", None),
            "Vein Station fedcba98"
        );
        // labels が引けなかった (None) ときも代わりの名。短い id はそのまま
        assert_eq!(
            device_name("0f8e2c4a-1111-4222-8333-944455556666", None),
            "0f8e2c4a"
        );
        assert_eq!(device_name("kiosk-1", None), "kiosk-1");
    }

    fn hit_with(per_device: bool, device_id: Option<&str>) -> Hit {
        Hit {
            name: "山田 太郎".into(),
            per_device,
            device_id: device_id.map(str::to_owned),
            near_name: "鈴木 花子".into(),
            rule: "A".into(),
            scores: [60, 61, 80],
            hits: 4,
            total: 6,
        }
    }

    #[test]
    fn hit_lines_name_the_device_that_took_the_record() {
        let analysis = Analysis {
            compared: 4,
            omitted: 0,
            hits: vec![
                hit_with(true, Some("0f8e2c4a-1111-4222-8333-944455556666")),
                hit_with(false, Some("alarm:fedcba9876543210")),
                hit_with(false, None),
                hit_with(true, Some("1a2b3c4d-0000-4000-8000-000000000000")),
            ],
        };
        let labels = labels_of(&[
            ("0f8e2c4a-1111-4222-8333-944455556666", "テスト端末\n1"),
            ("alarm:fedcba9876543210", "テスト端末 2"),
        ]);
        let tail = "が 鈴木 花子さん に近い (6 枚中 4 枚が合格・規則 A・点数 60/61/80)\n";
        let (_, body) = compose(day(), &Facts::default(), &analysis, Some(&labels));
        // 端末ごとの記録・端末の id のある初回の記録には名前が付く (改行は空白に)
        assert!(has(
            &body,
            &format!("・山田 太郎さんの登録 (端末ごとの記録: テスト端末 1) {tail}")
        ));
        assert!(has(
            &body,
            &format!("・山田 太郎さんの登録 (初回の記録: テスト端末 2) {tail}")
        ));
        // 端末の id が NULL の初回の記録は今の言葉のまま
        assert!(has(
            &body,
            &format!("・山田 太郎さんの登録 (初回の記録) {tail}")
        ));
        // 名前の無い端末は頭 8 文字
        assert!(has(
            &body,
            &format!("・山田 太郎さんの登録 (端末ごとの記録: 1a2b3c4d) {tail}")
        ));
        // 「見方」に端末名の 1 行。失効の印は付けない
        assert!(has(&body, "・端末ごとの記録の名前は、管理画面の端末一覧の名前です (名前の無い端末は ID の頭 8 文字)。\n"));
        assert!(!has(&body, "失効"));

        // labels が引けなかった (None) ときも代わりの名で書く
        let (_, body) = compose(day(), &Facts::default(), &analysis, None);
        assert!(has(
            &body,
            &format!("・山田 太郎さんの登録 (端末ごとの記録: 0f8e2c4a) {tail}")
        ));
        assert!(has(
            &body,
            &format!("・山田 太郎さんの登録 (初回の記録: Vein Station fedcba98) {tail}")
        ));
    }

    #[test]
    fn hit_of_keeps_the_device_of_the_new_record() {
        let mut e = enrolled("山田", 5, true);
        e.device_id = Some("kiosk-1".into());
        let o = other("鈴木", 7);
        let id = o.employee_id.to_string();
        let hit = hit_of(
            &e,
            &json!({"employee_id": id, "rule": "A", "scores": [60, 61, 80]}),
            &[o],
        )
        .unwrap();
        assert_eq!(hit.device_id.as_deref(), Some("kiosk-1"));
    }

    #[test]
    fn summary_line_has_counts_only() {
        let s = ReportSummary {
            tenants: 3,
            skipped: 1,
            lookup_failed: 1,
            sent: 4,
            failed: 2,
        };
        assert_eq!(
            s.line(),
            "vein: report: tenants 3 skipped 1 lookup_failed 1 sent 4 failed 2"
        );
    }

    #[test]
    fn how_to_read_appears_with_only_shots() {
        let facts = Facts {
            shots: 1,
            shot_log: vec![ShotLog {
                at: at("2026-12-10T01:00:00Z"),
                device_id: "kiosk-1".into(),
            }],
            ..Default::default()
        };
        let (_, body) = compose(day(), &facts, &analyze(&facts), None);
        assert!(has(&body, "・認証ログと照合の記録:"));
    }
}
