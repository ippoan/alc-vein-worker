//! モジュールの覚え (学習記録) から本人と確かめた件を選び、端末に配る記録の弱い本と入れ替える
//! (`POST /vein/templates/{id}/module/devices/rotate` の `study_record`。Refs ippoan/alc-app#817)。
//!
//! モジュールは照合で当たるたびに、当たった枠の覚え (最大 6 件) に撮影を足し、覚えだけで本人として当たる
//! (登録が他人のものでも)。覚え込みの記録 (`READ_ENROLL` + STUDY) を受け、次の両方を満たす件だけを「いい件」とする:
//!
//! - **本人**: 本人の承認済みの記録の本 (1 本ずつ単独の記録にしたもの) の 1 本以上と、合格の線
//!   ([`crate::auth_shots`] の `passes`) で合う
//! - **他の人**: 他の乗務員の承認済みの記録のどれとも、同じ合格の線で合わない ([`crate::auth_shots::passing_others`] と同じ比べ方)
//!
//! 入れ替えるのは 1 回に最大 1 本。配っている記録の本のうち、他の本 (単独の記録) と合格する数がいちばん少ない本
//! (同数なら粗い比較の平均が大きい本) を、いい件で入れ替えた場合を作り、(1) 本どうしの総当たり (順序あり) で
//! 合格する組が増え、(2) 他のいい件を記録の全体に当てて合格する数が減らないものだけを採る (複数なら (1) の増えが大きいもの)。
//! 閾値は認証ログと同じものだけを使い、新しい線は作らない。

use base64::{engine::general_purpose::STANDARD, Engine};
use uuid::Uuid;
use vein_match::REC_LEN;
use vein_match_search::{
    build_template, entry_valid, mix_templates, parse_template, ENTRY, MAXREG, MAXUPD,
    RECORD_MAGIC, REC_SIZE, UPDATE_MAGIC,
};

use crate::auth_shots::{others_matching, strict_check, strict_check_scored};

/// 覚えの 4〜6 件目 (k = 3, 4, 5) は、モジュールが本来の位置より 0xc バイト後ろに保存している
/// (DLL の学習の保存と同じ癖。vein-match-search の learn.rs)。読むときに直す。
const SHIFTED_FROM: usize = 3;
const SHIFT: usize = 0xc;

/// 選んだ結果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refine {
    /// 覚えの見出しの件数 (空の件も数える)
    pub learned: usize,
    /// いい件 (1 件ずつ単独の記録にしたもの、base64。覚えの順)
    pub accepted: Vec<String>,
    /// 入れ替えた本の位置 (配っている記録の中での順、0 始まり)。入れ替えなければ `None`
    pub replaced: Option<usize>,
    /// 配っている記録の本どうしの総当たり (順序あり) で合格した組の数
    pub before_pairs: usize,
    /// 入れ替えた後の同じ数 (入れ替えなければ `before_pairs` と同じ)
    pub after_pairs: usize,
    /// 入れ替えた記録 (mode 1、base64)。入れ替えなければ `None`
    pub record: Option<String>,
}

/// 覚えの読める 1 件 (覚えの中の位置と件)。
pub type Learned = (usize, [u8; ENTRY]);

/// 覚えの 1 件の判定 ([`judge_entries`])。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryJudge {
    /// 覚えの中の位置 (0 始まり。空の件・読めない件は飛ばすので番号は飛ぶことがある)
    pub index: usize,
    /// 本人の承認済みの記録の本の 1 本以上と、合格の線で合う
    pub owner_pass: bool,
    /// 同じ合格の線で合った他の乗務員 (id の昇順。誰とも合わなければ空)
    pub others: Vec<Uuid>,
    /// 件の中身の要約 (件のバイト全体の FNV-1a 64bit、小文字 16 進 16 桁)。中身は復元できない。
    /// 照合の前後で件が書き換わったかを見るためのもの
    pub digest: String,
    /// 本人の承認済みの記録の本 (1 本ずつ単独の記録にしたもの) それぞれとの s2 の最大。1 本も読めなければ `None`。
    /// 合否 (`owner_pass`) とは独立の最大で、合格していない本の s2 のこともある
    pub owner_score: Option<u32>,
}

/// 件のバイト `bytes` の FNV-1a 64bit を小文字 16 進 16 桁で ([`EntryJudge::digest`])。
pub fn digest(bytes: &[u8]) -> String {
    let h = bytes.iter().fold(0xcbf2_9ce4_8422_2325_u64, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    });
    format!("{h:016x}")
}

/// 覚えの各件の判定 ([`judge_entries`])。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StudyJudge {
    /// 覚えの見出しの件数 (空の件も数える)
    pub learned: usize,
    /// 読める件の判定 (覚えの順)。読める件の特徴量と組で持つ
    pub entries: Vec<(EntryJudge, [u8; ENTRY])>,
    /// 他の人と見比べられたか (相手の記録が読めない等で見比べられなければ `false`、各件の `others` は空)
    pub others_checked: bool,
}

/// 覚え込みの記録 `study` (base64) の各件が、本人 (`own` = 本人の承認済みの記録) と他の乗務員 (`others` = 他の人の
/// 承認済みの記録) のどちらと合格の線で合うか。[`refine`] の「いい件」の選び方と同じ判定 (書き換えはしない)。
/// 記録として読めなければ `None`。
pub fn judge_entries(study: &str, own: &[&str], others: &[(Uuid, String)]) -> Option<StudyJudge> {
    let (learned, candidates) = study_entries(&STANDARD.decode(study).ok()?)?;
    let own_singles: Vec<String> = own
        .iter()
        .filter_map(|r| record_entries(r))
        .flat_map(|r| singles(&r.charas()))
        .flatten()
        .collect();
    let charas: Vec<[u8; REC_LEN]> = candidates.iter().map(|(_, e)| chara_of(e)).collect();
    let (matching, others_checked) = match others_matching(&charas, others) {
        Ok(m) => (m, true),
        Err(_) => (vec![vec![]; charas.len()], false),
    };
    let entries = candidates
        .iter()
        .zip(&charas)
        .zip(matching)
        .map(|(((index, e), c), others)| {
            let checks: Vec<(bool, Option<u32>, u32)> = own_singles
                .iter()
                .filter_map(|s| strict_check_scored(s, c))
                .collect();
            (
                EntryJudge {
                    index: *index,
                    owner_pass: checks.iter().any(|(p, _, _)| *p),
                    others,
                    digest: digest(e),
                    owner_score: checks.iter().map(|(_, _, s2)| *s2).max(),
                },
                *e,
            )
        })
        .collect();
    Some(StudyJudge {
        learned,
        entries,
        others_checked,
    })
}

/// 記録の見出し (0x40) と件。
struct Entries {
    head: [u8; 0x40],
    entries: Vec<[u8; ENTRY]>,
}

impl Entries {
    fn charas(&self) -> Vec<[u8; REC_LEN]> {
        self.entries.iter().map(chara_of).collect()
    }
}

fn chara_of(entry: &[u8; ENTRY]) -> [u8; REC_LEN] {
    let mut c = [0u8; REC_LEN];
    c.copy_from_slice(&entry[..REC_LEN]);
    c
}

/// 件の特徴量が読めるか (空の件・壊れた件を捨てる)。
fn usable(entry: &[u8; ENTRY]) -> bool {
    let mut plane = [0u8; vein_match::PLANE_LEN];
    entry_valid(entry) && vein_match::load(&entry[..REC_LEN], REC_LEN as u32, &mut plane).is_ok()
}

/// 記録 (base64) の見出しと件。読めなければ `None`。
fn record_entries(b64: &str) -> Option<Entries> {
    let t = STANDARD.decode(b64).ok()?;
    let (_, plain) = parse_template(&t).ok()?;
    if plain.len() < REC_SIZE || u16::from_le_bytes([plain[0], plain[1]]) != RECORD_MAGIC {
        return None;
    }
    let count = usize::from(plain[0xd]).min(MAXREG);
    let mut head = [0u8; 0x40];
    head.copy_from_slice(&plain[..0x40]);
    let entries = (0..count)
        .map(|k| {
            let mut e = [0u8; ENTRY];
            e.copy_from_slice(&plain[0x40 + k * ENTRY..0x40 + (k + 1) * ENTRY]);
            e
        })
        .collect();
    Some(Entries { head, entries })
}

/// 覚え込みの記録の覚えの件数 (見出しの +0xd) と、読める件 (覚えの中の位置と組、覚えの順)。覚えが無ければ (0, 空)。
/// 記録として読めなければ `None`。
pub fn study_entries(study: &[u8]) -> Option<(usize, Vec<Learned>)> {
    let (_, plain) = parse_template(study).ok()?;
    if plain.len() < REC_SIZE || u16::from_le_bytes([plain[0], plain[1]]) != RECORD_MAGIC {
        return None;
    }
    let upd = &plain[REC_SIZE..];
    if upd.len() < 0x40 || u16::from_le_bytes([upd[0], upd[1]]) != UPDATE_MAGIC {
        return Some((0, vec![]));
    }
    let learned = usize::from(upd[0xd]).min(MAXUPD);
    let entries = (0..learned)
        .filter_map(|k| {
            let off = 0x40 + k * ENTRY + if k >= SHIFTED_FROM { SHIFT } else { 0 };
            // 6 件目はずらした分だけ覚えの領域からはみ出す (照合が読むのは +0x526 まで)。はみ出した所は 0
            let end = (off + ENTRY).min(upd.len());
            let mut e = [0u8; ENTRY];
            e[..end.saturating_sub(off)].copy_from_slice(upd.get(off..end)?);
            usable(&e).then_some((k, e))
        })
        .collect();
    Some((learned, entries))
}

/// 覚え込みの記録 `study` (base64) の覚えの件 `index` (0 始まり。`VEIN SYNC READ <id> STUDY` の件の位置) を、
/// 1 件だけの記録 (base64。認証ログの `shot` と同じ、生のテンプレートの 1 本撮りの記録) に組む。見出しは覚え込みの記録の
/// 登録部のもの、件の切り出しは [`study_entries`]、組み立ては [`refine`] の「いい件」と同じ [`assemble`]
/// (Refs ippoan/alc-app#813: 素の `VEIN IDENTIFY` は照合の撮影を当たった枠の覚えの位置 k に書く)。
/// 記録として読めなければ `Err("invalid_study_record")`、`index` が覚えの件数以上・その件が空か読めなければ
/// `Err("study_index_out_of_range")`。
pub fn study_shot(study: &str, index: usize) -> Result<String, &'static str> {
    const INVALID: &str = "invalid_study_record";
    let head = record_entries(study).ok_or(INVALID)?.head;
    let (_, entries) =
        study_entries(&STANDARD.decode(study).map_err(|_| INVALID)?).ok_or(INVALID)?;
    let (_, entry) = entries
        .iter()
        .find(|(k, _)| *k == index)
        .ok_or("study_index_out_of_range")?;
    assemble(&head, std::slice::from_ref(entry)).ok_or(INVALID)
}

/// 見出し `head` と件 `entries` を、mode 1 (AES のみ) の記録 (base64) に組む。件数と和は組み直す。
fn assemble(head: &[u8; 0x40], entries: &[[u8; ENTRY]]) -> Option<String> {
    let mut plain = vec![0u8; REC_SIZE];
    plain[..0x40].copy_from_slice(head);
    for (k, e) in entries.iter().enumerate() {
        plain[0x40 + k * ENTRY..0x40 + (k + 1) * ENTRY].copy_from_slice(e);
    }
    plain[0xd] = u8::try_from(entries.len()).ok()?;
    // 和の書き直しと mode 1 への組み直しは、端末ごとの記録を混ぜるときと同じもの (mix_templates) に任せる
    let raw = build_template(&plain, 0, 0, &[]).ok()?;
    mix_templates(&[(&raw, MAXREG)])
        .ok()
        .map(|t| STANDARD.encode(t))
}

/// 1 本ずつの単独の記録 (読めない本は `None`)。
fn singles(charas: &[[u8; REC_LEN]]) -> Vec<Option<String>> {
    charas
        .iter()
        .map(|c| crate::matcher::enroll_template(&[c.to_vec()]).ok())
        .collect()
}

/// 本 `i` を、他の本の単独の記録に当てた結果 (合格の数, 粗い比較の点数の平均。点数が無ければ無限大)。
fn strength(charas: &[[u8; REC_LEN]], singles: &[Option<String>], i: usize) -> (usize, f64) {
    let checks: Vec<(bool, Option<u32>)> = singles
        .iter()
        .enumerate()
        .filter(|(j, _)| *j != i)
        .filter_map(|(_, s)| s.as_deref().and_then(|s| strict_check(s, &charas[i])))
        .collect();
    let passed = checks.iter().filter(|(p, _)| *p).count();
    let coarse: Vec<f64> = checks
        .iter()
        .filter_map(|(_, c)| c.map(f64::from))
        .collect();
    let mean = if coarse.is_empty() {
        f64::INFINITY
    } else {
        coarse.iter().sum::<f64>() / coarse.len() as f64
    };
    (passed, mean)
}

/// 本どうしの総当たり (順序あり) で合格した組の数。
fn pair_count(charas: &[[u8; REC_LEN]]) -> usize {
    let singles = singles(charas);
    (0..charas.len())
        .map(|i| strength(charas, &singles, i).0)
        .sum()
}

/// 記録 `record` に当てて合格した特徴量の数。
fn passing_count(record: &str, charas: &[[u8; REC_LEN]]) -> usize {
    charas
        .iter()
        .filter(|c| strict_check(record, &c[..]).is_some_and(|(p, _)| p))
        .count()
}

/// 配っている記録 `served` (base64) と覚え込みの記録 `study` (base64) から選ぶ。`own` は本人の承認済みの記録、
/// `others` は他の乗務員の承認済みの記録。どちらかの記録が読めなければ `None`。
/// 他の人と見比べられないとき (相手を組めない等) は、どの件も「いい件」にしない。
pub fn refine(
    served: &str,
    study: &str,
    own: &[&str],
    others: &[(Uuid, String)],
) -> Option<Refine> {
    let served = record_entries(served)?;
    let judged = judge_entries(study, own, others)?;
    let learned = judged.learned;
    // 本人と合い、他の人と見比べられて誰とも合わない件だけ
    let accepted: Vec<[u8; ENTRY]> = judged
        .entries
        .into_iter()
        .filter(|(j, _)| j.owner_pass && j.others.is_empty() && judged.others_checked)
        .map(|(_, e)| e)
        .collect();

    let charas = served.charas();
    let before_pairs = pair_count(&charas);
    let served_record = assemble(&served.head, &served.entries)?;
    let weakest = {
        let singles = singles(&charas);
        (0..charas.len())
            .map(|i| (i, strength(&charas, &singles, i)))
            .min_by(|(_, a), (_, b)| a.0.cmp(&b.0).then(b.1.total_cmp(&a.1)))
            .map(|(i, _)| i)
    };

    let mut best: Option<(usize, String)> = None;
    if let Some(w) = weakest.filter(|_| charas.len() >= 2) {
        for (ci, cand) in accepted.iter().enumerate() {
            let mut entries = served.entries.clone();
            entries[w] = *cand;
            let after = pair_count(&entries.iter().map(chara_of).collect::<Vec<_>>());
            if after <= before_pairs || best.as_ref().is_some_and(|(b, _)| after <= *b) {
                continue;
            }
            let Some(record) = assemble(&served.head, &entries) else {
                continue;
            };
            let rest: Vec<[u8; REC_LEN]> = accepted
                .iter()
                .enumerate()
                .filter(|(j, _)| *j != ci)
                .map(|(_, e)| chara_of(e))
                .collect();
            if passing_count(&record, &rest) >= passing_count(&served_record, &rest) {
                best = Some((after, record));
            }
        }
    }

    Some(Refine {
        learned,
        accepted: accepted
            .iter()
            .filter_map(|e| assemble(&served.head, std::slice::from_ref(e)))
            .collect(),
        replaced: best.as_ref().and(weakest),
        before_pairs,
        after_pairs: best.as_ref().map_or(before_pairs, |(a, _)| *a),
        record: best.map(|(_, r)| r),
    })
}

/// 端末ごとに足していく覚えの件数の上限 (モジュールの覚えの枠と同じ)。超えたら一番古い件から外す。
pub const KEEP_MAX: usize = MAXUPD;

/// 端末ごとに足していく覚え ([`keep`]) で組む覚え込みの記録の外側の層の mode (0 = 層なし)。
/// alc-app#817 の実機で書き戻せたと確かめたのは mode 0 の覚え込みの記録だけ。
pub const KEEP_MODE: u8 = 0;

/// 登録部 `registered` (記録の平文の先頭 [`REC_SIZE`]) と覚えの件 `learned` (覚えの順、最大 [`MAXUPD`] 件) で、
/// 覚え込みの記録 (base64) を組む。見出しは登録部のまま、覚えの領域は [`UPDATE_MAGIC`] と +0xd に件数。
/// `mode` は外側の層 ([`build_template`] の mode。0 = 層なし / 1 = AES のみ)。モジュールへ書き戻すのは
/// [`KEEP_MODE`] (実機で書き戻せたと確かめたのは mode 0 だけ。Refs ippoan/alc-app#817)。
/// `shifted` なら 4〜6 件目 (k >= 3) を 0xc バイト後ろへずらして置く (モジュールが保存した形。はみ出す所は捨てる)。
/// モジュールへ書き戻すときはずらさない (モジュールは保存するときに自分でずらす。Refs ippoan/alc-app#817)。
/// `learned` が空なら覚えの領域を付けない。登録部が短い・件が多すぎれば `None`。
pub fn compose_study(
    registered: &[u8],
    learned: &[[u8; ENTRY]],
    shifted: bool,
    mode: u8,
) -> Option<String> {
    let mut plain = registered.get(..REC_SIZE)?.to_vec();
    if !learned.is_empty() {
        let mut upd = vec![0u8; REC_SIZE];
        upd[0..2].copy_from_slice(&UPDATE_MAGIC.to_le_bytes());
        upd[0xd] = u8::try_from(learned.len())
            .ok()
            .filter(|n| usize::from(*n) <= MAXUPD)?;
        for (k, e) in learned.iter().enumerate() {
            let off = 0x40
                + k * ENTRY
                + if shifted && k >= SHIFTED_FROM {
                    SHIFT
                } else {
                    0
                };
            let end = (off + ENTRY).min(REC_SIZE);
            upd[off..end].copy_from_slice(&e[..end - off]);
        }
        plain.extend_from_slice(&upd);
    }
    build_template(&plain, 0, mode, &[])
        .ok()
        .map(|t| STANDARD.encode(t))
}

/// 端末ごとに足していく覚え ([`keep`]) の結果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kept {
    /// 履歴 (kind = accepted) に足す記録 (越えた件のうち、その端末の履歴に同じ件が無いもの。1 件だけの記録、base64。足す順)
    pub append: Vec<String>,
    /// 端末に配っている登録部と、その端末で越えた覚えの件 (新しい方から [`KEEP_MAX`] 件、古い順) で組んだ覚え込みの記録
    /// ([`KEEP_MODE`] = mode 0、base64。4〜6 件目はずらさない)。件が無ければ `None`
    pub study: Option<String>,
    /// `study` の覚えの件数
    pub kept: usize,
}

/// 越えた件 (本人と合い、他の人と見比べられて誰とも合わない件。[`refine`] の「いい件」と同じ線) を、その端末の覚えに足す。
/// `served` は端末に配っている記録 (base64)、`history` はその端末の kind = accepted の履歴 (新しい順、base64)。
/// 件の同じ・違うは件 ([`ENTRY`] バイト) で比べる (履歴の記録は見出しが記録ごとに違うため、記録全体では比べない)。
/// 読めない履歴の行は飛ばす。`served` が読めなければ `None`。
pub fn keep(served: &str, judged: &StudyJudge, history: &[String]) -> Option<Kept> {
    let registered = parse_template(&STANDARD.decode(served).ok()?).ok()?.1;
    let served = record_entries(served)?;
    let old: Vec<[u8; ENTRY]> = history
        .iter()
        .filter_map(|r| record_entries(r)?.entries.into_iter().next())
        .collect();
    let mut new: Vec<[u8; ENTRY]> = Vec::new();
    for (j, e) in &judged.entries {
        let passed = j.owner_pass && j.others.is_empty() && judged.others_checked;
        if passed && !old.contains(e) && !new.contains(e) {
            new.push(*e);
        }
    }
    let append = new
        .iter()
        .filter_map(|e| assemble(&served.head, std::slice::from_ref(e)))
        .collect();
    // 新しい順 (今回足す件は後に足すものほど新しい) に並べ、同じ件を除いて新しい方から KEEP_MAX 件、古い順に戻す
    let mut newest: Vec<[u8; ENTRY]> = Vec::new();
    for e in new.iter().rev().chain(&old) {
        if newest.len() < KEEP_MAX && !newest.contains(e) {
            newest.push(*e);
        }
    }
    newest.reverse();
    let study = if newest.is_empty() {
        None
    } else {
        Some(compose_study(&registered, &newest, false, KEEP_MODE)?)
    };
    Some(Kept {
        append,
        study,
        kept: newest.len(),
    })
}

/// テスト用の合成の覚え込みの記録 (本物の指の記録は使わない)。登録は種 `registered`、覚えは種 `learned`
/// (`None` は空の件)。覚えの 4〜6 件目はモジュールと同じく 0xc バイト後ろにずらして置く ([`compose_study`] のずらす側)。
/// `learned` が空なら覚えの領域を付けない。
#[cfg(test)]
pub(crate) fn synthetic_study(registered: &[u64], learned: &[Option<u64>]) -> String {
    let entries: Vec<[u8; ENTRY]> = learned
        .iter()
        .map(|s| s.map_or([0u8; ENTRY], synthetic_entry))
        .collect();
    compose_study(&synthetic_plain(registered), &entries, true, 1).unwrap()
}

/// テスト用: 種 `seeds` の記録の平文 (先頭 [`REC_SIZE`])。
#[cfg(test)]
pub(crate) fn synthetic_plain(seeds: &[u64]) -> Vec<u8> {
    use crate::matcher::{enroll_template, synth};
    let charas: Vec<Vec<u8>> = seeds.iter().map(|s| synth::chara(*s)).collect();
    let t = STANDARD.decode(enroll_template(&charas).unwrap()).unwrap();
    let mut plain = parse_template(&t).unwrap().1;
    plain.truncate(REC_SIZE);
    plain
}

/// テスト用: 種 `seed` の 1 件。
#[cfg(test)]
pub(crate) fn synthetic_entry(seed: u64) -> [u8; ENTRY] {
    let plain = synthetic_plain(&[seed]);
    let mut e = [0u8; ENTRY];
    e.copy_from_slice(&plain[0x40..0x40 + ENTRY]);
    e
}

/// テスト用: ずらさずに組んだ覚え込みの記録 (書き戻す形) を、モジュールが保存したときの形 (4〜6 件目を 0xc 後ろへ) にする。
#[cfg(test)]
pub(crate) fn module_saved(study: &str) -> String {
    let (_, plain) = parse_template(&STANDARD.decode(study).unwrap()).unwrap();
    let upd = &plain[REC_SIZE..];
    let entries: Vec<[u8; ENTRY]> = (0..usize::from(upd[0xd]))
        .map(|k| {
            upd[0x40 + k * ENTRY..0x40 + (k + 1) * ENTRY]
                .try_into()
                .unwrap()
        })
        .collect();
    compose_study(&plain[..REC_SIZE], &entries, true, 1).unwrap()
}

/// テスト用: ずらさずに組んだ覚え込みの記録の覚えの件の特徴量 (モジュールが保存した形にしてから [`study_entries`] で読む)。
#[cfg(test)]
pub(crate) fn kept_charas(study: &str) -> Vec<Vec<u8>> {
    study_entries(&STANDARD.decode(module_saved(study)).unwrap())
        .unwrap()
        .1
        .iter()
        .map(|(_, e)| e[..REC_LEN].to_vec())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::matcher::{enroll_template, synth};

    fn record(seeds: &[u64]) -> String {
        let charas: Vec<Vec<u8>> = seeds.iter().map(|s| synth::chara(*s)).collect();
        enroll_template(&charas).unwrap()
    }

    fn seeds_of(b64: &str) -> Vec<[u8; REC_LEN]> {
        record_entries(b64).unwrap().charas()
    }

    #[test]
    fn study_entries_fix_the_shifted_ones_and_drop_empty_ones() {
        let study = synthetic_study(&[1, 2], &[Some(3), None, Some(4), Some(5), None, Some(6)]);
        let (learned, entries) = study_entries(&STANDARD.decode(&study).unwrap()).unwrap();
        assert_eq!(learned, 6);
        assert_eq!(
            entries.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
            [0, 2, 3, 5]
        );
        let got: Vec<[u8; REC_LEN]> = entries.iter().map(|(_, e)| chara_of(e)).collect();
        let want: Vec<[u8; REC_LEN]> = [3, 4, 5, 6]
            .iter()
            .map(|s| seeds_of(&record(&[*s]))[0])
            .collect();
        assert_eq!(got, want);
        // 覚えの無い記録 (8156 のまま) は 0 件。記録でなければ読めない
        let plain = synthetic_study(&[1, 2], &[]);
        assert_eq!(
            study_entries(&STANDARD.decode(plain).unwrap()),
            Some((0, vec![]))
        );
        assert_eq!(study_entries(b"not a record"), None);
    }

    #[test]
    fn study_shot_makes_a_single_entry_record_of_the_learned_entry() {
        let study = synthetic_study(&[1, 2], &[Some(3), None, Some(4), Some(5)]);
        for (index, seed) in [(0, 3), (2, 4), (3, 5)] {
            let shot = study_shot(&study, index).unwrap();
            assert!(STANDARD
                .decode(&shot)
                .unwrap()
                .starts_with(&vein_match_search::TEMPLATE_MAGIC.to_le_bytes()));
            assert_eq!(seeds_of(&shot), seeds_of(&record(&[seed])));
        }
        assert_eq!(study_shot(&study, 1), Err("study_index_out_of_range"));
        assert_eq!(study_shot(&study, 4), Err("study_index_out_of_range"));
        assert_eq!(
            study_shot(&synthetic_study(&[1], &[]), 0),
            Err("study_index_out_of_range")
        );
        assert_eq!(study_shot("***", 0), Err("invalid_study_record"));
        assert_eq!(study_shot("AAEC", 0), Err("invalid_study_record"));
    }

    #[test]
    fn refine_replaces_the_weakest_entry_with_an_own_entry() {
        let served = record(&[1, 1, 1, 1, 1, 9]);
        let base = record(&[8, 8, 8]);
        let other = record(&[8, 8, 7]);
        // 覚え: 本人 (1)・他の人だけ (7)・本人にも他の人にも合う (8)・空・ずれた位置の本人 (1)
        let study = synthetic_study(&[1], &[Some(1), Some(7), Some(8), Some(1), None]);
        let r = refine(
            &served,
            &study,
            &[&base, &served],
            &[(Uuid::new_v4(), other)],
        )
        .unwrap();
        assert_eq!(r.learned, 5);
        assert_eq!(r.accepted.len(), 2);
        for a in &r.accepted {
            assert_eq!(seeds_of(a), seeds_of(&record(&[1])));
        }
        assert_eq!(
            (r.replaced, r.before_pairs, r.after_pairs),
            (Some(5), 20, 30)
        );
        assert_eq!(
            seeds_of(r.record.as_deref().unwrap()),
            seeds_of(&record(&[1; 6]))
        );
    }

    #[test]
    fn judge_entries_tell_the_owner_and_the_others_apart() {
        let other = Uuid::new_v4();
        let others = [(other, record(&[8, 8, 7]))];
        let study = synthetic_study(&[1], &[Some(1), Some(7), Some(8), None]);
        let j = judge_entries(&study, &[&record(&[8, 8, 8]), &record(&[1, 9])], &others).unwrap();
        assert_eq!((j.learned, j.others_checked), (4, true));
        let got: Vec<(usize, bool, Vec<Uuid>)> = j
            .entries
            .into_iter()
            .map(|(e, _)| (e.index, e.owner_pass, e.others))
            .collect();
        assert_eq!(
            got,
            vec![
                (0, true, vec![]),
                (1, false, vec![other]),
                (2, true, vec![other])
            ]
        );
        // 要約は件のバイトの FNV-1a 64、本人との点数は読める本との s2 の最大 (合格しない件でも出る)
        let j = judge_entries(&study, &[&record(&[8, 8, 8]), &record(&[1, 9])], &others).unwrap();
        for (e, bytes) in &j.entries {
            assert_eq!(e.digest, digest(bytes));
            assert!(e.owner_score.is_some(), "{e:?}");
        }
        assert_ne!(j.entries[0].0.digest, j.entries[1].0.digest);
        // 他の人と見比べられなければ、見比べられなかったと返す。本人の本が無ければ点数は無い
        let broken = [(other, "AAEC".to_owned())];
        let j = judge_entries(&study, &[], &broken).unwrap();
        assert!(!j.others_checked);
        assert!(j
            .entries
            .iter()
            .all(|(e, _)| !e.owner_pass && e.others.is_empty() && e.owner_score.is_none()));
        assert_eq!(judge_entries("***", &[], &[]), None);
    }

    #[test]
    fn digest_is_fnv1a_64_of_the_entry_bytes() {
        assert_eq!(digest(b""), "cbf29ce484222325");
        assert_eq!(digest(b"a"), "af63dc4c8601ec8c");
        let e = synthetic_entry(1);
        assert_eq!(digest(&e), digest(&synthetic_entry(1)));
        let mut changed = e;
        changed[ENTRY - 1] ^= 1;
        assert_ne!(digest(&e), digest(&changed));
        assert_eq!(digest(&e).len(), 16);
    }

    #[test]
    fn refine_keeps_the_record_unless_it_gets_better() {
        let served = record(&[1; 6]);
        let study = synthetic_study(&[1], &[Some(1)]);
        let r = refine(&served, &study, &[&served], &[]).unwrap();
        assert_eq!(r.accepted.len(), 1);
        assert_eq!((r.replaced, r.before_pairs, r.after_pairs), (None, 30, 30));
        assert_eq!(r.record, None);
        // 本人と合わない件は使わない。他の人と見比べられなければ使わない
        let r = refine(&record(&[1, 9]), &study, &[&record(&[5])], &[]).unwrap();
        assert!(r.accepted.is_empty());
        let broken = vec![(Uuid::new_v4(), "AAEC".to_owned())];
        let r = refine(&record(&[1, 9]), &study, &[&served], &broken).unwrap();
        assert!(r.accepted.is_empty());
        // 読めない記録
        assert_eq!(refine("AAEC", &study, &[], &[]), None);
        assert_eq!(refine(&served, "***", &[], &[]), None);
    }

    fn judged(study: &str, own: &[&str], others: &[(Uuid, String)]) -> StudyJudge {
        judge_entries(study, own, others).unwrap()
    }

    #[test]
    fn compose_study_for_writing_back_reads_back_after_the_module_shifts_it() {
        let registered = synthetic_plain(&[1, 2]);
        let entries: Vec<[u8; ENTRY]> = (11..17).map(synthetic_entry).collect();
        let unshifted = compose_study(&registered, &entries, false, KEEP_MODE).unwrap();
        // 書き戻す形は詰めたまま (4 件目も 0x40 + 3 * ENTRY から)
        let (hdr, plain) = parse_template(&STANDARD.decode(&unshifted).unwrap()).unwrap();
        // 書き戻す形は mode 0 (層なし)。parse_template で読み戻せる
        assert_eq!(hdr.mode, 0);
        assert_eq!(hdr.plain_len as usize, 2 * REC_SIZE);
        assert_eq!(&plain[..REC_SIZE], &registered[..]);
        let upd = &plain[REC_SIZE..];
        assert_eq!(u16::from_le_bytes([upd[0], upd[1]]), UPDATE_MAGIC);
        assert_eq!(upd[0xd], 6);
        assert_eq!(&upd[0x40 + 3 * ENTRY..0x40 + 4 * ENTRY], &entries[3][..]);
        // モジュールが保存した形 (4〜6 件目を 0xc 後ろへ) を読むと元の件の列に戻る (6 件目ははみ出す 0xc バイトだけ 0)
        let saved = module_saved(&unshifted);
        let (learned, got) = study_entries(&STANDARD.decode(&saved).unwrap()).unwrap();
        assert_eq!(learned, 6);
        assert_eq!(
            got.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
            [0, 1, 2, 3, 4, 5]
        );
        for (k, (_, e)) in got.iter().enumerate() {
            let keep = if k == 5 { ENTRY - SHIFT } else { ENTRY };
            assert_eq!(&e[..keep], &entries[k][..keep]);
            assert!(e[keep..].iter().all(|b| *b == 0));
        }
        // ずらす側は synthetic_study と同じ
        let seeds: Vec<Option<u64>> = (11..17).map(Some).collect();
        assert_eq!(saved, synthetic_study(&[1, 2], &seeds));
        // 覚えが無ければ覚えの領域を付けない。件が多すぎる・登録部が短ければ組まない
        let bare = compose_study(&registered, &[], false, KEEP_MODE).unwrap();
        assert_eq!(
            parse_template(&STANDARD.decode(bare).unwrap())
                .unwrap()
                .1
                .len(),
            REC_SIZE
        );
        assert_eq!(
            compose_study(&registered, &[entries[0]; 7], false, KEEP_MODE),
            None
        );
        assert_eq!(
            compose_study(&registered[..0x40], &entries, false, KEEP_MODE),
            None
        );
        // 層の mode は引数どおり (1 = AES のみも読み戻せる)
        let aes = compose_study(&registered, &entries, false, 1).unwrap();
        let (hdr, plain1) = parse_template(&STANDARD.decode(&aes).unwrap()).unwrap();
        assert_eq!(hdr.mode, 1);
        assert_eq!(plain1, plain);
    }

    #[test]
    fn keep_adds_new_passed_entries_and_keeps_the_newest_six() {
        let served = record(&[1, 2, 3, 4, 5, 6]);
        let own = [served.as_str()];
        let other = [(Uuid::new_v4(), record(&[8, 8, 8]))];
        // 越えるのは本人の 1〜6 (同じ件の 2 回目は 1 回に数える)。他の人 (8)・どちらでもない (9) は足さない
        let study = synthetic_study(
            &[1],
            &[Some(1), Some(8), Some(2), Some(1), Some(9), Some(3)],
        );
        let k = keep(&served, &judged(&study, &own, &other), &[]).unwrap();
        assert_eq!(k.append.len(), 3);
        for (a, s) in k.append.iter().zip([1, 2, 3]) {
            assert_eq!(seeds_of(a), seeds_of(&record(&[s])));
        }
        assert_eq!(k.kept, 3);
        let study_out = k.study.unwrap();
        let registered = parse_template(&STANDARD.decode(&served).unwrap())
            .unwrap()
            .1;
        let got = parse_template(&STANDARD.decode(&study_out).unwrap())
            .unwrap()
            .1;
        assert_eq!(&got[..REC_SIZE], &registered[..REC_SIZE]);
        let want: Vec<Vec<u8>> = [1, 2, 3]
            .iter()
            .map(|s| seeds_of(&record(&[*s]))[0].to_vec())
            .collect();
        assert_eq!(kept_charas(&study_out), want);

        // 履歴 (新しい順) に在る件は足さない。新しい方から 6 件を古い順に。読めない行は飛ばす
        let history: Vec<String> = k
            .append
            .iter()
            .rev()
            .cloned()
            .chain(["AAEC".to_owned()])
            .collect();
        let study = synthetic_study(&[1], &[Some(3), Some(4), Some(5), Some(6)]);
        let k = keep(&served, &judged(&study, &own, &other), &history).unwrap();
        assert_eq!(k.append.len(), 3);
        assert_eq!(k.kept, 6);
        let want: Vec<Vec<u8>> = [1, 2, 3, 4, 5, 6]
            .iter()
            .map(|s| seeds_of(&record(&[*s]))[0].to_vec())
            .collect();
        assert_eq!(kept_charas(k.study.as_deref().unwrap()), want);
        // 7 件目で一番古い件 (1) が外れる (履歴は消さない = 呼び手が足すだけ)
        let history: Vec<String> = k
            .append
            .iter()
            .rev()
            .chain(history.iter())
            .cloned()
            .collect();
        let served7 = record(&[1, 2, 3, 4, 5, 7]);
        let own7 = [served7.as_str(), served.as_str()];
        let study = synthetic_study(&[1], &[Some(7)]);
        let k = keep(&served, &judged(&study, &own7, &other), &history).unwrap();
        assert_eq!((k.append.len(), k.kept), (1, 6));
        let want: Vec<Vec<u8>> = [2, 3, 4, 5, 6, 7]
            .iter()
            .map(|s| seeds_of(&record(&[*s]))[0].to_vec())
            .collect();
        assert_eq!(kept_charas(k.study.as_deref().unwrap()), want);
    }

    #[test]
    fn keep_without_passed_entries_composes_nothing() {
        let served = record(&[1, 2]);
        let study = synthetic_study(&[1], &[Some(9)]);
        let k = keep(&served, &judged(&study, &[&served], &[]), &[]).unwrap();
        assert_eq!(
            k,
            Kept {
                append: vec![],
                study: None,
                kept: 0
            }
        );
        // 他の人と見比べられなければ越えない
        let study = synthetic_study(&[1], &[Some(1)]);
        let broken = [(Uuid::new_v4(), "AAEC".to_owned())];
        let k = keep(&served, &judged(&study, &[&served], &broken), &[]).unwrap();
        assert_eq!(k.kept, 0);
        // 配っている記録が読めなければ組まない
        let j = judged(&study, &[&served], &[]);
        assert_eq!(keep("AAEC", &j, &[]), None);
        assert_eq!(keep("***", &j, &[]), None);
    }
}
