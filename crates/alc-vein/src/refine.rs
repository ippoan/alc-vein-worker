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

use crate::auth_shots::{others_matching, strict_check};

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
            let owner_pass = own_singles
                .iter()
                .any(|s| strict_check(s, c).is_some_and(|(p, _)| p));
            (
                EntryJudge {
                    index: *index,
                    owner_pass,
                    others,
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

/// テスト用の合成の覚え込みの記録 (本物の指の記録は使わない)。登録は種 `registered`、覚えは種 `learned`
/// (`None` は空の件)。覚えの 4〜6 件目はモジュールと同じく 0xc バイト後ろにずらして置く。`learned` が空なら覚えの領域を付けない。
#[cfg(test)]
pub(crate) fn synthetic_study(registered: &[u64], learned: &[Option<u64>]) -> String {
    use crate::matcher::{enroll_template, synth};
    let plain_of = |seeds: &[u64]| {
        let charas: Vec<Vec<u8>> = seeds.iter().map(|s| synth::chara(*s)).collect();
        let t = STANDARD.decode(enroll_template(&charas).unwrap()).unwrap();
        parse_template(&t).unwrap().1
    };
    let mut plain = plain_of(registered);
    plain.truncate(REC_SIZE);
    if !learned.is_empty() {
        let mut upd = vec![0u8; REC_SIZE];
        upd[0..2].copy_from_slice(&UPDATE_MAGIC.to_le_bytes());
        upd[0xd] = learned.len() as u8;
        for (k, seed) in learned.iter().enumerate() {
            let Some(seed) = seed else { continue };
            let one = plain_of(&[*seed]);
            let off = 0x40 + k * ENTRY + if k >= SHIFTED_FROM { SHIFT } else { 0 };
            let end = (off + ENTRY).min(REC_SIZE);
            upd[off..end].copy_from_slice(&one[0x40..0x40 + (end - off)]);
        }
        plain.extend_from_slice(&upd);
    }
    STANDARD.encode(build_template(&plain, 0, 1, &[]).unwrap())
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
        // 他の人と見比べられなければ、見比べられなかったと返す
        let broken = [(other, "AAEC".to_owned())];
        let j = judge_entries(&study, &[], &broken).unwrap();
        assert!(!j.others_checked);
        assert!(j
            .entries
            .iter()
            .all(|(e, _)| !e.owner_pass && e.others.is_empty()));
        assert_eq!(judge_entries("***", &[], &[]), None);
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
}
