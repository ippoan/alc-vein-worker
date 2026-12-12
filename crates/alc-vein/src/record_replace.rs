//! 記録の弱い 1 枚を、診断の撮影で置き換える口 (Refs ippoan/alc-app-s3#390)。
//!
//! 端末の診断画面で「結果を送信」した回 ([`crate::diagnosis_trail`]、R2 に 1 日) の撮影を使い、その端末に配っている記録の
//! 6 枚のうち「どの回とも合わない 1 枚」を、診断で撮ったよく合う 1 回の撮影で置き換える**提案**を出し、押されたら**新しい世代**
//! (origin `replace`) を作る。**人が根拠 (置き換え前後の点数) を見て 1 回押すもので、自動では動かない** (照合のたびの自動の
//! 入れ替えは 2026-11-10 に止めたまま)。承認は登録と同じ判定 ([`crate::generations::judge`]) で、他の人に合えば承認待ち
//! (ユーザー決定 2026-12-12)。
//!
//! `POST /vein/diagnosis-reports/replace` 本文 `{employee_id, run_id, dry_run}`:
//!
//! - 認可は登録の失敗の跡と同じ (端末の鍵・管理者・開発者)。**端末の鍵のときは、その端末が送った診断だけ** (違えば 403
//!   `other_device`)。テナントは呼び出し元のもの。診断が無い 404・24 時間より古い 410・鍵か置き場が無い 503 ([`find_run`])
//! - 置き換え前の記録 = 診断を送った端末に配っている記録 (`POST /vein/verify-shot` の `detail` と同じ選び方)。無ければ 409
//!   `no_approved_module_record`
//! - 計算は [`propose`]。dry run は 200 `{proposal, reason?, weak_index?, weak_stats?, entries?}`: 提案が無ければ `proposal: null` と
//!   `reason`。弱い枚 (`weak_index`・`weak_stats`) と 6 枚それぞれの数 (`entries` = `[{index, passes, coarse_median}]`、弱い枚を
//!   選んだ数そのもの) は、**提案の有無にかかわらず**、弱い枚を選べたとき (`too_few_shots` 以外) に付ける (「弱い 1 枚を調べる」で
//!   入れられる撮影が無くても、どの枚が弱いかは見せるため)。`proposal` の中の `weak_index`・`weak_stats` は互換のため残す。
//!   弱い枚が他の枚より [`OUTLIER_MARGIN`] 以上外れていなければ、記録は悪くないので置き換えを計算せず `reason: "no_outlier"`。
//!   実行は提案が無ければ 409 `no_proposal`
//! - 実行 (`dry_run: false`) は計算をもう一度して、組んだ記録を登録と同じ判定にかけ、新しい世代 (端末 = 診断を送った端末) を作る。
//!   200 `{generation_state: approved|pending, generation, generation_id, weak_index, pick_shot_n, before, after, auto_approve_blocked?}`
//!
//! **撮影・記録は応答に返さない** (点数と枚の番号だけ)。

use std::cmp::Reverse;

use alc_core_wasm::api_error::{internal_error, not_found, ApiError};
use alc_core_wasm::{AuthUser, TenantId};
use axum::{extract::State, http::HeaderMap, http::StatusCode, Extension, Json};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;
use vein_match_search::template_to_charas;

use crate::auth_shots::{
    classify_shot, score_of, served_records, shot_chara, singles_of, EntryScore, ShotKind,
};
use crate::diagnosis_trail::find_run;
use crate::enroll_trail::authorize;
use crate::generations::{judge, no_approved_module_record};
use crate::repo::{GenApproval, NewGeneration, APPROVAL_AUTO, ORIGIN_REPLACE};
use crate::routes::{forbidden, registered_device_id, unreadable_record};
use crate::VeinState;

/// 撮れた回 (`n` = 何回目、撮影)
type Shot = (u8, (ShotKind, Vec<u8>));

/// 提案が無い理由
pub const NO_IMPROVEMENT: &str = "no_improvement";
pub const TOO_FEW_SHOTS: &str = "too_few_shots";
pub const NO_FITTING_SHOT: &str = "no_fitting_shot";
/// 弱い枚が他の枚より飛び抜けて外れていない (記録は悪くない) ので置き換えない
pub const NO_OUTLIER: &str = "no_outlier";

/// 弱い枚の粗い比較の中央値が、他の枚の中央値の中央値よりこれ以上大きいときだけ「外れる枚」として置き換えを考える。
/// 端末の登録の最後の判定 (`VEIN_ENROLL_OUTLIER_MARGIN` = 20) と同じ物差し
pub const OUTLIER_MARGIN: u32 = 20;
const UNREADABLE_RECORD: &str = "unreadable_record";

#[derive(Debug, Deserialize)]
pub(crate) struct ReplaceBody {
    employee_id: Uuid,
    run_id: Uuid,
    dry_run: bool,
}

/// 合格した回の数と、比べた回の数
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Tally {
    pub passes: usize,
    pub total: usize,
}

/// 弱い枚の根拠: 診断の全回のうち、その枚 (単独の記録) と 1:1 で合格した回の数と、粗い比較の中央値
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct WeakStats {
    pub passes: usize,
    pub coarse_median: Option<u32>,
}

/// 記録の 1 枚の数 (弱い枚を選ぶのに使った数そのもの)。`index` は記録の中の位置 (0 始まり)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct EntryStats {
    pub index: usize,
    pub passes: usize,
    pub coarse_median: Option<u32>,
}

/// 弱い枚と、それを選んだ各枚の数。提案の有無にかかわらず dry run の応答に付ける
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Weakness {
    pub weak_index: usize,
    pub weak_stats: WeakStats,
    pub entries: Vec<EntryStats>,
}

/// [`propose`] の結果: 弱い枚 (必ず在る) と、置き換えの提案 (無ければその理由)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assessment {
    pub weakness: Weakness,
    pub proposal: Result<Proposal, &'static str>,
}

/// 1 回ごとの、記録の全体との照合の前後 (入れる撮影の回は除く)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ShotChange {
    pub n: u8,
    pub before_pass: bool,
    pub after_pass: bool,
    pub before_coarse: Option<u32>,
    pub after_coarse: Option<u32>,
}

/// 置き換えの提案。`record` (組んだ記録) は応答に出さない
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Proposal {
    /// 抜く枚 (記録の中の位置、0 始まり)
    pub weak_index: usize,
    pub weak_stats: WeakStats,
    /// 入れる撮影の回 (`n`)
    pub pick_shot_n: u8,
    /// 入れる撮影が、残す枚 (単独の記録) のうち合格で合った数
    pub pick_matches: usize,
    /// 残す枚どうしの合う数 (1 枚ごとに、他の残す枚と合格で合った数) の中央値。`pick_matches` がこれ以上の撮影だけを入れる
    pub kept_matches_median: usize,
    pub before: Tally,
    pub after: Tally,
    pub per_shot: Vec<ShotChange>,
    #[serde(skip)]
    pub record: String,
}

/// 小さい方の中央値 (偶数個なら真ん中の 2 つの小さい方)。空なら `None`
fn median<T: Ord + Copy>(mut v: Vec<T>) -> Option<T> {
    v.sort_unstable();
    v.get(v.len().saturating_sub(1) / 2).copied()
}

fn passed(score: Option<EntryScore>) -> bool {
    score.is_some_and(|e| e.pass)
}

/// 置き換えの提案を作る (DB も R2 も見ない)。`record` は置き換え前の記録 (base64)、`shots` は診断の撮れた回。
///
/// 1. **弱い枚**: 記録の各枚を単独の記録にし、全回の撮影と 1:1 に比べる (`POST /vein/verify-shot` の `detail` の `entries` と
///    同じ比べ)。合格 (認証ログと同じ線) の数が最少、同数なら粗い比較の中央値が最大 (出ないものは最大扱い) の枚 (さらに同じなら前の枚)。
///    その粗い比較の中央値が、他の枚の粗い比較の中央値の中央値より [`OUTLIER_MARGIN`] 以上大きくなければ (どちらかが出なくても)
///    外れる枚は無い = 記録は悪くないので、置き換えを計算せず `no_outlier`
/// 2. **入れてよい撮影**: 残す枚どうしの合う数の中央値 ([`Proposal::kept_matches_median`]) 以上に、残す枚と合う撮影だけ
///    (本どうしの比べは管理者の弱い本の候補 [`crate::auth_shots::entry_scores`] と同じ。新しい閾値は作らない)。1 本も無ければ
///    `no_fitting_shot`
/// 3. **入れる撮影**: 2 の撮影を 1 本ずつ、弱い枚の位置にそのまま入れた記録 (ほかの枚の順は変えない) にし、**その撮影以外の回**を
///    記録の全体と照合し直す (`POST /vein/verify-shot` の判定と同じ)。合格した回が最多、同数なら粗い比較の中央値が最小の撮影
/// 4. 3 の撮影で、置き換え前の記録 (同じ回) より合格が増えなければ `no_improvement`
///
/// 撮れた回が 2 本未満なら `too_few_shots`、記録が読めなければ `unreadable_record` (この 2 つだけは弱い枚も選ばない)。
/// 1 の `no_outlier`・2・4 で提案が無くても、1 の弱い枚 ([`Assessment::weakness`]) は返す。
pub fn propose(record: &str, shots: &[Shot]) -> Result<Assessment, &'static str> {
    let charas = STANDARD
        .decode(record)
        .ok()
        .and_then(|t| template_to_charas(&t).ok())
        .filter(|c| !c.is_empty())
        .ok_or(UNREADABLE_RECORD)?;
    if shots.len() < 2 {
        return Err(TOO_FEW_SHOTS);
    }
    let singles = singles_of(&charas);
    let stats: Vec<WeakStats> = singles
        .iter()
        .map(|single| {
            let scores: Vec<EntryScore> = shots
                .iter()
                .filter_map(|(_, shot)| single.as_deref().and_then(|s| score_of(s, shot)))
                .collect();
            WeakStats {
                passes: scores.iter().filter(|e| e.pass).count(),
                coarse_median: median(scores.iter().filter_map(|e| e.coarse).collect()),
            }
        })
        .collect();
    let weak_index = (0..stats.len())
        .min_by_key(|&i| {
            let s = stats[i];
            (s.passes, Reverse(s.coarse_median.unwrap_or(u32::MAX)))
        })
        .unwrap_or_default();
    let weakness = Weakness {
        weak_index,
        weak_stats: stats[weak_index],
        entries: stats
            .iter()
            .enumerate()
            .map(|(index, s)| EntryStats {
                index,
                passes: s.passes,
                coarse_median: s.coarse_median,
            })
            .collect(),
    };
    let proposal = if is_outlier(&stats, weak_index) {
        replacement(record, shots, &charas, &singles, &stats, weak_index)
    } else {
        Err(NO_OUTLIER)
    };
    Ok(Assessment { weakness, proposal })
}

/// 弱い枚 `weak_index` の粗い比較の中央値が、他の枚の粗い比較の中央値 (出ない枚は除く) の中央値より [`OUTLIER_MARGIN`] 以上
/// 大きいか。どちらかが出なければ外れとしない
fn is_outlier(stats: &[WeakStats], weak_index: usize) -> bool {
    let others = median(
        (0..stats.len())
            .filter(|&i| i != weak_index)
            .filter_map(|i| stats[i].coarse_median)
            .collect(),
    );
    matches!(
        (stats[weak_index].coarse_median, others),
        (Some(weak), Some(others)) if weak >= others.saturating_add(OUTLIER_MARGIN)
    )
}

/// [`propose`] の 2〜4 (弱い枚 `weak_index` を選んだ後の、入れてよい撮影・入れる撮影・前後の比べ)
fn replacement(
    record: &str,
    shots: &[Shot],
    charas: &[impl AsRef<[u8]>],
    singles: &[Option<String>],
    stats: &[WeakStats],
    weak_index: usize,
) -> Result<Proposal, &'static str> {
    let kept: Vec<Vec<u8>> = (0..charas.len())
        .filter(|&i| i != weak_index)
        .map(|i| charas[i].as_ref().to_vec())
        .collect();
    let kept_singles: Vec<Option<&str>> = (0..singles.len())
        .filter(|&i| i != weak_index)
        .map(|i| singles[i].as_deref())
        .collect();
    // 特徴量 `chara` が、残す枚 (単独の記録。`skip` の枚を除く) のうち合格で合った数
    let fits = |chara: &[u8], skip: Option<usize>| {
        let shot = (ShotKind::Chara, chara.to_vec());
        kept_singles
            .iter()
            .enumerate()
            .filter(|(j, s)| Some(*j) != skip && passed(s.and_then(|s| score_of(s, &shot))))
            .count()
    };
    let kept_median =
        median((0..kept.len()).map(|i| fits(&kept[i], Some(i))).collect()).unwrap_or(0);
    let before: Vec<Option<EntryScore>> = shots.iter().map(|(_, s)| score_of(record, s)).collect();
    let best = shots
        .iter()
        .enumerate()
        .filter_map(|(c, (_, shot))| {
            let chara = shot_chara(shot)?;
            let pick_matches = fits(&chara, None);
            if pick_matches < kept_median {
                return None;
            }
            // 弱い枚の位置にそのまま入れる (残す枚の順を変えない。記録の全体の照合は枚の順に効くため)
            let mut six = kept.clone();
            six.insert(weak_index, chara);
            let new_record = crate::matcher::enroll_template(&six).ok()?;
            let after: Vec<(usize, Option<EntryScore>)> = (0..shots.len())
                .filter(|&i| i != c)
                .map(|i| (i, score_of(&new_record, &shots[i].1)))
                .collect();
            let passes = after.iter().filter(|(_, e)| passed(*e)).count();
            let coarse = median(
                after
                    .iter()
                    .filter_map(|(_, e)| e.and_then(|e| e.coarse))
                    .collect(),
            );
            Some((c, pick_matches, new_record, after, passes, coarse))
        })
        .max_by_key(|(c, _, _, _, passes, coarse)| {
            (*passes, Reverse(coarse.unwrap_or(u32::MAX)), Reverse(*c))
        });
    let Some((c, pick_matches, new_record, after, after_passes, _)) = best else {
        return Err(NO_FITTING_SHOT);
    };
    let before_passes = after.iter().filter(|(i, _)| passed(before[*i])).count();
    if after_passes <= before_passes {
        return Err(NO_IMPROVEMENT);
    }
    let total = after.len();
    let per_shot = after
        .iter()
        .map(|&(i, a)| ShotChange {
            n: shots[i].0,
            before_pass: passed(before[i]),
            after_pass: passed(a),
            before_coarse: before[i].and_then(|e| e.coarse),
            after_coarse: a.and_then(|e| e.coarse),
        })
        .collect();
    Ok(Proposal {
        weak_index,
        weak_stats: stats[weak_index],
        pick_shot_n: shots[c].0,
        pick_matches,
        kept_matches_median: kept_median,
        before: Tally {
            passes: before_passes,
            total,
        },
        after: Tally {
            passes: after_passes,
            total,
        },
        per_shot,
        record: new_record,
    })
}

/// `POST /vein/diagnosis-reports/replace` (モジュールの説明を参照)
pub(crate) async fn replace(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    headers: HeaderMap,
    Json(body): Json<ReplaceBody>,
) -> Result<Json<Value>, ApiError> {
    let caller_device = registered_device_id(&headers)?;
    // 端末の鍵 = ログインが無く端末の id が在る呼び出し ([`authorize`] の最初の条件と同じ)
    let by_device = user.is_none() && caller_device.is_some();
    authorize(user, &headers)?;
    let run = find_run(&state, tenant_id, body.employee_id, body.run_id).await?;
    if by_device && run.device_id != caller_device {
        return Err(forbidden(
            "other_device",
            "この端末が送った診断だけを使えます",
        ));
    }
    let shots: Vec<Shot> = run
        .shots
        .iter()
        .filter_map(|s| classify_shot(&s.shot).map(|shot| (s.n, shot)))
        .collect();
    let device_id = run.device_id;
    let gens = state
        .templates
        .servable_generations(tenant_id, Some(body.employee_id), device_id.as_deref())
        .await
        .map_err(|e| internal_error("vein record_replace servable_generations", e))?;
    let record = served_records(&gens, device_id.as_deref(), false)
        .into_iter()
        .find(|(id, _)| *id == body.employee_id)
        .map(|(_, r)| r)
        .ok_or_else(|| {
            no_approved_module_record("配っている記録が在る乗務員だけ、記録を置き換えられます")
        })?;
    let assessment = match propose(&record, &shots) {
        Err(UNREADABLE_RECORD) => return Err(unreadable_record()),
        other => other,
    };
    if body.dry_run {
        return Ok(Json(match assessment {
            Ok(Assessment { weakness, proposal }) => {
                let mut out = json!({
                    "proposal": proposal.as_ref().ok(),
                    "weak_index": weakness.weak_index,
                    "weak_stats": weakness.weak_stats,
                    "entries": weakness.entries,
                });
                if let Err(reason) = proposal {
                    out["reason"] = json!(reason);
                }
                out
            }
            Err(reason) => json!({ "proposal": null, "reason": reason }),
        }));
    }
    let p = assessment.and_then(|a| a.proposal).map_err(|reason| {
        (
            StatusCode::CONFLICT,
            Json(json!({ "error": "no_proposal", "reason": reason })),
        )
    })?;
    let approved = state
        .templates
        .approved_generations(tenant_id)
        .await
        .map_err(|e| internal_error("vein record_replace approved_generations", e))?;
    // 登録と同じ判定 (本人の承認済みの記録と合い、他の人に合わないときだけ自動承認)
    let blocked = judge(&approved, body.employee_id, &p.record).map(|j| j.blocked);
    let auto = matches!(blocked, Some(None));
    let created = state
        .templates
        .create_generation(
            tenant_id,
            &NewGeneration {
                employee_id: body.employee_id,
                device_id,
                record: p.record.clone(),
                origin: ORIGIN_REPLACE,
                approval: if auto {
                    GenApproval::Approved(APPROVAL_AUTO)
                } else {
                    GenApproval::Pending
                },
            },
        )
        .await
        .map_err(|e| internal_error("vein record_replace create_generation", e))?
        .ok_or_else(|| not_found("employee_not_found"))?;
    let mut out = json!({
        "generation_state": if auto { "approved" } else { "pending" },
        "generation": created.generation,
        "generation_id": created.id,
        "weak_index": p.weak_index,
        "pick_shot_n": p.pick_shot_n,
        "before": p.before,
        "after": p.after,
    });
    if let Some(Some(reason)) = blocked {
        out["auto_approve_blocked"] = json!(reason);
    }
    Ok(Json(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stats(medians: &[Option<u32>]) -> Vec<WeakStats> {
        medians
            .iter()
            .map(|&coarse_median| WeakStats {
                passes: 0,
                coarse_median,
            })
            .collect()
    }

    #[test]
    fn an_entry_is_an_outlier_only_when_it_is_the_margin_above_the_others_median() {
        // 診断 10 回で 8 回通る記録の実例: 一番大きい 49 も他の 5 枚の中央値 42 から 7 しか離れていない
        let fine = stats(&[Some(49), Some(45), Some(37), Some(42), Some(44), Some(31)]);
        assert!(!is_outlier(&fine, 0));
        // 他が 40 前後で 1 枚だけ 72 (中央値 40 から 32 離れる)
        let one_off = stats(&[Some(40), Some(41), Some(39), Some(72), Some(42), Some(38)]);
        assert!(is_outlier(&one_off, 3));
        // ちょうど OUTLIER_MARGIN 離れれば外れ、1 足りなければ外れではない
        let edge = |weak| stats(&[Some(40), Some(40), Some(weak), Some(40), Some(40), Some(40)]);
        assert!(is_outlier(&edge(40 + OUTLIER_MARGIN), 2));
        assert!(!is_outlier(&edge(39 + OUTLIER_MARGIN), 2));
        // 弱い枚・他の枚のどちらかの数が出なければ外れとしない (出ない他の枚は中央値から除く)
        assert!(!is_outlier(&stats(&[None, Some(40), Some(40)]), 0));
        assert!(!is_outlier(&stats(&[Some(90), None, None]), 0));
        assert!(is_outlier(&stats(&[Some(90), None, Some(40)]), 0));
    }
}
