//! 指静脈の認証ログの口 (Refs ippoan/alc-app-s3#352)。認証のたびに端末がその場の撮影と認証の状態を送り、
//! ここが撮影を `chara_verify` にかけて結果を残す。本番の判定はモジュールのままで、ここは記録するだけ。
//! 閾値や計算を直したら、残した撮影で判定し直せる (判定の表に行を足す。前の判定は消さない)。
//!
//! - `POST /vein/auth-shots` (端末の鍵。`X-Device-Id` 必須) → 撮影を暗号化して保存し、本人の記録との 1:1 の判定も残す。
//!   撮影は `shot` か、覚え込みの記録の件 (`study_record` + `study_index`。サーバーが `shot` と同じ 1 本撮りの記録に組む。
//!   Refs ippoan/alc-app#813) のちょうど片方 ([`shot_of`])
//! - `POST /vein/auth-shots/rejudge` `{"since"?}` (開発者だけ) → 保存した撮影を復号して今の計算で判定し直す
//! - `GET /vein/auth-shots?limit=` (開発者だけ) → 新しい順に状態と最新の判定 (撮影は返さない)
//!
//! 撮影は生体データなので、worker が Secrets Store の鍵で暗号化してから DB に書く (DB は暗号文だけを持つ)。
//! 鍵は [`VeinState::auth_shot_key`] で、worker が [`needs_key`] の口のときだけ取る。

use std::collections::{HashMap, HashSet};

use axum::{
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    routing::post,
    Extension, Json, Router,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use alc_core_wasm::api_error::{internal_error, not_found, unprocessable, ApiError};
use alc_core_wasm::TenantId;
use alc_worker_crypto::secret::{decrypt_secret, encrypt_secret};
use vein_match::{load, PLANE_LEN, REC_LEN};
use vein_match_search::{
    chara_verify, rank_top, shot_shifts, template_to_charas, Library, Pass, Rule, TEMPLATE_MAGIC,
};

use crate::generations::serve;
use crate::matcher::MAX_TEMPLATES;
use crate::repo::GenerationRow;
use crate::routes::{bad_request, forbidden, registered_device_id, MAX_MODULE_RECORD_BYTES};
use crate::VeinState;

/// 開発者のログインだけが開く口の印。auth-worker が開発者の Google ログインのときだけ付け直す
/// (端末の鍵の経路は新しいヘッダーを作るので、クライアントが送った同名のヘッダーは届かない)。
const DEVELOPER_HEADER: &str = "x-user-developer";

/// 判定し直しの 1 回の件数の上限。超えたら `more: true` を返し、残りは `next_since` から続ける。
/// 撮影 1 件に self と top10 の 2 回の判定がかかり (利用者 100 人で 1 件 100 ms 前後の見込み)、
/// 1 回の呼び出しの CPU 時間に収めるため小さめにする。
pub const REJUDGE_LIMIT: usize = 100;
const LIST_DEFAULT: i64 = 50;
const LIST_MAX: i64 = 200;
const MAX_FIRMWARE_LEN: usize = 64;
const MAX_THRESHOLDS: usize = 8;

/// 合格の条件。`chara_verify` の下限 (s0, s1, s2 = 55/55/75。vein-match-search が 1:1 の確認に渡すもの) に、
/// [`STRICT_COARSE_MAX`] と [`STRICT_S2_MIN`] を足したもの ([`passes`])。
/// 計算か閾値を直したら [`logic_version`] に出る文字列も変わるよう、1 か所にまとめる
/// (数字は下の 2 つの定数と揃える。`logic_version_names_the_strict_condition` が確かめる)。
const CHARA_VERIFY_THRESHOLDS: &str = "55/55/75 strict coarse<=30 s2>=76";

/// 合格にする粗い比較の点数 (`rank_top` と同じ計算。小さいほど近い) の上限。
/// `chara_verify` の下限だけでは別の人の指もほぼ通る (認証ログの実測) ので、撮影と記録が粗い比較でも近いことを求める。
/// 実測では別の人の最小が 35、本人の中央値が 29。本人を落とす側に倒して 30 にしてある。
pub const STRICT_COARSE_MAX: u32 = 30;

/// 合格にする s2 の下限。`chara_verify` の規則 B / C は s2 が 75 に届かなくても通し、別の人の合格は 75 以下に集まる。
pub const STRICT_S2_MIN: u8 = 76;

/// 合格か。`chara_verify` が通し (規則は問わない)、s2 が [`STRICT_S2_MIN`] 以上で、粗い比較の点数が
/// [`STRICT_COARSE_MAX`] 以下のときだけ。粗い比較の点数が出ない (`None`) ときは落とす。
/// 認証ログの判定 (`self` / `top10`)・1:1 の救済 (`POST /vein/verify-shot`)・登録時の見比べ (`near`)・日報が
/// この 1 つを使う。
fn passes(verified: &Verified, coarse: Option<u32>) -> bool {
    verified.verified
        && verified.scores[2] >= STRICT_S2_MIN
        && coarse.is_some_and(|c| c <= STRICT_COARSE_MAX)
}

/// 判定した計算の版 (vein-match-search の版と閾値)。method = `self` の判定の行に残す。
pub fn logic_version() -> String {
    format!(
        "search-{} chara_verify {CHARA_VERIFY_THRESHOLDS}",
        vein_match_search::VERSION
    )
}

/// 粗い比較で絞る人数 (method = `top10`)。
const TOP_N: usize = 10;

/// 保存した記録が無い古い行を今の記録で判定し直したときに、`logic_version` の後ろに付ける印。
const CURRENT_ENROLL_MARK: &str = " current-enroll";

/// method = `top10` の判定の版 (粗い比較の上位 [`TOP_N`] 人 + `chara_verify`)。
pub fn logic_version_top10() -> String {
    format!(
        "search-{} rank_top{TOP_N} chara_verify {CHARA_VERIFY_THRESHOLDS}",
        vein_match_search::VERSION
    )
}

/// 撮影の暗号化・復号の鍵が要る口か (worker が Secrets Store から鍵を取るかどうかの判定)。
/// 他の口の待ち時間を増やさないよう、撮影を書く・判定し直す口と、登録の報告 (失敗の撮影を暗号化して R2 に置く。
/// [`crate::enroll_trail`]) と、診断の結果 (置くときに暗号化し、読むときに復号する。[`crate::diagnosis_trail`]) と、
/// 診断の撮影で記録の弱い 1 枚を置き換える口 (撮影を復号する。[`crate::record_replace`]) のときだけ取る。
pub fn needs_key(method: &str, path: &str) -> bool {
    (method == "POST"
        && (path.ends_with("/vein/auth-shots")
            || path.ends_with("/vein/auth-shots/rejudge")
            || path.ends_with("/vein/enroll-reports")))
        || (matches!(method, "POST" | "GET") && path.ends_with("/vein/diagnosis-reports"))
        || (method == "POST" && path.ends_with("/vein/diagnosis-reports/replace"))
}

pub fn router() -> Router<VeinState> {
    Router::new()
        .route(
            "/vein/auth-shots",
            post(post_auth_shot).get(list_auth_shots),
        )
        .route("/vein/auth-shots/rejudge", post(rejudge))
        .route("/vein/verify-shot", post(verify_shot))
}

/// 撮影の形。ファームの 1 本撮りの記録 (生のテンプレート) か、0xbdbd の特徴量。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShotKind {
    Record,
    Chara,
}

impl ShotKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Record => "record",
            Self::Chara => "chara",
        }
    }
}

/// 保存する撮影と認証の状態 (`vein_auth_shots` の 1 行)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewAuthShot {
    pub id: Uuid,
    pub employee_id: Uuid,
    pub device_id: String,
    pub firmware: Option<String>,
    pub module_result: String,
    pub module_slot: Option<i32>,
    pub module_hit: String,
    pub module_score: Option<i32>,
    pub module_thresholds: Option<Vec<i32>>,
    /// 照合を通した層 (`FV` 静脈 / `FP` 指紋互換)。古い端末は None
    pub module_via: Option<String>,
    /// 通した規則 (英大文字 1 字)
    pub module_rule: Option<String>,
    /// 静脈の層が当てたモジュールの枠 ID
    pub module_fv_slot: Option<i32>,
    /// 指紋互換の層が当てたモジュールの枠 ID
    pub module_fp_slot: Option<i32>,
    /// FV が返した ID と違うときの、静脈の層の点数
    pub module_fv_score: Option<i32>,
    /// 静脈の層が当てた枠の持ち主 (PC の対応表で引いた乗務員)。古い端末・対応表に無い枠は None
    pub module_fv_employee_id: Option<Uuid>,
    /// 指紋互換の層が当てた枠の持ち主
    pub module_fp_employee_id: Option<Uuid>,
    /// 端末が送ってくる `pick` (古いアプリの名残。配る記録は決まっていて、使わない。列には書き続ける)
    pub pick: Option<String>,
    pub shot_kind: &'static str,
    /// 撮影 (base64) を暗号化したもの
    pub shot_encrypted: String,
    /// 撮影したときに相手にした本人の記録 (base64) を、撮影と同じ鍵で暗号化したもの。
    /// 記録が無かったとき (`no_approved_record`) は `None`。判定し直しはこの記録を相手にする
    pub enroll_encrypted: Option<String>,
    pub captured_at: DateTime<Utc>,
}

/// 試した相手 1 人ぶんの結果 (相手の記録そのものは持たない)。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Candidate {
    pub employee_id: Uuid,
    pub matched: bool,
    /// `chara_verify` の info の s0, s1, s2
    pub scores: [u8; 3],
    /// 粗い比較の点数 (`rank_top`。小さいほど近い)。method = `self` は撮影と本人の記録の 1:1 の値
    /// (古い判定の行には無い)。出せなかったときは無い
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coarse: Option<u32>,
    /// 粗い比較の順位 (1 から)。method = `top10` のときだけ
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rank: Option<u32>,
    /// `chara_verify` が通した規則 (`A` / `B` / `C`。vein-match-search の `Rule`)。通らなければ無い。
    /// A は s0, s1, s2 が全部下限以上、B / C は緩い条件で、`scores` が下限に届かなくても通ることがある。
    /// 規則が在っても `matched` とは限らない (`matched` は足した条件 `passes` も満たしたときだけ)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule: Option<String>,
    /// 照合側と登録側を入れ替えた 2 周目 (CHANGE) で通ったか
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub change: bool,
    /// 撮影と記録の件のうち、いちばん重なった件との位置のずれ (置き方の診断。判定には使わない)。
    /// method = `self` のときだけ
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shift: Option<ShotShift>,
}

/// 撮影を記録の 1 件と上下左右にずらして重ねたとき、いちばん重なったずらし量 (vein-match-search の
/// `shot_shifts`)。撮影が記録より右・下へずれていれば正。重なりは撮影の静脈の画素のうち重なった千分率
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShotShift {
    /// 件の通し番号 (0..6 は学習記録の件、6..12 は記録の件)
    pub entry: u8,
    pub dx: i8,
    pub dy: i8,
    /// ずらしたときの重なり (千分率)
    pub overlap: u16,
    /// ずらさずに重ねたときの重なり (千分率)
    pub overlap0: u16,
}

/// 記録 (base64) の件のうち、撮影といちばん重なる件の位置のずれ。読めなければ `None`。
fn best_shot_shift(record_b64: &str, shot: &(ShotKind, Vec<u8>)) -> Option<ShotShift> {
    let enroll = decode_record(record_b64)?;
    let (chara, _) = shot_plane(shot).ok()?;
    shot_shifts(&enroll, &chara)?
        .into_iter()
        .max_by_key(|x| (x.overlap, std::cmp::Reverse(x.entry)))
        .map(|x| ShotShift {
            entry: x.entry,
            dx: x.dx,
            dy: x.dy,
            overlap: x.overlap,
            overlap0: x.overlap0,
        })
}

/// `chara_verify` の 1 回の結果 (s0, s1, s2・`chara_verify` が通したか・通した規則)。
/// 合格かどうかは、粗い比較の点数と合わせて [`passes`] が決める。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Verified {
    scores: [u8; 3],
    /// `chara_verify` が通したか (これだけでは合格にしない)
    verified: bool,
    pass: Option<Pass>,
}

impl Verified {
    const NONE: Verified = Verified {
        scores: [0; 3],
        verified: false,
        pass: None,
    };

    /// 通した規則の名前 (`A` / `B` / `C`)。通らなければ `None`
    fn rule_name(self) -> Option<&'static str> {
        self.pass.map(|p| match p.rule {
            Rule::A => "A",
            Rule::B => "B",
            Rule::C => "C",
        })
    }

    fn candidate(self, employee_id: Uuid, coarse: Option<u32>, rank: Option<u32>) -> Candidate {
        Candidate {
            employee_id,
            matched: passes(&self, coarse),
            scores: self.scores,
            coarse,
            rank,
            rule: self.rule_name().map(str::to_owned),
            change: self.pass.is_some_and(|p| p.change),
            shift: None,
        }
    }
}

/// 判定 1 回ぶん (`vein_auth_judgments` の 1 行)。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Judgment {
    pub logic_version: String,
    pub method: String,
    /// `match` / `again` / `nomatch` / `error`
    pub result: String,
    pub matched_employee_id: Option<Uuid>,
    pub candidates: Vec<Candidate>,
    pub error: Option<String>,
    pub elapsed_us: Option<i32>,
}

/// 保存した判定 (一覧に載せる最新の 1 件)。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StoredJudgment {
    #[serde(flatten)]
    pub judgment: Judgment,
    pub created_at: DateTime<Utc>,
}

/// `GET /vein/auth-shots` の 1 件 (撮影そのものは持たない)。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AuthShotStatus {
    pub id: Uuid,
    pub employee_id: Uuid,
    /// 認証した乗務員の名前 (`employees` に無ければ None)。社員 ID だけでは読めないので一覧に添える
    pub employee_name: Option<String>,
    pub device_id: String,
    pub firmware: Option<String>,
    pub module_result: String,
    pub module_slot: Option<i32>,
    pub module_hit: String,
    pub module_score: Option<i32>,
    pub module_thresholds: Option<Vec<i32>>,
    /// 照合を通した層 (`FV` 静脈 / `FP` 指紋互換)。古い端末は None
    pub module_via: Option<String>,
    /// 通した規則 (英大文字 1 字)
    pub module_rule: Option<String>,
    /// 静脈の層が当てたモジュールの枠 ID
    pub module_fv_slot: Option<i32>,
    /// 指紋互換の層が当てたモジュールの枠 ID
    pub module_fp_slot: Option<i32>,
    /// FV が返した ID と違うときの、静脈の層の点数
    pub module_fv_score: Option<i32>,
    pub pick: Option<String>,
    pub shot_kind: String,
    pub captured_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    /// 撮影したときの記録を保存してあるか (記録そのものは返さない)
    pub has_enroll_snapshot: bool,
    /// method = `self` の最新の判定 (判定の行が無ければ null)
    pub judgment: Option<StoredJudgment>,
    /// method = `top10` の最新の判定 (無ければ null)
    pub judgment_top10: Option<StoredJudgment>,
}

/// 判定し直しの対象 (暗号化されたままの撮影)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredShot {
    pub id: Uuid,
    pub employee_id: Uuid,
    pub device_id: String,
    pub shot_encrypted: String,
    /// 撮影したときの本人の記録 (暗号化されたまま。古い行は `None`)
    pub enroll_encrypted: Option<String>,
    /// 保存時の `pick` (使わない。古いアプリの名残)
    pub pick: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Deserialize)]
struct ModuleBody {
    result: String,
    slot: Option<i32>,
    hit: String,
    score: Option<i32>,
    thresholds: Option<Vec<i32>>,
    #[serde(default)]
    via: Option<String>,
    #[serde(default)]
    rule: Option<String>,
    #[serde(default)]
    fv_slot: Option<i32>,
    #[serde(default)]
    fp_slot: Option<i32>,
    #[serde(default)]
    fv_score: Option<i32>,
    #[serde(default)]
    fv_employee_id: Option<Uuid>,
    #[serde(default)]
    fp_employee_id: Option<Uuid>,
}

#[derive(Deserialize)]
struct ShotBody {
    employee_id: Uuid,
    /// base64。ファームの 1 本撮りの記録 (生のテンプレート) か 0xbdbd の特徴量。
    /// `study_record` + `study_index` とちょうど片方 ([`shot_of`])
    #[serde(default)]
    shot: Option<String>,
    /// 照合の後に覚えごと読んだ覚え込みの記録 (`VEIN SYNC READ <id> STUDY`、base64)。`study_index` と組で送る
    #[serde(default)]
    study_record: Option<String>,
    /// 素の `VEIN IDENTIFY` が照合の撮影を書いた覚えの位置 (0 始まり。Refs ippoan/alc-app#813)
    #[serde(default)]
    study_index: Option<usize>,
    module: ModuleBody,
    firmware: Option<String>,
    captured_at: DateTime<Utc>,
    /// 端末が送ってくる `pick` (使わない。古いアプリの名残。列には書き続ける)
    pick: Option<String>,
}

#[derive(Deserialize)]
struct VerifyShotBody {
    employee_id: Uuid,
    /// 認証ログと同じ base64 の 1 本撮りの記録 (生のテンプレート) か 0xbdbd の特徴量
    shot: String,
    /// 詳しい結果 (`entries` / `top10` / `logic_version`) も返すか (端末の「指静脈の診断」の画面。
    /// Refs ippoan/alc-app-s3#390)。省略は false で、そのときの応答は今までと同じ
    #[serde(default)]
    detail: bool,
}

#[derive(Deserialize)]
struct RejudgeBody {
    since: Option<DateTime<Utc>>,
}

#[derive(Deserialize)]
struct ListQuery {
    limit: Option<i64>,
}

/// 開発者のログインだけを通す。無ければ 403 `developer_only`。
pub(crate) fn require_developer(headers: &HeaderMap) -> Result<(), ApiError> {
    if headers.get(DEVELOPER_HEADER).is_some_and(|v| v == "1") {
        Ok(())
    } else {
        Err(forbidden("developer_only", "開発者だけが使えます"))
    }
}

/// 撮影の base64 を読み、形を決める。生のテンプレートの先頭 (`de ed de ed`) なら `Record`、`bd bd` なら `Chara`。
/// 読めない・大きすぎる・どちらでもないなら `None`。
pub(crate) fn classify_shot(b64: &str) -> Option<(ShotKind, Vec<u8>)> {
    let bytes = STANDARD
        .decode(b64)
        .ok()
        .filter(|b| b.len() <= MAX_MODULE_RECORD_BYTES)?;
    if bytes.starts_with(&TEMPLATE_MAGIC.to_le_bytes()) {
        Some((ShotKind::Record, bytes))
    } else if bytes.starts_with(&[0xbd, 0xbd]) {
        Some((ShotKind::Chara, bytes))
    } else {
        None
    }
}

/// 認証ログの撮影 (base64)。`shot` か、覚え込みの記録の件 (`study_record` + `study_index`。
/// [`crate::refine::study_shot`] で `shot` と同じ 1 本撮りの記録に組む) のちょうど片方。両方・どちらも無い・
/// `study_*` の片方だけは 400 `shot_or_study_required`。覚え込みの記録が読めなければ 400 `invalid_study_record`、
/// 件が無ければ 400 `study_index_out_of_range`。
fn shot_of(
    shot: Option<String>,
    study_record: Option<String>,
    study_index: Option<usize>,
) -> Result<String, ApiError> {
    match (shot, study_record, study_index) {
        (Some(shot), None, None) => Ok(shot),
        (None, Some(study), Some(index)) => crate::refine::study_shot(&study, index)
            .map_err(|reason| bad_request(reason, "study_record の study_index の件を組めません")),
        _ => Err(bad_request(
            "shot_or_study_required",
            "shot か、study_record と study_index の組の、ちょうど片方を送ってください",
        )),
    }
}

/// モジュールの状態の検査。`CHECK` の値以外は 422 `invalid_module`。
fn validate_module(m: &ModuleBody, firmware: Option<&str>) -> Result<(), ApiError> {
    let ok = matches!(m.result.as_str(), "IDENTIFIED" | "NOMATCH")
        && matches!(m.hit.as_str(), "self" | "other" | "none")
        && m.thresholds.as_ref().map_or(0, Vec::len) <= MAX_THRESHOLDS
        && firmware.map_or(0, str::len) <= MAX_FIRMWARE_LEN;
    if ok {
        Ok(())
    } else {
        Err(unprocessable(
            "invalid_module",
            "module の result / hit / thresholds か firmware が正しくありません",
        ))
    }
}

/// `chara_verify` で 1:1 に確かめる。返すのは (s0, s1, s2・`chara_verify` が通したか・通した規則) と、
/// 撮影と記録の粗い比較の点数。読めなければ理由。
/// `chara_verify` は不一致でも読み込みの失敗でも info が全 0 で返るので、先に自分で読めることを確かめて
/// 区別する (記録は取り込める生のテンプレート、撮影は読み込める特徴量)。
fn verify(
    record_b64: &str,
    shot: &(ShotKind, Vec<u8>),
) -> Result<(Verified, Option<u32>), &'static str> {
    let enroll = decode_record(record_b64).ok_or("unreadable_record")?;
    let (chara, plane) = shot_plane(shot)?;
    Ok((verify_chara(&enroll, &chara)?, coarse_of(&enroll, &plane)))
}

/// 取り込める記録 `enroll` と撮影の平面の、粗い比較の点数 (1:1)。`rank_top` の点数は利用者ごとに独立
/// (その人の件だけで決まる) なので、[`judge_top10`] が全員の中で出す値と同じになる。
/// 使える窓が無い撮影・足切りで全部落ちた記録は `None`。
fn coarse_of(enroll: &[u8], plane: &[u8; PLANE_LEN]) -> Option<u32> {
    let mut lib = Library::new(2)?;
    lib.import_temp(1, enroll);
    rank_top(&lib, plane, 1).first().map(|&(_, coarse)| coarse)
}

/// 記録 (base64) を取り込める生のテンプレートにする。取り込めなければ `None`。
fn decode_record(record_b64: &str) -> Option<Vec<u8>> {
    let enroll = STANDARD
        .decode(record_b64)
        .ok()
        .filter(|e| e.starts_with(&TEMPLATE_MAGIC.to_le_bytes()))?;
    let mut lib = Library::new(2)?;
    (lib.import_temp(1, &enroll) == 0).then_some(enroll)
}

/// 撮影から照合に使う特徴量 (0x448 バイト) と、その平面を取り出す。読めなければ `unreadable_shot`。
fn shot_plane(shot: &(ShotKind, Vec<u8>)) -> Result<(Vec<u8>, [u8; PLANE_LEN]), &'static str> {
    let chara = match shot.0 {
        ShotKind::Chara => shot.1.clone(),
        ShotKind::Record => template_to_charas(&shot.1)
            .ok()
            .and_then(|c| c.into_iter().next())
            .ok_or("unreadable_shot")?
            .to_vec(),
    };
    let mut plane = [0u8; PLANE_LEN];
    load(&chara, chara.len() as u32, &mut plane).map_err(|_| "unreadable_shot")?;
    Ok((chara, plane))
}

/// 取り込める記録 `enroll` と特徴量 `chara` を `chara_verify` で 1:1 に確かめる (毎回 `Library::new(2)`)。
fn verify_chara(enroll: &[u8], chara: &[u8]) -> Result<Verified, &'static str> {
    let mut lib = Library::new(2).ok_or("library_unavailable")?;
    let r = chara_verify(&mut lib, enroll, chara, 0);
    let info = r.info.pack();
    Ok(Verified {
        scores: [info[6], info[7], info[8]],
        verified: r.output.is_some(),
        pass: r.pass,
    })
}

/// 登録した記録 `new_b64` の件 (撮った 1 枚ずつ) のうち、承認済みの記録 `approved_b64` と `chara_verify` で合う件の数と、
/// 件の総数 (Refs ippoan/alc-app-s3#352、端末ごとの承認の自動承認)。どちらかが読めなければ `None`。
/// ここは `chara_verify` が通したかだけを数える ([`passes`] の足した条件は使っていない)
pub fn count_matching_entries(new_b64: &str, approved_b64: &str) -> Option<(usize, usize)> {
    let enroll = decode_record(approved_b64)?;
    let new = STANDARD.decode(new_b64).ok()?;
    let charas = template_to_charas(&new).ok()?;
    let matched = charas
        .iter()
        .filter(|c| verify_chara(&enroll, &c[..]).is_ok_and(|v| v.verified))
        .count();
    Some((matched, charas.len()))
}

/// [`count_matching_entries`] と同じ数え方を、合格の条件 [`passes`] (粗い比較の上限と s2 の下限を足したもの) で数える。
/// 自動承認の「本人に合うか」には使っていない (本人の正しい登録も落ちるため。他の人の側は [`passing_others`]):
/// 端末ごとの記録を点検する口 (`GET /vein/devices/approval-check`) が、前の線 ([`count_matching_entries`]) と並べて出す。
pub fn count_passing_entries(new_b64: &str, approved_b64: &str) -> Option<(usize, usize)> {
    decode_record(approved_b64)?;
    let new = STANDARD.decode(new_b64).ok()?;
    let charas = template_to_charas(&new).ok()?;
    let passed = charas
        .iter()
        .filter(|c| {
            verify(approved_b64, &(ShotKind::Chara, c.to_vec()))
                .is_ok_and(|(v, coarse)| passes(&v, coarse))
        })
        .count();
    Some((passed, charas.len()))
}

/// 1 本ごとの点数のうち、相手 1 つとの点数 (`chara_verify` の s0, s1, s2 と、合格 [`passes`] か)。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct EntryScore {
    pub scores: [u8; 3],
    pub pass: bool,
    /// 粗い比較の点数 (`verify` が返す値そのまま。出ないときは `None`)。`pass` が落ちた理由を数える材料
    pub coarse: Option<u32>,
    /// `chara_verify` が通したか (規則は問わない。これだけでは `pass` にならない)
    pub verified: bool,
    /// `chara_verify` が通した規則 (`A` / `B` / `C`)。通らなければ `None`
    pub rule: Option<&'static str>,
}

/// 記録の 1 本 (`GET /vein/record-trims/candidates` の 1 件。Refs ippoan/alc-app#745)。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EntryScores {
    /// 記録の中での位置 (0 始まり)
    pub index: usize,
    /// 同じ記録の他の本 (それぞれ 1 本だけの記録にしたもの) との点数のうち、いちばん良いもの (合格を先に、次に点数の和)。
    /// 他の本が無い・どれとも比べられないときは `None`
    #[serde(rename = "self")]
    pub self_best: Option<EntryScore>,
    /// `self_best` の相手の本 (単独の記録にしたもの) に対する、この本の位置のずれ (置き方の診断。判定には使わない)。
    /// `entry` は相手の単独の記録の中の件の通し番号。`self_best` が無い・ずれを出せないときは `None`
    pub self_shift: Option<ShotShift>,
    /// 相手 (重複した登録しようとした人) の材料との点数。材料が無い・比べられないときは `None`
    pub partner: Option<EntryScore>,
    /// 抜く候補: 相手に合格し、同じ記録の他の本のどれにも合格しない (閾値は [`passes`] のまま。新しい線は作らない)
    pub suggested: bool,
}

/// 記録 `record_b64` を 1 本ずつに分け、本ごとに「同じ記録の他の本との点数」と「相手の材料 `partner_b64` との点数」を出す
/// (他の人の本が紛れた記録から、紛れた本を管理者が選ぶ材料。Refs ippoan/alc-app#745)。記録が読めなければ `None`。
/// `chara_verify` は記録の全体に対する点数なので、他の本は 1 本ずつ単独の記録 ([`crate::matcher::enroll_template`]) にしてから比べる。
/// 相手の材料は記録の全体 (承認済みの記録か、重複の直後に撮った 1 本入りの記録) と比べる。
pub fn entry_scores(record_b64: &str, partner_b64: Option<&str>) -> Option<Vec<EntryScores>> {
    let charas = STANDARD
        .decode(record_b64)
        .ok()
        .and_then(|t| template_to_charas(&t).ok())?;
    let singles = singles_of(&charas);
    let out = charas
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let shot = (ShotKind::Chara, c.to_vec());
            let best = singles
                .iter()
                .enumerate()
                .filter(|(j, _)| *j != i)
                .filter_map(|(_, single)| {
                    let single = single.as_deref()?;
                    score_of(single, &shot).map(|e| (e, single))
                })
                .max_by_key(|(e, _)| (e.pass, e.scores.iter().map(|&x| u32::from(x)).sum::<u32>()));
            let self_best = best.map(|(e, _)| e);
            let self_shift = best.and_then(|(_, single)| best_shot_shift(single, &shot));
            let partner = partner_b64.and_then(|p| score_of(p, &shot));
            let suggested = partner.is_some_and(|p| p.pass) && !self_best.is_some_and(|e| e.pass);
            EntryScores {
                index: i,
                self_best,
                self_shift,
                partner,
                suggested,
            }
        })
        .collect();
    Some(out)
}

/// 記録の件 `charas` を 1 本ずつ単独の記録 ([`crate::matcher::enroll_template`]) にしたもの (組めない本は `None`)。
/// 本どうし・撮影と本の 1:1 の比べ ([`entry_scores`]・[`shot_entries`]・[`crate::record_replace`]) が同じ組み方を使う
pub(crate) fn singles_of<C: AsRef<[u8]>>(charas: &[C]) -> Vec<Option<String>> {
    charas
        .iter()
        .map(|c| crate::matcher::enroll_template(&[c.as_ref().to_vec()]).ok())
        .collect()
}

/// 記録 `record_b64` と撮影の 1:1 の点数 (`chara_verify` と粗い比較、合格 [`passes`] か)。比べられなければ `None`。
/// 記録の全体との比べ (`POST /vein/verify-shot` の判定) にも、単独の記録にした 1 本との比べにも使う
pub(crate) fn score_of(record_b64: &str, shot: &(ShotKind, Vec<u8>)) -> Option<EntryScore> {
    verify(record_b64, shot).ok().map(|(v, coarse)| EntryScore {
        scores: v.scores,
        pass: passes(&v, coarse),
        coarse,
        verified: v.verified,
        rule: v.rule_name(),
    })
}

/// 撮影の特徴量 (記録に組める 1 本)。1 本撮りの記録ならその件、0xbdbd ならそのまま。読めなければ `None`
pub(crate) fn shot_chara(shot: &(ShotKind, Vec<u8>)) -> Option<Vec<u8>> {
    shot_plane(shot).ok().map(|(chara, _)| chara)
}

/// 記録 `new_b64` の件のうち、他の人の承認済みの記録 `others` と合格 ([`passes`]) で合った件の数を、人ごとに返す
/// (多い順)。端末ごとの記録の自動承認が「他の人に 1 件でも合えば止める」に使い、点検の口
/// (`GET /vein/devices/approval-check`) も同じ関数で数える。方法は [`near_others`] と同じ (件ごとに [`judge_top10`] =
/// 粗い比較の上位 + `chara_verify`)。`others` に同じ人の記録が複数在っても、1 件は 1 回だけ数える。
///
/// 他の人が居ない・誰も合わないときは `Ok` の空。確かめられなかったとき (記録が読めない・相手を組めない・件を
/// 判定できない) は `Err` に理由を返す: 呼び手が「合う人は居ない」と取り違えないようにする。
pub fn passing_others(
    new_b64: &str,
    others: &[(Uuid, String)],
) -> Result<Vec<(Uuid, usize)>, &'static str> {
    if others.is_empty() {
        return Ok(vec![]);
    }
    let gallery = build_gallery(others);
    if let Err(reason) = &gallery {
        return Err(reason);
    }
    let charas = STANDARD
        .decode(new_b64)
        .ok()
        .and_then(|b| template_to_charas(&b).ok())
        .ok_or("unreadable_record")?;
    let mut counts: HashMap<Uuid, usize> = HashMap::new();
    for hits in others_hits(&gallery, &charas)? {
        for id in hits {
            *counts.entry(id).or_default() += 1;
        }
    }
    let mut out: Vec<(Uuid, usize)> = counts.into_iter().collect();
    out.sort_by_key(|&(id, n)| (std::cmp::Reverse(n), id));
    Ok(out)
}

/// 特徴量 `charas` の 1 つずつが、`gallery` の人のうち合格 ([`passes`]) で合った人 ([`passing_others`] と同じ方法。
/// 1 つでも判定できなければ `Err`)。
fn others_hits(
    gallery: &Result<Gallery, &'static str>,
    charas: &[[u8; REC_LEN]],
) -> Result<Vec<HashSet<Uuid>>, &'static str> {
    let mut out = Vec::with_capacity(charas.len());
    for chara in charas {
        let shot = (ShotKind::Chara, chara.to_vec());
        let judgment = judge_top10(gallery, Some(&shot), false);
        if judgment.error.is_some() {
            return Err("unreadable_entry");
        }
        out.push(
            judgment
                .candidates
                .into_iter()
                .filter(|c| c.matched)
                .map(|c| c.employee_id)
                .collect(),
        );
    }
    Ok(out)
}

/// 特徴量 `charas` の 1 つずつが、他の人の承認済みの記録 `others` のうち合格 ([`passes`]) で合った人 (id の昇順)
/// ([`passing_others`] と同じ方法で、相手の組み立ては 1 回だけ)。他の人が居なければ全部空。
/// 確かめられなければ `Err` (呼び手が「合う人は居ない」と取り違えないように)。
pub(crate) fn others_matching(
    charas: &[[u8; REC_LEN]],
    others: &[(Uuid, String)],
) -> Result<Vec<Vec<Uuid>>, &'static str> {
    if others.is_empty() {
        return Ok(vec![vec![]; charas.len()]);
    }
    let gallery = build_gallery(others);
    if let Err(reason) = &gallery {
        return Err(reason);
    }
    Ok(others_hits(&gallery, charas)?
        .into_iter()
        .map(|hits| {
            let mut ids: Vec<Uuid> = hits.into_iter().collect();
            ids.sort();
            ids
        })
        .collect())
}

/// 記録 `record_b64` と特徴量 `chara` の 1:1: (合格 ([`passes`]) か, 粗い比較の点数, `chara_verify` の s2)。比べられなければ `None`。
pub(crate) fn strict_check_scored(
    record_b64: &str,
    chara: &[u8],
) -> Option<(bool, Option<u32>, u32)> {
    verify(record_b64, &(ShotKind::Chara, chara.to_vec()))
        .ok()
        .map(|(v, coarse)| (passes(&v, coarse), coarse, u32::from(v.scores[2])))
}

/// 本人の記録 (その端末へ配る 1 件) との 1:1 の判定 (method = `self`)。記録が無い・読めない場合は `error`
/// (`record_b64` が `Err` なら、その理由をそのまま error に残す)。
pub fn judge_self(
    employee_id: Uuid,
    record_b64: Result<&str, &'static str>,
    shot: Option<&(ShotKind, Vec<u8>)>,
) -> Judgment {
    let started = Utc::now();
    let verified = match (record_b64, shot) {
        (Ok(record), Some(shot)) => verify(record, shot),
        (Err(reason), _) => Err(reason),
        (_, None) => Err("unreadable_shot"),
    };
    let elapsed_us = elapsed_us(started, 0);
    let (result, matched_employee_id, candidates, error) = match verified {
        Ok((v, coarse)) => {
            let candidate = Candidate {
                shift: record_b64
                    .ok()
                    .zip(shot)
                    .and_then(|(r, s)| best_shot_shift(r, s)),
                ..v.candidate(employee_id, coarse, None)
            };
            (
                if candidate.matched {
                    "match"
                } else {
                    "nomatch"
                },
                candidate.matched.then_some(employee_id),
                vec![candidate],
                None,
            )
        }
        Err(reason) => ("error", None, vec![], Some(reason.to_owned())),
    };
    Judgment {
        logic_version: logic_version(),
        method: "self".to_owned(),
        result: result.to_owned(),
        matched_employee_id,
        candidates,
        error,
        elapsed_us,
    }
}

/// 登録した記録 `new_b64` に近い、同じテナントの他の人 (登録時の警告用。判定・承認・保存には使わない)。
/// `others` は他の人の承認済みの記録。新しい記録の件 1 つずつを [`judge_top10`] と同じ方法 (粗い比較の上位 + `chara_verify`)
/// にかけ、通った人を粗い比較の小さい順に最大 [`NEAR_MAX`] 人返す。比べられない・誰も通らないときは空。
/// 人ごとに `hits` (新しい記録の件のうち、その人に通った件の数) と `total` (新しい記録の件の総数) も載せる。
pub fn near_others(new_b64: &str, others: &[(Uuid, String)]) -> Vec<Value> {
    let gallery = build_gallery(others);
    if gallery.is_err() {
        return vec![];
    }
    let Some(charas) = STANDARD
        .decode(new_b64)
        .ok()
        .and_then(|b| template_to_charas(&b).ok())
    else {
        return vec![];
    };
    // 人ごとに、通った件のうち粗い比較がいちばん近いものと、通った件の数 (数え方は [`passing_others`] と同じ:
    // `others` に同じ人の記録が複数在っても、1 件は 1 回だけ数える)
    let mut best: HashMap<Uuid, Candidate> = HashMap::new();
    let mut hits: HashMap<Uuid, usize> = HashMap::new();
    for chara in &charas {
        let shot = (ShotKind::Chara, chara.to_vec());
        let mut matched: HashSet<Uuid> = HashSet::new();
        for c in judge_top10(&gallery, Some(&shot), false)
            .candidates
            .into_iter()
            .filter(|c| c.matched)
        {
            matched.insert(c.employee_id);
            let closer = best.get(&c.employee_id).is_none_or(|b| c.coarse < b.coarse);
            if closer {
                best.insert(c.employee_id, c);
            }
        }
        for id in matched {
            *hits.entry(id).or_default() += 1;
        }
    }
    let total = charas.len();
    let mut near: Vec<Candidate> = best.into_values().collect();
    near.sort_by_key(|c| (c.coarse, c.employee_id));
    near.truncate(NEAR_MAX);
    near.into_iter()
        .map(|c| {
            json!({
                "employee_id": c.employee_id,
                "rule": c.rule,
                "scores": c.scores,
                "coarse": c.coarse,
                "hits": hits.get(&c.employee_id).copied().unwrap_or(0),
                "total": total,
            })
        })
        .collect()
}

/// 登録時の見比べで返す人数の上限
const NEAR_MAX: usize = 3;

/// 微秒で測った経過 (Workers の時計は CPU の間は進まないので、0 は「測れなかった」として残さない)
fn elapsed_us(started: DateTime<Utc>, extra_us: i64) -> Option<i32> {
    (Utc::now() - started)
        .num_microseconds()
        .and_then(|us| i32::try_from(us.saturating_add(extra_us)).ok())
        .filter(|&us| us > 0)
}

/// method = `top10` の相手: その端末へ配る記録 (承認済み・取り込めるもの) を `import_temp` で入れた `Library`。
/// 粗い比較 (`rank_top`) は `Library` を変えないので、同じ端末の撮影のあいだ使い回せる。
pub struct Gallery {
    lib: Library,
    /// 利用者 (1 始まりで `import_temp` した順) の乗務員と、取り込んだ生のテンプレート
    people: Vec<(Uuid, Vec<u8>)>,
    /// 取り込みに使った時間 (マイクロ秒。POST の判定の時間に足す)
    build_us: i64,
}

/// 相手の記録から [`Gallery`] を組む。読めない記録は外して警告を出す。件数が [`MAX_TEMPLATES`] を超えたら
/// `too_many_templates`、読める記録が 1 つも無ければ `no_approved_record`。
pub fn build_gallery(records: &[(Uuid, String)]) -> Result<Gallery, &'static str> {
    let started = Utc::now();
    if records.len() > MAX_TEMPLATES {
        return Err("too_many_templates");
    }
    let people: Vec<(Uuid, Vec<u8>)> = records
        .iter()
        .filter_map(|(id, b64)| decode_record(b64).map(|enroll| (*id, enroll)))
        .collect();
    let dropped = records.len() - people.len();
    if dropped > 0 {
        tracing::warn!("vein auth_shot top10: 読めない記録 {dropped} 件を外した");
    }
    if people.is_empty() {
        return Err("no_approved_record");
    }
    let mut lib = Library::new(people.len().max(2)).ok_or("library_unavailable")?;
    // 読めると確かめた記録だけなので、取り込みは通る
    for (i, (_, enroll)) in people.iter().enumerate() {
        lib.import_temp(i as u32 + 1, enroll);
    }
    let build_us = (Utc::now() - started).num_microseconds().unwrap_or(0);
    Ok(Gallery {
        lib,
        people,
        build_us,
    })
}

/// 粗い比較で上位 [`TOP_N`] 人に絞り、その全員を `chara_verify` にかける (method = `top10`)。
/// 1 人だけ通れば `match`、2 人以上通れば `again` (点数で選ばない)、0 人なら `nomatch`。
/// `include_build` なら [`Gallery`] を組んだ時間も判定の時間に足す。
pub fn judge_top10(
    gallery: &Result<Gallery, &'static str>,
    shot: Option<&(ShotKind, Vec<u8>)>,
    include_build: bool,
) -> Judgment {
    let started = Utc::now();
    let ranked = match (gallery, shot) {
        (Err(reason), _) => Err(*reason),
        (_, None) => Err("unreadable_shot"),
        (Ok(g), Some(shot)) => shot_plane(shot).map(|(chara, plane)| {
            let rows = rank_top(&g.lib, &plane, TOP_N);
            (g, chara, rows)
        }),
    };
    let build_us = match gallery {
        Ok(g) if include_build => g.build_us,
        _ => 0,
    };
    let (result, matched_employee_id, candidates, error) = match ranked {
        Err(reason) => ("error", None, vec![], Some(reason.to_owned())),
        Ok((g, chara, rows)) => {
            let candidates: Vec<Candidate> = rows
                .iter()
                .enumerate()
                .map(|(i, &(user, coarse))| {
                    let (employee_id, enroll) = &g.people[user as usize - 1];
                    // 取り込めると確かめた記録なので、読めない場合は起きない
                    verify_chara(enroll, &chara)
                        .unwrap_or(Verified::NONE)
                        .candidate(*employee_id, Some(coarse), Some(i as u32 + 1))
                })
                .collect();
            let hits: Vec<Uuid> = candidates
                .iter()
                .filter(|c| c.matched)
                .map(|c| c.employee_id)
                .collect();
            let (result, who) = match hits.as_slice() {
                [] => ("nomatch", None),
                [one] => ("match", Some(*one)),
                _ => ("again", None),
            };
            (result, who, candidates, None)
        }
    };
    Judgment {
        logic_version: logic_version_top10(),
        method: "top10".to_owned(),
        result: result.to_owned(),
        matched_employee_id,
        candidates,
        error,
        elapsed_us: elapsed_us(started, build_us),
    }
}

/// `records` のうち乗務員 `employee_id` の記録を `own` に差し替える (居なければ足す)。
/// 照合が通ると端末は撮影を本人の記録に入れるので、判定し直しは本人の記録だけを撮影したときのものにする。
fn replace_own(records: &mut Vec<(Uuid, String)>, employee_id: Uuid, own: String) {
    match records.iter_mut().find(|(id, _)| *id == employee_id) {
        Some(slot) => slot.1 = own,
        None => records.push((employee_id, own)),
    }
}

/// 端末 `device_id` へ配る、全員ぶんの記録 (承認済みの世代がある乗務員。`gens` = 配る世代、乗務員の順)。
/// 世代の印が効いていれば抜いた後の記録 (端末が持っているのはそれ。Refs ippoan/alc-app#745)。`ignore_trim` なら元の記録。
/// 端末が分からない (`None` = ブラウザ) ときは全体の承認済みの最新 ([`serve`] の規則)。
pub(crate) fn served_records(
    gens: &[GenerationRow],
    device_id: Option<&str>,
    ignore_trim: bool,
) -> Vec<(Uuid, String)> {
    let mut out: Vec<(Uuid, String)> = Vec::new();
    let mut start = 0;
    while start < gens.len() {
        let id = gens[start].employee_id;
        let end = gens[start..]
            .iter()
            .position(|g| g.employee_id != id)
            .map_or(gens.len(), |n| start + n);
        let mine: Vec<&GenerationRow> = gens[start..end].iter().collect();
        if let Some(served) = serve(&mine, device_id, true) {
            let g = served.generation;
            let record = if ignore_trim {
                &g.record
            } else {
                g.served_record()
            };
            out.push((id, record.to_owned()));
        }
        start = end;
    }
    out
}

/// 乗務員 `employee_id` の、端末 `device_id` へ配る記録 (base64)。配る世代が無ければ `None`。
fn served_record(
    gens: &[GenerationRow],
    employee_id: Uuid,
    device_id: &str,
    ignore_trim: bool,
) -> Option<String> {
    served_records(gens, Some(device_id), ignore_trim)
        .into_iter()
        .find(|(id, _)| *id == employee_id)
        .map(|(_, r)| r)
}

/// 鍵が取れていない (worker が Secrets Store から取れなかった)。保存も判定し直しもしない。
fn key_missing() -> ApiError {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "error": "encryption_key_missing" })),
    )
}

async fn post_auth_shot(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    headers: HeaderMap,
    Json(body): Json<ShotBody>,
) -> Result<Json<Value>, ApiError> {
    let Some(device_id) = registered_device_id(&headers)? else {
        return Err(unprocessable(
            "device_id_required",
            "X-Device-Id (端末の token) が要ります",
        ));
    };
    validate_module(&body.module, body.firmware.as_deref())?;
    let shot_b64 = shot_of(body.shot, body.study_record, body.study_index)?;
    let shot = classify_shot(&shot_b64).ok_or_else(|| {
        unprocessable(
            "invalid_shot",
            "shot は base64 の生のテンプレートか 0xbdbd の特徴量で送ってください",
        )
    })?;
    let key = state.auth_shot_key.as_deref().ok_or_else(key_missing)?;
    // 端末が持っているのは、配っている世代 (印が効いていれば抜いた後の記録。Refs ippoan/alc-app#745)
    let gens = state
        .templates
        .servable_generations(tenant_id, None, Some(&device_id))
        .await
        .map_err(|e| internal_error("vein auth_shot servable_generations", e))?;
    let served = served_record(&gens, body.employee_id, &device_id, false);
    let judgment = judge_self(
        body.employee_id,
        served.as_deref().ok_or("no_approved_record"),
        Some(&shot),
    );
    let gallery = build_gallery(&served_records(&gens, Some(&device_id), false));
    let judgment_top10 = judge_top10(&gallery, Some(&shot), true);
    let record = NewAuthShot {
        id: Uuid::new_v4(),
        employee_id: body.employee_id,
        device_id,
        pick: body.pick,
        firmware: body.firmware,
        module_result: body.module.result,
        module_slot: body.module.slot,
        module_hit: body.module.hit,
        module_score: body.module.score,
        module_thresholds: body.module.thresholds,
        module_via: body.module.via,
        module_rule: body.module.rule,
        module_fv_slot: body.module.fv_slot,
        module_fp_slot: body.module.fp_slot,
        module_fv_score: body.module.fv_score,
        module_fv_employee_id: body.module.fv_employee_id,
        module_fp_employee_id: body.module.fp_employee_id,
        shot_kind: shot.0.as_str(),
        shot_encrypted: encrypt_secret(&shot_b64, key)
            .map_err(|e| internal_error("vein auth_shot encrypt", e))?,
        enroll_encrypted: served
            .as_deref()
            .map(|r| encrypt_secret(r, key))
            .transpose()
            .map_err(|e| internal_error("vein auth_shot encrypt enroll", e))?,
        captured_at: body.captured_at,
    };
    let saved = state
        .templates
        .insert_auth_shot(
            tenant_id,
            &record,
            &[judgment.clone(), judgment_top10.clone()],
        )
        .await
        .map_err(|e| internal_error("vein insert_auth_shot", e))?;
    if !saved {
        return Err(not_found("employee_not_found"));
    }
    if record.module_result == "NOMATCH" {
        crate::mismatch_alert::notify(
            &state,
            crate::mismatch_alert::Source::AuthShots,
            tenant_id,
            &record.device_id,
            record.captured_at,
        )
        .await;
    }
    Ok(Json(json!({
        "id": record.id,
        "judgment": judgment,
        "judgment_top10": judgment_top10,
    })))
}

/// 本人が分かっている 1:1 の照合 (保存しない)。その人の承認済みの記録 (乗務員の記録と、承認済みの端末ごとの記録) と
/// [`judge_self`] と同じ方法で比べ、どれか 1 つでも合格 ([`passes`]) なら `matched`。記録が無い・読めないときは `matched: false`。
/// モジュールが誰にも当てなかった撮影を本人として通す救済に使われるので、迷ったら落とす。
/// 認証ログの許可テナントには縛らない (auth-worker が決める口の範囲だけ)。
///
/// `detail: true` なら、上に加えて照合が外れる理由を 1 回ごとに見る材料を返す (Refs ippoan/alc-app-s3#390。保存しない):
/// - `entries`: 本人の配る記録 (端末 `X-Device-Id` へ配る世代。端末が無ければ全体の最新。認証ログと同じ) を 1 枚ずつ
///   単独の記録にし、撮影と比べた結果 ([`shot_entries`])
/// - `top10`: 認証ログの method = `top10` と同じ判定 (相手は配っている全員の記録。[`top10_detail`])
/// - `logic_version`: 認証ログの判定と同じ版
///
/// 氏名・撮影・記録・特徴量は返さない。
async fn verify_shot(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    headers: HeaderMap,
    Json(body): Json<VerifyShotBody>,
) -> Result<Json<Value>, ApiError> {
    let shot = classify_shot(&body.shot).ok_or_else(|| {
        unprocessable(
            "invalid_shot",
            "shot は base64 の生のテンプレートか 0xbdbd の特徴量で送ってください",
        )
    })?;
    // 本人の承認済みの世代の記録 (どれでも。取り消した世代は含めない)
    let approved = state
        .templates
        .approved_generations(tenant_id)
        .await
        .map_err(|e| internal_error("vein verify_shot approved_generations", e))?;
    let records: Vec<&str> = approved
        .iter()
        .filter(|g| g.employee_id == body.employee_id)
        .map(GenerationRow::served_record)
        .collect();
    let best = records
        .iter()
        .filter_map(|r| verify(r, &shot).ok())
        .map(|(v, coarse)| v.candidate(body.employee_id, coarse, None))
        .max_by_key(|c| {
            (
                c.matched,
                c.scores.iter().map(|&s| u32::from(s)).sum::<u32>(),
            )
        });
    let mut out = match best {
        Some(c) => json!({
            "matched": c.matched,
            "rule": c.rule,
            "scores": c.scores.map(i32::from),
            "coarse": c.coarse,
        }),
        None => json!({ "matched": false, "rule": null, "scores": null, "coarse": null }),
    };
    if !body.detail {
        return Ok(Json(out));
    }
    // 認証ログ (`post_auth_shot`) と同じ材料: その端末へ配っている全員の記録 (読むだけ。書かない)
    let device_id = registered_device_id(&headers)?;
    let gens = state
        .templates
        .servable_generations(tenant_id, None, device_id.as_deref())
        .await
        .map_err(|e| internal_error("vein verify_shot servable_generations", e))?;
    let records = served_records(&gens, device_id.as_deref(), false);
    let own = records
        .iter()
        .find(|(id, _)| *id == body.employee_id)
        .map(|(_, r)| r.as_str());
    out["entries"] = json!(shot_entries(own, &shot));
    out["top10"] = top10_detail(&build_gallery(&records), &shot, body.employee_id);
    out["logic_version"] = json!(logic_version());
    Ok(Json(out))
}

/// 記録 `record_b64` を 1 枚ずつ単独の記録 ([`crate::matcher::enroll_template`]。[`entry_scores`] と同じ組み方) にし、
/// 撮影と 1:1 に比べた結果 (`POST /vein/verify-shot` の `detail`)。記録が無い・読めなければ空。
/// 比べられない枚 (撮影が読めない等) は `scores` などが null。`shift` はその枚との位置のずれ ([`best_shot_shift`])。
fn shot_entries(record_b64: Option<&str>, shot: &(ShotKind, Vec<u8>)) -> Vec<Value> {
    let charas = record_b64
        .and_then(|r| STANDARD.decode(r).ok())
        .and_then(|t| template_to_charas(&t).ok())
        .unwrap_or_default();
    singles_of(&charas)
        .iter()
        .enumerate()
        .map(|(index, single)| {
            let judged = single.as_deref().and_then(|s| score_of(s, shot));
            let shift = single.as_deref().and_then(|s| best_shot_shift(s, shot));
            json!({
                "index": index,
                "scores": judged.map(|e| e.scores),
                "coarse": judged.and_then(|e| e.coarse),
                "rule": judged.and_then(|e| e.rule),
                "verified": judged.is_some_and(|e| e.verified),
                "pass": judged.is_some_and(|e| e.pass),
                "shift": shift.map(|s| json!({
                    "dx": s.dx,
                    "dy": s.dy,
                    "overlap": s.overlap,
                    "overlap0": s.overlap0,
                })),
            })
        })
        .collect()
}

/// [`judge_top10`] の結果を `POST /vein/verify-shot` の `detail` の形にする (氏名は載せない。画面が社員一覧から引く)。
/// `is_self` は相手が名指しした本人か。
fn top10_detail(
    gallery: &Result<Gallery, &'static str>,
    shot: &(ShotKind, Vec<u8>),
    employee_id: Uuid,
) -> Value {
    let j = judge_top10(gallery, Some(shot), false);
    let candidates: Vec<Value> = j
        .candidates
        .iter()
        .map(|c| {
            json!({
                "rank": c.rank,
                "employee_id": c.employee_id,
                "is_self": c.employee_id == employee_id,
                "scores": c.scores,
                "coarse": c.coarse,
                "rule": c.rule,
                "matched": c.matched,
            })
        })
        .collect();
    json!({
        "result": j.result,
        "error": j.error,
        "logic_version": j.logic_version,
        "candidates": candidates,
    })
}

/// 保存した撮影を今の計算で判定し直し、判定の表に行を足す (前の判定は消さない)。開発者だけ。
/// 対象は `since` 以降 (無ければ全部) の古い順 [`REJUDGE_LIMIT`] 件まで。超えたら `more: true` と
/// 続きの `next_since` (最後に判定した撮影の保存時刻。同じ時刻の撮影は次の回でもう一度判定する)。
async fn rejudge(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    headers: HeaderMap,
    Json(body): Json<RejudgeBody>,
) -> Result<Json<Value>, ApiError> {
    require_developer(&headers)?;
    let key = state.auth_shot_key.as_deref().ok_or_else(key_missing)?;
    let mut shots = state
        .templates
        .list_auth_shots(tenant_id, body.since, REJUDGE_LIMIT as i64 + 1)
        .await
        .map_err(|e| internal_error("vein rejudge list_auth_shots", e))?;
    let more = shots.len() > REJUDGE_LIMIT;
    shots.truncate(REJUDGE_LIMIT);
    let gens = state
        .templates
        .servable_generations(tenant_id, None, None)
        .await
        .map_err(|e| internal_error("vein rejudge servable_generations", e))?;
    // 保存した記録が無い古い行は、端末が同じ撮影のあいだ今の相手の Library を使い回す
    // (粗い比較は Library を変えない)。保存した記録がある行は、本人の記録だけ差し替えて組む
    let mut galleries: HashMap<String, Result<Gallery, &'static str>> = HashMap::new();
    let mut judgments: Vec<(Uuid, Judgment)> = Vec::with_capacity(shots.len() * 2);
    for s in &shots {
        let shot = decrypt_secret(&s.shot_encrypted, key)
            .ok()
            .and_then(|b64| classify_shot(&b64));
        // 撮影したときの本人の記録 (復号できなければ unreadable_enroll)
        let snapshot = s
            .enroll_encrypted
            .as_deref()
            .map(|enc| decrypt_secret(enc, key).map_err(|_| "unreadable_enroll"));
        // 本を抜いた記録 (端末ごと・後から戻せる) は見ない: 撮影したときの記録は保存した記録 (snapshot) が持つ
        let current = served_record(&gens, s.employee_id, &s.device_id, true);
        let record = match &snapshot {
            Some(Ok(r)) => Ok(r.as_str()),
            Some(Err(reason)) => Err(*reason),
            None => current.as_deref().ok_or("no_approved_record"),
        };
        let mut self_judgment = judge_self(s.employee_id, record, shot.as_ref());
        let top10_judgment = match snapshot {
            Some(snapshot) => {
                let gallery = snapshot.and_then(|own| {
                    let mut records = served_records(&gens, Some(&s.device_id), true);
                    replace_own(&mut records, s.employee_id, own);
                    build_gallery(&records)
                });
                judge_top10(&gallery, shot.as_ref(), false)
            }
            None => {
                let gallery = galleries.entry(s.device_id.clone()).or_insert_with(|| {
                    build_gallery(&served_records(&gens, Some(&s.device_id), true))
                });
                let mut j = judge_top10(gallery, shot.as_ref(), false);
                // 保存した記録が無い行は今の記録で判定したので、印を残す
                j.logic_version.push_str(CURRENT_ENROLL_MARK);
                self_judgment.logic_version.push_str(CURRENT_ENROLL_MARK);
                j
            }
        };
        judgments.push((s.id, self_judgment));
        judgments.push((s.id, top10_judgment));
    }
    state
        .templates
        .insert_judgments(tenant_id, &judgments)
        .await
        .map_err(|e| internal_error("vein rejudge insert_judgments", e))?;
    let mut out = json!({
        "judged": shots.len(),
        "logic_version": logic_version(),
        "logic_version_top10": logic_version_top10(),
        "methods": { "self": shots.len(), "top10": shots.len() },
    });
    if more {
        out["more"] = json!(true);
        out["next_since"] = json!(shots.last().map(|s| s.created_at));
    }
    Ok(Json(out))
}

/// 新しい順に撮影の状態と最新の判定 (撮影そのものは返さない)。開発者だけ。`limit` は 1〜200 (既定 50)。
async fn list_auth_shots(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    headers: HeaderMap,
    Query(query): Query<ListQuery>,
) -> Result<Json<Value>, ApiError> {
    require_developer(&headers)?;
    let limit = query.limit.unwrap_or(LIST_DEFAULT).clamp(1, LIST_MAX);
    let shots = state
        .templates
        .list_auth_shot_status(tenant_id, limit)
        .await
        .map_err(|e| internal_error("vein list_auth_shot_status", e))?;
    Ok(Json(json!({ "shots": shots })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candidate_names_each_rule_and_change() {
        let id = Uuid::nil();
        for (rule, name) in [(Rule::A, "A"), (Rule::B, "B"), (Rule::C, "C")] {
            for change in [false, true] {
                let v = Verified {
                    scores: [50, 51, 78],
                    verified: true,
                    pass: Some(Pass {
                        rule,
                        change,
                        hits: 13,
                    }),
                };
                let c = v.candidate(id, None, None);
                assert_eq!((c.rule.as_deref(), c.change), (Some(name), change));
            }
        }
        let c = Verified::NONE.candidate(id, Some(3), Some(1));
        assert_eq!((c.rule, c.change, c.matched), (None, false, false));
    }

    /// `chara_verify` が通した 1 回 (s0, s1, s2 と規則) を、粗い比較の点数 `coarse` と合わせて判定する。
    fn pass_of(scores: [u8; 3], rule: Rule, coarse: Option<u32>) -> bool {
        let v = Verified {
            scores,
            verified: true,
            pass: Some(Pass {
                rule,
                change: false,
                hits: 13,
            }),
        };
        let c = v.candidate(Uuid::nil(), coarse, None);
        // 規則は残るが、合格は足した条件しだい
        assert!(c.rule.is_some());
        c.matched
    }

    #[test]
    fn another_persons_scores_that_chara_verify_passed_are_rejected() {
        // 認証ログで別の人の記録に通っていた点数 (s0, s1, s2・規則・粗い比較)
        for (scores, rule, coarse) in [
            ([63, 51, 75], Rule::C, 53),
            ([55, 60, 76], Rule::A, 42),
            ([57, 65, 75], Rule::A, 35),
            ([70, 49, 75], Rule::B, 55),
            ([56, 86, 81], Rule::A, 58),
            ([66, 66, 75], Rule::A, 59),
            ([67, 50, 77], Rule::C, 50),
        ] {
            assert!(!pass_of(scores, rule, Some(coarse)), "{scores:?} {coarse}");
        }
    }

    #[test]
    fn typical_own_scores_pass_and_the_edges_are_inclusive() {
        // 本人の中央値あたりと、よく合った撮影。規則 B / C でも粗い比較が近ければ通す
        assert!(pass_of([60, 61, 78], Rule::A, Some(29)));
        assert!(pass_of([73, 76, 86], Rule::A, Some(7)));
        assert!(pass_of([52, 78, 81], Rule::C, Some(12)));
        assert!(pass_of([56, 49, 80], Rule::B, Some(30)));
        // 境目: 粗い比較は STRICT_COARSE_MAX まで、s2 は STRICT_S2_MIN から
        assert!(pass_of(
            [60, 61, STRICT_S2_MIN],
            Rule::A,
            Some(STRICT_COARSE_MAX)
        ));
        assert!(!pass_of(
            [60, 61, STRICT_S2_MIN],
            Rule::A,
            Some(STRICT_COARSE_MAX + 1)
        ));
        assert!(!pass_of(
            [60, 61, STRICT_S2_MIN - 1],
            Rule::A,
            Some(STRICT_COARSE_MAX)
        ));
        // 粗い比較の点数が出ないときは落とす。chara_verify が通していなければ点数が良くても落とす
        assert!(!pass_of([73, 76, 86], Rule::A, None));
        let unverified = Verified {
            scores: [73, 76, 86],
            verified: false,
            pass: None,
        };
        assert!(!passes(&unverified, Some(0)));
    }

    /// 1 件ずつ違う特徴量を並べたテンプレート (`seeds` の順)
    fn template_of_seeds(seeds: &[u64]) -> String {
        let charas: Vec<_> = seeds
            .iter()
            .map(|s| crate::matcher::synth::chara(*s))
            .collect();
        crate::matcher::enroll_template(&charas).unwrap()
    }

    #[test]
    fn near_others_counts_each_entry_once_even_when_a_person_has_two_records() {
        // 同じ人の記録が 2 件 (初回と端末ごと) 在っても、新しい記録の 1 件は 1 回だけ数える
        let b = Uuid::new_v4();
        let others = vec![
            (b, template_of_seeds(&[7, 7, 7])),
            (b, template_of_seeds(&[7, 7, 7])),
        ];
        let near = near_others(&template_of_seeds(&[7, 7, 8]), &others);
        assert_eq!(near.len(), 1);
        assert_eq!(near[0]["employee_id"], b.to_string());
        assert_eq!(near[0]["total"], 3);
        // 通るのは 7 の 2 件だけ (8 は別の指)。重複を除かないと 4 になる
        assert_eq!(near[0]["hits"], 2);
        let hits = near[0]["hits"].as_u64().unwrap();
        assert!(hits <= near[0]["total"].as_u64().unwrap());
    }

    #[test]
    fn entry_scores_break_down_the_pass_and_name_the_best_shift() {
        let mixed = template_of_seeds(&[99, 99, 7]);
        let out = entry_scores(&mixed, Some(&template_of_seeds(&[7, 7, 7]))).unwrap();
        assert_eq!(out.len(), 3);
        for e in &out {
            let s = e.self_best.unwrap();
            // pass の内訳: 通った本は chara_verify が通り、規則と粗い比較の点数が付き、線の内側にある
            assert_eq!(s.pass, s.verified && s.rule.is_some() && passes_line(&s));
            assert_eq!(s.verified, s.rule.is_some());
            assert!(s.coarse.is_some());
            // 合格を先に選ぶので、合う本が在る 99 の 2 本は合格の方が self_best
            assert!(e.self_shift.is_some());
        }
        // 99 の 2 本は互いに合格 (規則あり)、紛れた 7 は合格しない
        assert!(out[0].self_best.unwrap().pass && out[0].self_best.unwrap().rule.is_some());
        assert!(!out[2].self_best.unwrap().pass);
        // 相手 (7 の記録) にも同じ内訳が付く。7 の本は合格する
        let p = out[2].partner.unwrap();
        assert!(p.pass && p.verified && p.rule.is_some());
        assert!(p.coarse.unwrap() <= STRICT_COARSE_MAX && p.scores[2] >= STRICT_S2_MIN);

        // 1 本だけの記録は比べる他の本が無く、ずれも出せない
        let one = entry_scores(&template_of_seeds(&[99]), None).unwrap();
        assert_eq!(
            (one[0].self_best, one[0].self_shift, one[0].partner),
            (None, None, None)
        );
        // 応答の形: 無いものは null (self_best / partner と同じ流儀)
        let v = serde_json::to_value(&one[0]).unwrap();
        assert_eq!(v["self_shift"], serde_json::Value::Null);
        let v = serde_json::to_value(&out[0]).unwrap();
        assert!(v["self"]["coarse"].is_u64() && v["self"]["verified"].is_boolean());
        assert!(v["self"]["rule"].is_string());
        assert!(v["self_shift"]["overlap"].is_u64());
    }

    fn passes_line(s: &EntryScore) -> bool {
        s.scores[2] >= STRICT_S2_MIN && s.coarse.is_some_and(|c| c <= STRICT_COARSE_MAX)
    }

    #[test]
    fn logic_version_names_the_strict_condition() {
        let condition = format!("strict coarse<={STRICT_COARSE_MAX} s2>={STRICT_S2_MIN}");
        for version in [logic_version(), logic_version_top10()] {
            assert!(version.contains("chara_verify 55/55/75"), "{version}");
            assert!(version.ends_with(&condition), "{version}");
        }
    }
}
