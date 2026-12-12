//! 登録の失敗の跡 (Refs ippoan/alc-app-s3#390)。失敗の理由を後から確かめられるよう、登録の失敗の報告
//! (`POST /vein/enroll-reports` の result = `failure`) を R2 に 24 時間だけ置く。**本番の DB には置かない** (ユーザー決定 2026-12-12)。
//!
//! - 置く: key `vein-enroll-trail/<tenant>/<employee>/<受け取った時刻の ms 13 桁>-<run_id か uuid v4>.json`。中身は
//!   点数と判定 ([`Trail`]) と、撮った枚を JSON 配列 `[{n, shot}]` にまとめて `encrypt_secret` で 1 本にした暗号文。
//!   **平文の撮影は R2 にもログにも置かない。** 鍵が無ければ撮影を落として点数だけ置く。上限 [`SHOT_IMAGES_MAX`] 枚を超えた枚と、
//!   形 ([`crate::auth_shots::classify_shot`]) の通らない枚は捨てる (ログに 1 行)。R2 への put が失敗しても報告は成功のまま (ログに 1 行)
//! - 消す: bucket の lifecycle が prefix `vein-enroll-trail/` を 1 日で消す。lifecycle は 1 日単位で遅れて消えるので、
//!   読む口は `created_at_ms` が [`TRAIL_TTL_MS`] より古いものを返さない
//! - 読む: `GET /vein/enroll-reports?employee_id=<uuid>&limit=<1..50、既定 10>` — 新しい順に
//!   200 `{"reports": [{run_id, created_at_ms, device_id, reason, shots, kept, line, outcome, shot_results, near, has_shot_images}]}`。
//!   **撮影 (暗号文も) は返さない。** 認可は「端末の前にいる人なら誰でも」(ユーザー決定): 端末の鍵で来た呼び出し (ログインの
//!   `AuthUser` が無く、auth-worker が付ける `X-Device-Id` が在る) は通す。ブラウザのログインは管理者か開発者 (`X-User-Developer: 1`)。
//!   それ以外は 403。テナントは呼び出し元のもので key を組むので、他のテナントの跡は読めない。
//!   `employee_id` が無い・読めない = 400 `bad_employee_id`、`limit` が 1〜50 の整数でない = 400 `bad_limit`、
//!   R2 の binding が無い = 503 `enroll_trail_unavailable`

use std::sync::Arc;

use alc_core_wasm::api_error::{internal_error, ApiError};
use alc_core_wasm::{AuthUser, TenantId};
use alc_worker_crypto::secret::encrypt_secret;
use axum::{
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    Extension, Json,
};
use chrono::Utc;
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::auth_shots::{classify_shot, require_developer};
use crate::enroll_report::{EnrollShot, Near, Report, ShotResult};
use crate::routes::{registered_device_id, require_admin};
use crate::VeinState;

/// key の頭 (bucket の lifecycle `expire-vein-enroll-trail-1d` がこの prefix を 1 日で消す)
pub const TRAIL_PREFIX: &str = "vein-enroll-trail/";
/// 読む口が返す古さの上限 (24 時間)
pub const TRAIL_TTL_MS: i64 = 24 * 60 * 60 * 1000;
/// 置く撮影の枚数の上限
pub const SHOT_IMAGES_MAX: usize = 20;
/// 読む口の件数の既定と上限
pub const LIST_DEFAULT: usize = 10;
pub const LIST_MAX: usize = 50;

/// R2 の段の失敗 (段の名前だけ。key・中身・ランタイムの生のエラー文は持たない)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrailError(pub &'static str);

impl std::fmt::Display for TrailError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "enroll trail {}", self.0)
    }
}

impl std::error::Error for TrailError {}

/// 跡の置き場 (Worker では R2 の binding `ENROLL_TRAIL`、テストでは偽物)
pub trait TrailStore: Send + Sync {
    fn put(&self, key: String, body: String) -> BoxFuture<'_, Result<(), TrailError>>;
    /// `prefix` で始まる key の全部 (順は問わない)
    fn list(&self, prefix: String) -> BoxFuture<'_, Result<Vec<String>, TrailError>>;
    /// 無ければ `None` (list と get の間に消えた)
    fn get(&self, key: String) -> BoxFuture<'_, Result<Option<String>, TrailError>>;
}

pub type SharedTrailStore = Arc<dyn TrailStore>;

/// R2 に置く 1 件
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Trail {
    pub run_id: Option<Uuid>,
    pub created_at_ms: i64,
    pub device_id: Option<String>,
    pub reason: Option<String>,
    pub shots: Option<i64>,
    pub kept: Option<i64>,
    pub line: Option<String>,
    pub outcome: Option<String>,
    pub shot_results: Vec<ShotResult>,
    pub near: Vec<Near>,
    /// 撮った枚 `[{n, shot}]` の JSON を `encrypt_secret` で 1 本にしたもの。無ければ null
    pub shot_images_encrypted: Option<String>,
}

/// 乗務員ごとの key の頭
fn employee_prefix(tenant_id: Uuid, employee_id: Uuid) -> String {
    format!("{TRAIL_PREFIX}{tenant_id}/{employee_id}/")
}

/// 置く key
pub fn trail_key(tenant_id: Uuid, employee_id: Uuid, received_ms: i64, id: Uuid) -> String {
    key_under(&employee_prefix(tenant_id, employee_id), received_ms, id)
}

/// `prefix` (`/` で終わる) の下に置く key `<受け取った時刻の ms 13 桁>-<id>.json`。診断の結果 ([`crate::diagnosis_trail`]) と共用
pub(crate) fn key_under(prefix: &str, received_ms: i64, id: Uuid) -> String {
    format!("{prefix}{received_ms:013}-{id}.json")
}

/// key の受け取った時刻 (ms)。形が違えば `None`
fn key_ms(key: &str) -> Option<i64> {
    let name = key.rsplit('/').next()?;
    name.split('-').next()?.parse().ok()
}

/// 上限と形の検査を通った枚だけを残す。捨てた枚はログに 1 行 (枚数だけ。中身は出さない)
pub(crate) fn kept_images(images: Vec<EnrollShot>) -> Vec<EnrollShot> {
    let total = images.len();
    let kept: Vec<EnrollShot> = images
        .into_iter()
        .take(SHOT_IMAGES_MAX)
        .filter(|s| classify_shot(&s.shot).is_some())
        .collect();
    let dropped = total - kept.len();
    if dropped > 0 {
        tracing::warn!("vein enroll trail: dropped {dropped} of {total} shot images");
    }
    kept
}

/// 撮った枚の暗号文。枚が無い = `None`。鍵が無い = 撮影を落とす (ログに 1 行)
pub(crate) fn encrypted_images(
    images: Option<Vec<EnrollShot>>,
    key: Option<&str>,
) -> Option<String> {
    let images = kept_images(images.unwrap_or_default());
    if images.is_empty() {
        return None;
    }
    let Some(key) = key else {
        tracing::warn!("vein enroll trail: no encryption key, shot images dropped");
        return None;
    };
    // Vec<EnrollShot> の JSON は失敗しない
    let plain = serde_json::to_string(&images).unwrap_or_default();
    encrypt_secret(&plain, key).ok()
}

/// 失敗の報告なら R2 に 1 件置く。成功の報告・置き場が無いときは何もしない。put の失敗はログだけ (報告は成功のまま)
pub(crate) async fn store(
    state: &VeinState,
    tenant_id: Uuid,
    device_id: Option<String>,
    report: Report,
) {
    let Some(trails) = state.enroll_trail.as_ref() else {
        return;
    };
    if report.succeeded() {
        return;
    }
    let received_ms = Utc::now().timestamp_millis();
    let id = report.run_id.unwrap_or_else(Uuid::new_v4);
    let key = trail_key(tenant_id, report.employee_id, received_ms, id);
    let trail = Trail {
        run_id: report.run_id,
        created_at_ms: received_ms,
        device_id,
        reason: report.reason,
        shots: report.shots,
        kept: report.kept,
        line: report.line,
        outcome: report.outcome,
        shot_results: report.shot_results,
        near: report.near,
        shot_images_encrypted: encrypted_images(report.shot_images, state.auth_shot_key.as_deref()),
    };
    let body = serde_json::to_string(&trail).unwrap_or_default();
    if let Err(e) = trails.put(key, body).await {
        tracing::error!("vein {e}");
    }
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct ListQuery {
    pub(crate) employee_id: Option<String>,
    pub(crate) limit: Option<String>,
}

pub(crate) fn bad_request(code: &str, message: &str) -> ApiError {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "error": code, "message": message })),
    )
}

/// 「端末の前にいる人なら誰でも」: 端末の鍵 (`AuthUser` 無し・`X-Device-Id` 在り) か、管理者か、開発者
pub(crate) fn authorize(
    user: Option<Extension<AuthUser>>,
    headers: &HeaderMap,
) -> Result<(), ApiError> {
    if user.is_none() && registered_device_id(headers)?.is_some() {
        return Ok(());
    }
    if require_developer(headers).is_ok() {
        return Ok(());
    }
    require_admin(user).map(|_| ())
}

/// 返す 1 件 (撮影は返さない。在ったかだけ)
fn public_view(t: Trail) -> Value {
    json!({
        "run_id": t.run_id,
        "created_at_ms": t.created_at_ms,
        "device_id": t.device_id,
        "reason": t.reason,
        "shots": t.shots,
        "kept": t.kept,
        "line": t.line,
        "outcome": t.outcome,
        "shot_results": t.shot_results,
        "near": t.near,
        "has_shot_images": t.shot_images_encrypted.is_some(),
    })
}

/// `GET /vein/enroll-reports` (モジュールの説明を参照)
pub(crate) async fn list(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    headers: HeaderMap,
    Query(q): Query<ListQuery>,
) -> Result<Json<Value>, ApiError> {
    authorize(user, &headers)?;
    let employee_id = q
        .employee_id
        .as_deref()
        .and_then(|s| Uuid::parse_str(s).ok())
        .ok_or_else(|| bad_request("bad_employee_id", "employee_id (uuid) が要ります"))?;
    let limit = parse_limit(q.limit.as_deref())?;
    let trails = trail_store(&state)?;
    let reports = list_recent(
        trails.as_ref(),
        employee_prefix(tenant_id, employee_id),
        limit,
        |b| {
            let t = serde_json::from_str::<Trail>(b).ok()?;
            Some((t.created_at_ms, public_view(t)))
        },
    )
    .await?;
    Ok(Json(json!({ "reports": reports })))
}

/// 読む口の `limit` (無ければ [`LIST_DEFAULT`]、1〜[`LIST_MAX`] の整数でなければ 400 `bad_limit`)
pub(crate) fn parse_limit(limit: Option<&str>) -> Result<usize, ApiError> {
    match limit {
        None => Ok(LIST_DEFAULT),
        Some(s) => s
            .parse::<usize>()
            .ok()
            .filter(|n| (1..=LIST_MAX).contains(n))
            .ok_or_else(|| bad_request("bad_limit", "limit は 1〜50 の整数で送ってください")),
    }
}

/// 置き場 (R2 の binding `ENROLL_TRAIL`)。無ければ 503 `enroll_trail_unavailable`
pub(crate) fn trail_store(state: &VeinState) -> Result<&SharedTrailStore, ApiError> {
    state.enroll_trail.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "enroll_trail_unavailable" })),
        )
    })
}

/// `prefix` の下の跡を、key の時刻が [`TRAIL_TTL_MS`] 以内のものだけ新しい順に `limit` 件まで読む。
/// `view` は中身から (`created_at_ms`, 返す形) を作る。読めない・中身の時刻が古い・list と get の間に消えた件は飛ばす。
/// R2 の段の失敗は 500
pub(crate) async fn list_recent(
    trails: &dyn TrailStore,
    prefix: String,
    limit: usize,
    view: impl Fn(&str) -> Option<(i64, Value)>,
) -> Result<Vec<Value>, ApiError> {
    let since = Utc::now().timestamp_millis() - TRAIL_TTL_MS;
    let mut keys: Vec<(i64, String)> = trails
        .list(prefix)
        .await
        .map_err(|e| internal_error("vein enroll trail list", e))?
        .into_iter()
        .filter_map(|k| key_ms(&k).map(|ms| (ms, k)))
        .filter(|(ms, _)| *ms >= since)
        .collect();
    keys.sort_by(|a, b| b.cmp(a));
    let mut reports = Vec::new();
    for (_, key) in keys {
        if reports.len() >= limit {
            break;
        }
        let body = trails
            .get(key)
            .await
            .map_err(|e| internal_error("vein enroll trail get", e))?;
        let item = body.as_deref().and_then(&view);
        if let Some((_, v)) = item.filter(|(created, _)| *created >= since) {
            reports.push(v);
        }
    }
    Ok(reports)
}
