//! 指静脈の診断の結果 (Refs ippoan/alc-app-s3#390)。端末の「指静脈の診断」画面で「結果を送信」を押すと、その回までの
//! 診断の結果と撮影を送ってくる。R2 に 1 日だけ置き、Claude が MCP (auth-worker 経由) で読んで、指の入れ方・指の選び方を
//! 提案する。**押したときだけ送る / R2 に 1 日・DB は使わない / 撮影も送る** (ユーザー決定 2026-12-12)。
//!
//! - 置く: `POST /vein/diagnosis-reports` 本文 `{run_id, employee_id, results, shot_images?}`。`results` は端末が組んだ各回の
//!   結果 (中身の型はここで決めない)。JSON にして [`RESULTS_MAX_BYTES`] を超えれば 413 `results_too_large`。撮影は登録の失敗と
//!   同じ上限・形の検査 ([`crate::enroll_trail::kept_images`]) で、通らない枚は捨てる。key は
//!   `vein-enroll-trail/diagnosis/<tenant>/<employee>/<受け取った時刻の ms 13 桁>-<run_id>.json` (登録の失敗の跡と同じ bucket・
//!   lifecycle (prefix `vein-enroll-trail/`、1 日) に乗り、登録の失敗の list とは混ざらない)。**`results` も撮影も `encrypt_secret` で
//!   暗号化する** (端末の不具合で撮影が `results` に紛れても、平文の生体データを R2 に残さない)。鍵か置き場が無ければ置かずに
//!   503 (`encryption_key_unavailable` / `enroll_trail_unavailable`)。put の失敗は 500 (押した人に失敗を伝える)。
//!   200 `{"stored": true, "run_id"}`。認可は登録の失敗の跡と同じ (端末の鍵・管理者・開発者)
//! - 読む: `GET /vein/diagnosis-reports?employee_id=<uuid、省略可>&limit=<1..50、既定 10>` — 管理者か開発者だけ (端末の鍵は 403)。
//!   新しい順に 200 `{"reports": [{run_id, created_at_ms, device_id, employee_id, results, shot_count}]}`。`results` は復号して返す。
//!   **撮影 (平文も暗号文も) は返さない。** 24 時間より古いもの・復号できないもの (ログに 1 行) は返さない
//! - 使う: 記録の弱い 1 枚を、その回の撮影で置き換える口 ([`crate::record_replace`]) が [`find_run`] で 1 回を読み、撮影を
//!   worker の中だけで復号する (外へは返さない)

use alc_core_wasm::api_error::{internal_error, ApiError};
use alc_core_wasm::{AuthUser, TenantId};
use alc_worker_crypto::secret::{decrypt_secret, encrypt_secret};
use axum::{
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    Extension, Json,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::auth_shots::require_developer;
use crate::enroll_report::EnrollShot;
use crate::enroll_trail::{
    authorize, bad_request, encrypted_images, kept_images, key_under, list_recent, parse_limit,
    trail_store, ListQuery, TRAIL_PREFIX, TRAIL_TTL_MS,
};
use crate::routes::{registered_device_id, require_admin};
use crate::VeinState;

/// `results` を JSON にしたときの大きさの上限 (64 KB)
pub const RESULTS_MAX_BYTES: usize = 64 * 1024;

/// `POST /vein/diagnosis-reports` の本文
#[derive(Debug, Deserialize)]
pub struct DiagnosisReport {
    /// 送信 1 回ごとの番号 (端末で作る)
    pub run_id: Uuid,
    pub employee_id: Uuid,
    /// 端末が組んだ各回の結果 (中身は端末が決める)
    pub results: Value,
    #[serde(default)]
    pub shot_images: Option<Vec<EnrollShot>>,
}

/// R2 に置く 1 件
#[derive(Debug, Serialize, Deserialize)]
struct Stored {
    run_id: Uuid,
    created_at_ms: i64,
    device_id: Option<String>,
    employee_id: Uuid,
    /// `results` の JSON を `encrypt_secret` したもの
    results_encrypted: String,
    /// 撮った枚 `[{n, shot}]` の JSON を `encrypt_secret` したもの。無ければ null
    shot_images_encrypted: Option<String>,
    /// 置いた枚数 (読む口が撮影を復号せずに返すため)
    shot_count: usize,
}

/// テナントの診断の key の頭 (乗務員を指せばその人の頭)
fn diagnosis_prefix(tenant_id: Uuid, employee_id: Option<Uuid>) -> String {
    let employee = employee_id.map(|e| format!("{e}/")).unwrap_or_default();
    format!("{TRAIL_PREFIX}diagnosis/{tenant_id}/{employee}")
}

fn unavailable(code: &str) -> ApiError {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({ "error": code })),
    )
}

/// 鍵 (Secrets Store の `SSO_ENCRYPTION_KEY`)。無ければ 503 `encryption_key_unavailable`
pub(crate) fn key(state: &VeinState) -> Result<&str, ApiError> {
    state
        .auth_shot_key
        .as_deref()
        .ok_or_else(|| unavailable("encryption_key_unavailable"))
}

/// `POST /vein/diagnosis-reports` (モジュールの説明を参照)
pub(crate) async fn post(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    headers: HeaderMap,
    Json(body): Json<DiagnosisReport>,
) -> Result<Json<Value>, ApiError> {
    authorize(user, &headers)?;
    let device_id = registered_device_id(&headers)?;
    // Value の JSON は失敗しない
    let results = serde_json::to_string(&body.results).unwrap_or_default();
    if results.len() > RESULTS_MAX_BYTES {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(json!({ "error": "results_too_large", "message": "results は 64 KB までです" })),
        ));
    }
    let trails = trail_store(&state)?;
    let key = key(&state)?;
    let images = kept_images(body.shot_images.unwrap_or_default());
    let received_ms = Utc::now().timestamp_millis();
    let stored = Stored {
        run_id: body.run_id,
        created_at_ms: received_ms,
        device_id,
        employee_id: body.employee_id,
        results_encrypted: encrypt_secret(&results, key)
            .map_err(|e| internal_error("vein diagnosis encrypt", e))?,
        shot_count: images.len(),
        shot_images_encrypted: encrypted_images(Some(images), Some(key)),
    };
    let prefix = diagnosis_prefix(tenant_id, Some(body.employee_id));
    let object = serde_json::to_string(&stored).unwrap_or_default();
    trails
        .put(key_under(&prefix, received_ms, body.run_id), object)
        .await
        .map_err(|e| internal_error("vein diagnosis trail put", e))?;
    Ok(Json(json!({ "stored": true, "run_id": body.run_id })))
}

/// 返す 1 件。`results` を復号する (撮影は返さない)。読めなければ `None` (ログに 1 行)
fn view(body: &str, key: &str) -> Option<(i64, Value)> {
    let s: Stored = serde_json::from_str(body).ok()?;
    let results = decrypt_secret(&s.results_encrypted, key)
        .ok()
        .and_then(|plain| serde_json::from_str::<Value>(&plain).ok());
    let Some(results) = results else {
        tracing::warn!("vein diagnosis trail: unreadable results, skipped");
        return None;
    };
    Some((
        s.created_at_ms,
        json!({
            "run_id": s.run_id,
            "created_at_ms": s.created_at_ms,
            "device_id": s.device_id,
            "employee_id": s.employee_id,
            "results": results,
            "shot_count": s.shot_count,
        }),
    ))
}

/// `GET /vein/diagnosis-reports` (モジュールの説明を参照)
pub(crate) async fn list(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    headers: HeaderMap,
    Query(q): Query<ListQuery>,
) -> Result<Json<Value>, ApiError> {
    if require_developer(&headers).is_err() {
        require_admin(user)?;
    }
    let employee_id =
        match q.employee_id.as_deref() {
            None => None,
            Some(s) => Some(Uuid::parse_str(s).map_err(|_| {
                bad_request("bad_employee_id", "employee_id は uuid で送ってください")
            })?),
        };
    let limit = parse_limit(q.limit.as_deref())?;
    let trails = trail_store(&state)?;
    let key = key(&state)?;
    let prefix = diagnosis_prefix(tenant_id, employee_id);
    let reports = list_recent(trails.as_ref(), prefix, limit, |b| view(b, key)).await?;
    Ok(Json(json!({ "reports": reports })))
}

/// 診断の 1 回 ([`find_run`])。撮影は復号済み (worker の中だけで使い、外へは返さない)
#[derive(Debug)]
pub(crate) struct DiagnosisRun {
    /// 送った端末 (ブラウザから送ったなら `None`)
    pub device_id: Option<String>,
    /// 撮った枚 `[{n, shot}]` (撮影が無ければ空)
    pub shots: Vec<EnrollShot>,
}

/// 乗務員 `employee_id` の診断のうち `run_id` の 1 回を読み、撮影を復号する。置き場・鍵が無ければ 503、
/// 無い・読めない = 404 `diagnosis_not_found`、[`TRAIL_TTL_MS`] より古い = 410 `diagnosis_expired`、
/// 撮影を復号できない = 500。R2 の段の失敗は 500
pub(crate) async fn find_run(
    state: &VeinState,
    tenant_id: Uuid,
    employee_id: Uuid,
    run_id: Uuid,
) -> Result<DiagnosisRun, ApiError> {
    let trails = trail_store(state)?;
    let key = key(state)?;
    let suffix = format!("-{run_id}.json");
    let found = trails
        .list(diagnosis_prefix(tenant_id, Some(employee_id)))
        .await
        .map_err(|e| internal_error("vein diagnosis trail list", e))?
        .into_iter()
        .find(|k| k.ends_with(&suffix));
    let body = match found {
        Some(k) => trails
            .get(k)
            .await
            .map_err(|e| internal_error("vein diagnosis trail get", e))?,
        None => None,
    };
    let stored = body
        .and_then(|b| serde_json::from_str::<Stored>(&b).ok())
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "diagnosis_not_found" })),
            )
        })?;
    if stored.created_at_ms < Utc::now().timestamp_millis() - TRAIL_TTL_MS {
        return Err((
            StatusCode::GONE,
            Json(
                json!({ "error": "diagnosis_expired", "message": "24 時間より前の診断は使えません" }),
            ),
        ));
    }
    let shots = match stored.shot_images_encrypted {
        Some(enc) => decrypt_secret(&enc, key)
            .ok()
            .and_then(|plain| serde_json::from_str::<Vec<EnrollShot>>(&plain).ok())
            .ok_or_else(|| internal_error("vein diagnosis shots", "unreadable shot images"))?,
        None => vec![],
    };
    Ok(DiagnosisRun {
        device_id: stored.device_id,
        shots,
    })
}
