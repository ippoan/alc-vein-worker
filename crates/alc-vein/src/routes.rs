//! 指静脈テンプレートの口 (Refs ippoan/vein-match#20)。
//!
//! - `PUT /vein/templates/{employee_id}` `{"charas": [hex, ...], "consent_version"}` → 登録し直す (キオスクからも)
//! - `POST /vein/identify` `{"chara": hex}` → 1:N 照合 + 学習の書き戻し
//! - `GET /vein/templates` → オフライン照合用の全件 (`logic_version` つき)
//! - `DELETE /vein/templates/{employee_id}` → 登録の削除 (承認待ちの却下・承認済みの削除もこれ。管理者だけ。世代も消える)
//! - `GET /vein/templates/pending` → 承認待ちの一覧 (管理者だけ。chara の行と module の世代)
//! - `GET /vein/templates/approved` → 承認済みの一覧 (管理者だけ。テンプレートは返さない)
//! - `POST /vein/templates/{employee_id}/approve` `{"updated_at": ..., "device_id"?}` → 承認 (管理者だけ。module は
//!   世代 (人と版 `updated_at`、登録した端末 `device_id`) を、無ければ chara の行を承認する)
//! - `POST /vein/enroll-collisions` `{"enrolling_employee_id", "colliding_employee_id"}` → 登録がモジュールの重複検査で
//!   止まったことを「指静脈の日報」の宛先へメールで知らせる (端末の口。`X-Device-Id` 必須。同じ組と端末は 24 時間に 1 通。
//!   Refs ippoan/alc-app#745)
//! - `GET /vein/consents?employee_id=&limit=` → 同意の記録の一覧 (管理者だけ。新しい順、既定 200 件・最大 1000 件。
//!   社員番号・氏名・文面の版・日時・端末。削除済みの社員の行も返す)
//! - `GET /vein/consent-exclusions` / `PUT /vein/consent-exclusions/{employee_id}` /
//!   `DELETE /vein/consent-exclusions/{employee_id}` → 画面の「同意がまだの人」から外した社員の一覧・外す・戻す
//!   (管理者だけ。全管理者で共有。Refs ippoan/alc-app#785)
//! - `POST /vein/device-exclusions` `{"employee_id", "device_id", "reason"?}` / `GET /vein/device-exclusions` /
//!   `DELETE /vein/device-exclusions/{id}` → 乗務員を端末ごとに一時的に外す印の作成・一覧・取り消し (管理者だけ)。
//!   外した乗務員はその端末へ記録を配らない (`GET /vein/module-templates`)。その端末で登録し直すと印は消える
//!
//! モジュールの記録 (module 形式) は **世代** ([`crate::generations`]) で持つ: 登録 (`PUT .../module`)・端末の指を足す・
//! 配信 (`GET /vein/module-templates`)・承認・取り消し・印 (外した枚)・備考の口は、すべてそちらにある。
//! サーバーは作り直さず・照合もしない: 検査は base64 と長さだけで、中身は解釈しない (生体データなのでログにも出さない)。
//! `chara` の行 (identify・`GET /vein/templates`) は旧来どおり `vein_templates` に持つ。
//!
//! chara の登録 (PUT) は承認待ちで、照合 (identify) と `GET /vein/templates` は承認済みだけを使う
//! (なりすまし対策。Refs ippoan/alc-app#436)。承認待ち・承認済みの一覧と承認と削除は `AuthUser` (`X-User-Role`) の
//! `role == "admin"` を見る (`AuthUser` が無ければ 403)。他の口は `TenantId` の Extension だけを
//! 見て、役割 (キオスクに開く口) は auth-worker の許可表が決める。

use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::{delete, get, post, put},
    Extension, Json, Router,
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use alc_core_wasm::api_error::{internal_error, not_found, unprocessable, ApiError};
use alc_core_wasm::{AuthUser, TenantId};

use base64::{engine::general_purpose::STANDARD, Engine};

use crate::matcher::{self, CharaError, MAX_TEMPLATES};
use crate::repo::{
    Approver, BiometricConsentItem, CollisionNotice, GenSelector, NewMatchEvent, NewSyncReport,
    VeinTemplateItem, FORMAT_CHARA,
};
use crate::VeinState;

/// モジュールの記録 1 件の大きさの上限 (バイト。モジュールの READ_ENROLL の全体は実機で 8156 バイト)。
pub const MAX_MODULE_RECORD_BYTES: usize = 0x2000;

/// 覚え込みの記録 (登録 0x1fa8 + 覚え 0x1fa8 の平文を AES で包んだもの。実機で 16252 バイト) の大きさの上限 (バイト)。
pub const MAX_STUDY_RECORD_BYTES: usize = 2 * MAX_MODULE_RECORD_BYTES;

/// テナントのモジュールの記録の人数の上限。端末のモジュールの枠 (本番の ID は 10〜100 の 91 個) より多くてよい:
/// 端末は免許証で決まった人だけを枠に書き、埋まったら一番長く使っていない人の枠を使い回す
/// (Refs ippoan/alc-app-s3#352)。数は chara の行の 1:N の上限 [`MAX_TEMPLATES`] に揃える。
pub const MAX_MODULE_RECORDS: usize = MAX_TEMPLATES;

/// 端末ごとの記録の自動承認に要る、登録した記録の件のうち承認済みの記録と合う件の数 (6 件中 4 件。2026-11-07 オーナー決定)。
/// 件が 4 件に満たない記録は全部合っても届かない (承認待ちになる)。
pub const AUTO_APPROVE_MIN_MATCHES: usize = 4;

pub fn tenant_router() -> Router<VeinState> {
    Router::new()
        .route("/vein/templates", get(list_templates))
        .route("/vein/templates/pending", get(list_pending))
        .route("/vein/templates/approved", get(list_approved))
        .route(
            "/vein/templates/{employee_id}/approve",
            post(approve_template),
        )
        .route(
            "/vein/templates/{employee_id}",
            put(upsert_template).delete(delete_template),
        )
        .route("/vein/identify", post(identify))
        .route("/vein/match-events", post(post_match_event))
        .route("/vein/enroll-collisions", post(notify_enroll_collision))
        .route(
            "/vein/enroll-reports",
            post(post_enroll_report).get(crate::enroll_trail::list),
        )
        .route(
            "/vein/diagnosis-reports",
            post(crate::diagnosis_trail::post).get(crate::diagnosis_trail::list),
        )
        .route(
            "/vein/diagnosis-reports/replace",
            post(crate::record_replace::replace),
        )
        .route("/vein/consents", get(list_biometric_consents))
        .route("/vein/consent-exclusions", get(list_consent_exclusions))
        .route(
            "/vein/consent-exclusions/{employee_id}",
            put(exclude_from_consent).delete(unexclude_from_consent),
        )
        .route(
            "/vein/device-exclusions",
            get(list_device_exclusions).post(create_device_exclusion),
        )
        .route(
            "/vein/device-exclusions/{id}",
            delete(delete_device_exclusion),
        )
        .route("/vein/device-sync-reports", post(post_sync_report))
        .merge(crate::generations::router())
        .merge(crate::auth_shots::router())
        .merge(crate::auth_log::router())
        .merge(crate::face_events::router())
        .merge(crate::report::router())
}

#[derive(Deserialize)]
struct UpsertBody {
    charas: Vec<String>,
    /// 画面が出した同意の文面の版 ([`record_consent`])
    #[serde(default)]
    consent_version: Option<String>,
}

/// `GET /vein/consents` の件数の既定と上限。
const DEFAULT_CONSENTS_LIMIT: i64 = 200;
const MAX_CONSENTS_LIMIT: i64 = 1000;

#[derive(Deserialize)]
struct ConsentsQuery {
    employee_id: Option<Uuid>,
    limit: Option<i64>,
}

/// 同意の記録の一覧 (管理者だけ。監査で「誰がいつどの文面に同意したか」を示すため)。`limit` は 1〜1000 に丸める
async fn list_biometric_consents(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Query(q): Query<ConsentsQuery>,
) -> Result<Json<Value>, ApiError> {
    require_admin(user)?;
    let limit = q
        .limit
        .unwrap_or(DEFAULT_CONSENTS_LIMIT)
        .clamp(1, MAX_CONSENTS_LIMIT);
    let consents: Vec<BiometricConsentItem> = state
        .templates
        .list_biometric_consents(tenant_id, q.employee_id, limit)
        .await
        .map_err(|e| internal_error("vein list_biometric_consents", e))?;
    Ok(Json(json!({ "consents": consents })))
}

/// 「同意がまだの人」から外した社員の一覧 (管理者だけ。新しい順)。200 `{"exclusions": [{"employee_id", "excluded_at"}]}`
async fn list_consent_exclusions(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
) -> Result<Json<Value>, ApiError> {
    require_admin(user)?;
    let exclusions = state
        .templates
        .list_consent_exclusions(tenant_id)
        .await
        .map_err(|e| internal_error("vein list_consent_exclusions", e))?;
    Ok(Json(json!({ "exclusions": exclusions })))
}

/// 社員を「同意がまだの人」から外す (管理者だけ。既に外していれば何もしない)。204、
/// 生きている社員でなければ 404 `employee_not_found`
async fn exclude_from_consent(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(employee_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    let excluded_by = require_admin(user)?;
    let found = state
        .templates
        .insert_consent_exclusion(tenant_id, employee_id, excluded_by)
        .await
        .map_err(|e| internal_error("vein insert_consent_exclusion", e))?;
    if found {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(not_found("employee_not_found"))
    }
}

/// 外した社員を戻す (管理者だけ)。204、外していなければ 404 `consent_exclusion_not_found`
async fn unexclude_from_consent(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(employee_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_admin(user)?;
    let deleted = state
        .templates
        .delete_consent_exclusion(tenant_id, employee_id)
        .await
        .map_err(|e| internal_error("vein delete_consent_exclusion", e))?;
    if deleted {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(not_found("consent_exclusion_not_found"))
    }
}

/// 同意の文面の版の長さの上限 (文字数。alc-migrations 226 の CHECK と同じ)。
const MAX_CONSENT_VERSION_LEN: usize = 32;

/// 登録の前に、生体認証符号・体温・血圧の取扱いへの同意を 1 行残す (点呼の告示が求める事前の同意。登録のたびに)。
/// 版が無い・空なら 422 `consent_required`、長すぎれば 422 `invalid_consent_version`、生きている社員が居なければ 404。
pub(crate) async fn record_consent(
    state: &VeinState,
    tenant_id: Uuid,
    employee_id: Uuid,
    consent_version: Option<&str>,
    device_id: Option<&str>,
) -> Result<(), ApiError> {
    let version = consent_version
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .ok_or_else(|| {
            unprocessable(
                "consent_required",
                "登録の前に、同意の画面で同意してください",
            )
        })?;
    if version.chars().count() > MAX_CONSENT_VERSION_LEN {
        let message = format!("同意の版は {MAX_CONSENT_VERSION_LEN} 文字までで送ってください");
        return Err(unprocessable("invalid_consent_version", &message));
    }
    let found = state
        .templates
        .insert_biometric_consent(tenant_id, employee_id, version, device_id)
        .await
        .map_err(|e| internal_error("vein insert_biometric_consent", e))?;
    if found {
        Ok(())
    } else {
        Err(not_found("employee_not_found"))
    }
}

#[derive(Deserialize)]
struct ApproveBody {
    updated_at: DateTime<Utc>,
    /// 端末ごとの記録の承認待ちを承認するときの、その端末 (`/vein/module-templates/pending` の `device_id`)。
    /// 無ければ乗務員の記録。管理者の画面から、運行管理者が席で承認できない人 (本人が唯一の運行管理者など) の分を承認する
    #[serde(default)]
    device_id: Option<String>,
}

#[derive(Deserialize)]
struct IdentifyBody {
    chara: String,
}

fn chara_error(e: CharaError) -> ApiError {
    unprocessable(e.code(), e.message())
}

/// 管理者だけの口 (承認・一覧・削除) の認可。`AuthUser` が無い (端末の鍵など) か `role != "admin"` なら 403。
/// 返すのは承認した管理者の user_id。
pub(crate) fn require_admin(user: Option<Extension<AuthUser>>) -> Result<Uuid, ApiError> {
    match user {
        Some(Extension(u)) if u.role == "admin" => Ok(u.user_id),
        _ => Err((
            StatusCode::FORBIDDEN,
            Json(json!({
                "error": "forbidden",
                "message": "管理者だけが使えます",
            })),
        )),
    }
}

async fn upsert_template(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(employee_id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<UpsertBody>,
) -> Result<Json<Value>, ApiError> {
    let charas = body
        .charas
        .iter()
        .map(|c| matcher::decode_chara(c))
        .collect::<Result<Vec<_>, _>>()
        .map_err(chara_error)?;
    let template = matcher::enroll_template(&charas).map_err(|_| {
        unprocessable(
            "invalid_chara_count",
            "登録の特徴量は 1〜6 件で送ってください",
        )
    })?;
    // 新規登録で上限を超えさせない (上書きは人数が増えないので通す)
    let (registered, enrolled) = state
        .templates
        .registration_count(tenant_id, employee_id)
        .await
        .map_err(|e| internal_error("vein registration_count", e))?;
    matcher::check_capacity(registered as usize + usize::from(!enrolled)).map_err(|_| {
        let message = format!("登録が上限の {MAX_TEMPLATES} 人に達しています");
        unprocessable("too_many_templates", &message)
    })?;
    let device_id = registered_device_id(&headers)?;
    record_consent(
        &state,
        tenant_id,
        employee_id,
        body.consent_version.as_deref(),
        device_id.as_deref(),
    )
    .await?;
    let updated_at = state
        .templates
        .upsert(tenant_id, employee_id, &template, FORMAT_CHARA, None)
        .await
        .map_err(|e| internal_error("vein upsert_template", e))?
        .ok_or_else(|| not_found("employee_not_found"))?;
    Ok(Json(
        json!({ "employee_id": employee_id, "updated_at": updated_at }),
    ))
}

/// 登録した端末の id を載せるヘッダ。auth-worker が端末の token で来た要求にだけ付ける (token の sub)。
const DEVICE_ID_HEADER: &str = "x-device-id";
const MAX_DEVICE_ID_LEN: usize = 64;

/// 端末の id として受ける形か (1〜64 文字の `[A-Za-z0-9:_-]`)。
pub(crate) fn valid_device_id(s: &str) -> bool {
    (1..=MAX_DEVICE_ID_LEN).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b':' | b'_' | b'-'))
}

/// 受け取った端末の id を保存する形にそろえる: 警告デバイスの `alarm-<16 進>` (ハイフン) は `alarm:<16 進>` (コロン、端末の
/// `X-Device-Id` の形) にする。それ以外はそのまま。**新しく受け取る値だけに使う**: 保存済みの行は書き換えず、照合も保存済みの
/// 値との完全一致のまま (ハイフンの形で保存済みの行が、正規化で急に効いて意図しない本が抜かれるのを避ける)。
pub(crate) fn normalize_device_id(s: &str) -> String {
    match s.strip_prefix("alarm-") {
        Some(hex) if !hex.is_empty() && hex.bytes().all(|b| b.is_ascii_hexdigit()) => {
            format!("alarm:{hex}")
        }
        _ => s.to_owned(),
    }
}

/// `X-Device-Id` を読む ([`normalize_device_id`] の形にそろえる)。無ければ `None`。1〜64 文字の `[A-Za-z0-9:_-]` 以外は
/// 422 `invalid_device_id`。
pub(crate) fn registered_device_id(headers: &HeaderMap) -> Result<Option<String>, ApiError> {
    let Some(value) = headers.get(DEVICE_ID_HEADER) else {
        return Ok(None);
    };
    let valid = value.to_str().ok().filter(|s| valid_device_id(s));
    valid.map(|s| Some(normalize_device_id(s))).ok_or_else(|| {
        unprocessable(
            "invalid_device_id",
            "X-Device-Id は 1〜64 文字の英数字と : _ - だけで送ってください",
        )
    })
}

/// 記録の検査: base64 として読めて、長さが 1〜[`MAX_MODULE_RECORD_BYTES`] バイト。
pub(crate) fn validate_module_record(record: &str) -> Result<(), ApiError> {
    validate_record(record, MAX_MODULE_RECORD_BYTES)
}

/// 記録の検査: base64 として読めて、長さが 1〜`max` バイト。
pub(crate) fn validate_record(record: &str, max: usize) -> Result<(), ApiError> {
    let len = STANDARD
        .decode(record)
        .map_err(|_| unprocessable("invalid_module_record", "記録が base64 として読めません"))?
        .len();
    if len == 0 {
        return Err(unprocessable("invalid_module_record", "記録が空です"));
    }
    if len > max {
        let message = format!("記録が大きすぎます ({max} バイトまで)");
        return Err(unprocessable("module_record_too_long", &message));
    }
    Ok(())
}

async fn identify(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Json(body): Json<IdentifyBody>,
) -> Result<Json<Value>, ApiError> {
    let chara = matcher::decode_chara(&body.chara).map_err(chara_error)?;
    let rows = state
        .templates
        .list(tenant_id, FORMAT_CHARA)
        .await
        .map_err(|e| internal_error("vein identify list", e))?;
    let templates: Vec<&str> = rows.iter().map(|r| r.template.as_str()).collect();
    let found =
        matcher::identify(&templates, &chara, chrono::Utc::now().timestamp()).map_err(|e| {
            let message = format!(
                "登録が {} 人あり、1:N 照合の上限 {MAX_TEMPLATES} 人を超えています",
                e.0
            );
            unprocessable("too_many_templates", &message)
        })?;
    for &i in &found.unreadable {
        let employee_id = rows[i].employee_id;
        tracing::warn!("vein identify: {employee_id} のテンプレートを読めず照合から外した");
    }
    let Some(hit) = found.hit else {
        return Ok(Json(json!({ "employee_id": null })));
    };
    let row = &rows[hit.index];
    // 学習は次の照合でまた起きるので、書き戻しの競合 (0 行) や失敗は捨ててよい
    let written = state
        .templates
        .update_learned(tenant_id, row.id, &hit.learned, row.updated_at)
        .await;
    // Ok(false) = 間に登録し直し等が入った競合で、書き戻しを捨てた
    let employee_id = row.employee_id;
    tracing::info!("vein identify: {employee_id} learned write-back {written:?}");
    Ok(Json(
        json!({ "employee_id": row.employee_id, "name": row.name }),
    ))
}

async fn list_templates(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
) -> Result<Json<Value>, ApiError> {
    let rows = state
        .templates
        .list(tenant_id, FORMAT_CHARA)
        .await
        .map_err(|e| internal_error("vein list_templates", e))?;
    let templates: Vec<VeinTemplateItem> = rows.into_iter().map(Into::into).collect();
    Ok(Json(json!({
        "logic_version": vein_match_search::VERSION,
        "templates": templates,
    })))
}

/// `POST /vein/match-events` の本文。未知の項目は無視する
#[derive(Deserialize)]
struct MatchEventBody {
    mode: String,
    expected_employee_id: Option<Uuid>,
    result: String,
    slot: Option<i64>,
    slot_employee_id: Option<Uuid>,
    via: Option<String>,
    rule: Option<String>,
    score: Option<i64>,
    threshold: Option<i64>,
    thresholds: Option<Vec<i64>>,
    fv_slot: Option<i64>,
    fp_slot: Option<i64>,
    fv_score: Option<i64>,
    learned_slot: Option<i64>,
    gray: Option<i64>,
    ir: Option<i64>,
    frames: Option<i64>,
    xg: Option<i64>,
    ident_ms: Option<i64>,
    error: Option<String>,
    firmware: Option<String>,
    bh: Option<i64>,
    bl: Option<i64>,
    captured_at: DateTime<Utc>,
    page_url: Option<String>,
    screen: Option<String>,
    /// 照合のときに撮った顔写真の URL (顔と同じ検査。空・長すぎは捨てる)
    photo_url: Option<String>,
}

/// 照合の記録の整数の上限 (0〜この値)
const MATCH_EVENT_INT_MAX: i64 = 100_000;
/// `thresholds` の個数の上限
const MATCH_EVENT_THRESHOLDS_MAX: usize = 5;
/// `rule`・`error`・`firmware` の文字数の上限
const MATCH_EVENT_TEXT_MAX: usize = 64;

fn match_event_invalid() -> ApiError {
    unprocessable(
        "invalid_match_event",
        "mode / result / via / 整数 (0〜100000) / thresholds (5 個まで) / rule・error・firmware (64 文字まで) が正しくありません",
    )
}

/// 0〜[`MATCH_EVENT_INT_MAX`] の整数だけ受ける (範囲外は 422)
fn match_event_int(v: Option<i64>) -> Result<Option<i32>, ApiError> {
    match v {
        None => Ok(None),
        Some(n) if (0..=MATCH_EVENT_INT_MAX).contains(&n) => Ok(Some(n as i32)),
        Some(_) => Err(match_event_invalid()),
    }
}

/// 64 文字までの文字列だけ受ける (超えたら 422)
fn match_event_text(v: Option<String>) -> Result<Option<String>, ApiError> {
    match v {
        Some(s) if s.chars().count() > MATCH_EVENT_TEXT_MAX => Err(match_event_invalid()),
        other => Ok(other),
    }
}

/// `page_url` の文字数の上限 (超えた分は切る)
const MATCH_EVENT_PAGE_URL_MAX: usize = 300;
/// `screen` の文字数の上限
const MATCH_EVENT_SCREEN_MAX: usize = 32;

/// 照合した画面の URL。前後の空白を除き、`/` で始まらなければ None、[`MATCH_EVENT_PAGE_URL_MAX`] 文字を超えたら切る
/// (合わない値で照合の記録を落とさないため 4xx にしない)
pub(crate) fn match_event_page_url(v: Option<String>) -> Option<String> {
    let s = v?;
    let s = s.trim();
    s.starts_with('/')
        .then(|| s.chars().take(MATCH_EVENT_PAGE_URL_MAX).collect())
}

/// 照合した画面の名前。`[a-z0-9-]` の 1〜[`MATCH_EVENT_SCREEN_MAX`] 文字だけ採り、それ以外は None (4xx にしない)
pub(crate) fn match_event_screen(v: Option<String>) -> Option<String> {
    v.filter(|s| {
        (1..=MATCH_EVENT_SCREEN_MAX).contains(&s.len())
            && s.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    })
}

/// 端末が結果を受けるたびに送る照合 1 回の記録 (日報の分析用)。`X-Device-Id` 必須 (422 `device_id_required`)。
/// mode は `verify` / `identify`、result は `IDENTIFIED` / `NOMATCH` / `ERROR`、via は `FV` / `FP` だけ。整数は 0〜100000、
/// thresholds は 5 個まで、rule・error・firmware は 64 文字まで (超えたら 422 `invalid_match_event`)。乗務員の存在は確かめない。
/// 画面の `page_url`・`screen` は合わなければ捨てる ([`match_event_page_url`]・[`match_event_screen`])。
/// 1 行足して 201 `{}`
async fn post_match_event(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    headers: HeaderMap,
    Json(body): Json<MatchEventBody>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let Some(device_id) = registered_device_id(&headers)? else {
        return Err(unprocessable(
            "device_id_required",
            "X-Device-Id (端末の token) が要ります",
        ));
    };
    let words_ok = matches!(body.mode.as_str(), "verify" | "identify")
        && matches!(body.result.as_str(), "IDENTIFIED" | "NOMATCH" | "ERROR")
        && body.via.as_deref().is_none_or(|v| matches!(v, "FV" | "FP"))
        && body
            .thresholds
            .as_ref()
            .is_none_or(|t| t.len() <= MATCH_EVENT_THRESHOLDS_MAX);
    if !words_ok {
        return Err(match_event_invalid());
    }
    let thresholds = body
        .thresholds
        .map(|t| {
            t.into_iter()
                .map(|n| match_event_int(Some(n)).map(|n| n.unwrap_or_default()))
                .collect::<Result<Vec<i32>, ApiError>>()
        })
        .transpose()?;
    let event = NewMatchEvent {
        device_id,
        firmware: match_event_text(body.firmware)?,
        mode: body.mode,
        expected_employee_id: body.expected_employee_id,
        result: body.result,
        slot: match_event_int(body.slot)?,
        slot_employee_id: body.slot_employee_id,
        via: body.via,
        rule: match_event_text(body.rule)?,
        score: match_event_int(body.score)?,
        threshold: match_event_int(body.threshold)?,
        thresholds,
        fv_slot: match_event_int(body.fv_slot)?,
        fp_slot: match_event_int(body.fp_slot)?,
        fv_score: match_event_int(body.fv_score)?,
        learned_slot: match_event_int(body.learned_slot)?,
        gray: match_event_int(body.gray)?,
        ir: match_event_int(body.ir)?,
        frames: match_event_int(body.frames)?,
        xg: match_event_int(body.xg)?,
        ident_ms: match_event_int(body.ident_ms)?,
        error: match_event_text(body.error)?,
        bh: match_event_int(body.bh)?,
        bl: match_event_int(body.bl)?,
        captured_at: body.captured_at,
        page_url: match_event_page_url(body.page_url),
        screen: match_event_screen(body.screen),
        photo_url: crate::face_events::photo_url_of(body.photo_url),
    };
    state
        .templates
        .insert_match_event(tenant_id, &event)
        .await
        .map_err(|e| internal_error("vein insert_match_event", e))?;
    if event.result == "NOMATCH" {
        crate::mismatch_alert::notify(
            &state,
            crate::mismatch_alert::Source::MatchEvents,
            tenant_id,
            &event.device_id,
            event.captured_at,
        )
        .await;
    }
    crate::capture_mark_alert::notify(&state, tenant_id, &event).await;
    Ok((StatusCode::CREATED, Json(json!({}))))
}

/// base64 の記録の件数。読めなければ `None`
pub(crate) fn record_count(b64: &str) -> Option<usize> {
    let t = STANDARD.decode(b64).ok()?;
    Some(usize::from(
        vein_match_search::parse_template(&t).ok()?.0.count,
    ))
}

async fn list_pending(
    state: State<VeinState>,
    tenant: Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
) -> Result<Json<Value>, ApiError> {
    list_by_approval(state, tenant, user, false).await
}

async fn list_approved(
    state: State<VeinState>,
    tenant: Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
) -> Result<Json<Value>, ApiError> {
    list_by_approval(state, tenant, user, true).await
}

/// 承認待ち (`approved` = false) か承認済み (true) の一覧。管理者だけ。
async fn list_by_approval(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    approved: bool,
) -> Result<Json<Value>, ApiError> {
    require_admin(user)?;
    let items = state
        .templates
        .list_by_approval(tenant_id, approved)
        .await
        .map_err(|e| internal_error("vein list_by_approval", e))?;
    Ok(Json(json!(items)))
}

/// 承認する (管理者だけ)。module は承認待ちの世代 (人と版 `updated_at`、あれば登録した端末 `device_id`) を承認する。
/// 世代が無ければ chara の行を承認する。承認した世代が承認済みの一番新しい世代なら、全端末が次の同期で切り替わる。
/// 版が違う (登録し直された) か、承認待ちでなければ 409。
async fn approve_template(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(employee_id): Path<Uuid>,
    Json(body): Json<ApproveBody>,
) -> Result<StatusCode, ApiError> {
    let approved_by = require_admin(user)?;
    let selector = GenSelector::Version {
        employee_id,
        version: body.updated_at,
        device_id: body.device_id,
    };
    let generation = state
        .templates
        .approve_generation(tenant_id, &selector, Approver::User(approved_by))
        .await
        .map_err(|e| internal_error("vein approve_template approve_generation", e))?;
    let approved = generation == crate::repo::ApproveByEmployee::Approved
        || state
            .templates
            .approve(tenant_id, employee_id, approved_by, body.updated_at)
            .await
            .map_err(|e| internal_error("vein approve_template", e))?;
    if approved {
        Ok(StatusCode::NO_CONTENT)
    } else {
        // 版が違う (登録し直された) か、承認待ちでない (承認済み・登録が無い)
        Err((
            StatusCode::CONFLICT,
            Json(json!({
                "error": "approve_conflict",
                "message": "承認待ちの登録が変わっています。一覧を読み直してください",
            })),
        ))
    }
}

pub(crate) fn forbidden(code: &str, message: &str) -> ApiError {
    (
        StatusCode::FORBIDDEN,
        Json(json!({ "error": code, "message": message })),
    )
}

#[derive(Deserialize)]
struct CollisionBody {
    /// 登録しようとした乗務員 (A)
    enrolling_employee_id: Uuid,
    /// 端末の照合で特定した、一致した相手 (B)。`module_id` など他のフィールドは読まない
    colliding_employee_id: Uuid,
    /// 重複の直後に端末が撮った A の 1 本入りの記録 (base64。`VEIN IDENTIFY KEEP` の `VEIN RECORD 1`)。
    /// B の記録から A の本を選ぶ材料 (`GET /vein/record-trims/candidates`)
    #[serde(default)]
    enrolling_capture: Option<String>,
}

pub(crate) fn bad_request(code: &str, message: &str) -> ApiError {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "error": code, "message": message })),
    )
}

/// 指静脈の登録がモジュールの重複検査で止まったことを、「指静脈の日報」のグループ ([`crate::report::REPORT_GROUP`]) の
/// 使える宛先へメールで知らせる (Refs ippoan/alc-app#745)。端末の口で、端末は `X-Device-Id` から取る (無ければ 400
/// `device_id_required`)。A == B は 400 `same_employee`、A か B がテナントの生きている社員でなければ 404 `employee_not_found`、
/// 送り手が無ければ 503 `mail_unavailable`。同じ (A, B, 端末) は 24 時間に 1 通で、超えたら送らずに
/// 200 `{"sent": false, "reason": "throttled"}`。宛先が無ければ 200 `{"sent": false, "reason": "no_recipients"}`。
/// 送ったら 200 `{"sent": 送れたか, "delivered": 送れた通数, "failed": 失敗した通数}` (宛先は返さない)。
/// `enrolling_capture` (A の 1 本入りの記録) は [`validate_module_record`] と同じ検査をし (違えば 422)、通知の行に
/// 最新を残す (間引きで送らない回も差し替える。宛先が無く行を作らない回は残らない)
async fn notify_enroll_collision(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    headers: HeaderMap,
    Json(body): Json<CollisionBody>,
) -> Result<Json<Value>, ApiError> {
    let Some(device_id) = registered_device_id(&headers)? else {
        return Err(bad_request(
            "device_id_required",
            "X-Device-Id (端末の token) が要ります",
        ));
    };
    let (a, b) = (body.enrolling_employee_id, body.colliding_employee_id);
    if a == b {
        return Err(bad_request(
            "same_employee",
            "登録しようとした人と一致した相手が同じです",
        ));
    }
    if let Some(capture) = body.enrolling_capture.as_deref() {
        validate_module_record(capture)?;
    }
    let Some(mailer) = state.mailer.clone() else {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "mail_unavailable" })),
        ));
    };
    let notice = state
        .templates
        .claim_collision_notice(
            tenant_id,
            a,
            b,
            &device_id,
            body.enrolling_capture.as_deref(),
        )
        .await
        .map_err(|e| internal_error("vein claim_collision_notice", e))?;
    let (a_name, b_name, emails) = match notice {
        CollisionNotice::UnknownEmployee => return Err(not_found("employee_not_found")),
        CollisionNotice::NoRecipients => {
            return Ok(Json(json!({ "sent": false, "reason": "no_recipients" })))
        }
        CollisionNotice::Throttled => {
            return Ok(Json(json!({ "sent": false, "reason": "throttled" })))
        }
        CollisionNotice::Send {
            enrolling_name,
            colliding_name,
            emails,
        } => (enrolling_name, colliding_name, emails),
    };
    let names = match &state.labels {
        Some(labels) => labels.labels(tenant_id).await,
        None => None,
    };
    let name = crate::report::device_name(&device_id, names.as_ref());
    let (subject, text) =
        crate::report::compose_collision((a, &a_name), (b, &b_name), &device_id, &name);
    let log = |m: &str| tracing::error!("{m}");
    let (delivered, failed) = crate::report::deliver(&mailer, emails, &subject, &text, &log).await;
    Ok(Json(json!({
        "sent": delivered > 0,
        "delivered": delivered,
        "failed": failed,
    })))
}

/// 指静脈の登録が終わった (成功・失敗とも) ことを、「指静脈の日報」のグループ ([`crate::report::REPORT_GROUP`]) の使える宛先へ
/// メールで 1 通知らせる。メールの前に `vein_enroll_reports` へ 1 行保存する (失敗してもメールは送る。Refs ippoan/alc-app#745 #813 #953)。
/// 失敗の報告は R2 にも 24 時間置く ([`crate::enroll_trail`]。読むのは `GET /vein/enroll-reports`)。端末・管理者のどちらの token でも受ける
/// (`X-Device-Id` は任意。形が違えば 422 `invalid_device_id`)。本文は [`crate::enroll_report::Report`] で、形が違えば
/// 422 `invalid_enroll_report`。氏名は乗務員 ID からサーバーで引く。送り手が無ければ 200 `{"sent": false, "reason": "mail_unavailable"}`、
/// 宛先が無ければ `no_recipients`。送ったら 200 `{"sent": 送れたか, "delivered": 通数, "failed": 失敗した通数}` (宛先は返さない)
async fn post_enroll_report(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    headers: HeaderMap,
    Json(body): Json<crate::enroll_report::Report>,
) -> Result<Json<Value>, ApiError> {
    let device_id = registered_device_id(&headers)?;
    if !body.valid() {
        return Err(unprocessable(
            "invalid_enroll_report",
            "result / outcome / 整数 (0〜100000) / 点数 (3 個) / 枚ごとの判定が正しくありません",
        ));
    }
    // 保存してからメール。保存に失敗してもメールは送り、応答は変えない (ログだけ)
    if state
        .templates
        .insert_enroll_report(tenant_id, device_id.clone(), &body)
        .await
        .is_err()
    {
        tracing::error!("vein insert_enroll_report failed");
    }
    // 失敗の報告は撮影 (暗号化) ごと R2 に 24 時間置く。置けなくても応答は変えない (ログだけ)
    crate::enroll_trail::store(&state, tenant_id, device_id.clone(), body.clone()).await;
    let sent = crate::enroll_report::notify(&state, tenant_id, device_id.as_deref(), &body)
        .await
        .map_err(|e| internal_error("vein enroll_report_context", e))?;
    Ok(Json(match sent.reason {
        Some(reason) => json!({ "sent": false, "reason": reason }),
        None => json!({
            "sent": sent.sent,
            "delivered": sent.delivered,
            "failed": sent.failed,
        }),
    }))
}

#[derive(Deserialize)]
struct ExclusionBody {
    employee_id: Uuid,
    device_id: String,
    #[serde(default)]
    reason: Option<String>,
}

/// 乗務員を端末で一時的に外す (管理者だけ。既にあれば外した時刻・管理者・理由を上書き)。`device_id` は `X-Device-Id` と
/// 同じ形 (違えば 422 `invalid_device_id`)。生きている社員でなければ 404 `employee_not_found`。
/// 200 `{"id", "employee_id", "device_id", "excluded_at", "excluded_by_user_id", "reason"}`
async fn create_device_exclusion(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Json(body): Json<ExclusionBody>,
) -> Result<Json<Value>, ApiError> {
    let excluded_by = require_admin(user)?;
    let device_id = check_device_id(&body.device_id)?;
    let (id, excluded_at) = state
        .templates
        .upsert_device_exclusion(
            tenant_id,
            body.employee_id,
            &device_id,
            excluded_by,
            body.reason.as_deref(),
        )
        .await
        .map_err(|e| internal_error("vein upsert_device_exclusion", e))?
        .ok_or_else(|| not_found("employee_not_found"))?;
    Ok(Json(json!({
        "id": id,
        "employee_id": body.employee_id,
        "device_id": device_id,
        "excluded_at": excluded_at,
        "excluded_by_user_id": excluded_by,
        "reason": body.reason,
    })))
}

/// テナントの一時的に外している印の一覧 (管理者だけ。新しい順。乗務員の氏名つき)。200 `{"exclusions": [...]}`
async fn list_device_exclusions(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
) -> Result<Json<Value>, ApiError> {
    require_admin(user)?;
    let exclusions = state
        .templates
        .list_device_exclusions(tenant_id)
        .await
        .map_err(|e| internal_error("vein list_device_exclusions", e))?;
    Ok(Json(json!({ "exclusions": exclusions })))
}

/// 印の取り消し (管理者だけ)。204、無ければ 404 `device_exclusion_not_found`
async fn delete_device_exclusion(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_admin(user)?;
    let deleted = state
        .templates
        .delete_device_exclusion(tenant_id, id)
        .await
        .map_err(|e| internal_error("vein delete_device_exclusion", e))?;
    if deleted {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(not_found("device_exclusion_not_found"))
    }
}

/// 管理者が body・query で送る端末の id の検査 (`X-Device-Id` と同じ形。違えば 422 `invalid_device_id`)。
/// 通ったら [`normalize_device_id`] の形にそろえて返す (保存・照合に使うのはこの値)。
pub(crate) fn check_device_id(device_id: &str) -> Result<String, ApiError> {
    if valid_device_id(device_id) {
        Ok(normalize_device_id(device_id))
    } else {
        Err(unprocessable(
            "invalid_device_id",
            "device_id は 1〜64 文字の英数字と : _ - だけで送ってください",
        ))
    }
}

/// 記録を本に分けられない (422 `unreadable_record`)。
pub(crate) fn unreadable_record() -> ApiError {
    unprocessable("unreadable_record", "記録を本に分けられません")
}

/// `record` から位置 `remove` の本を抜き、残りの本で組み直す (base64 と、抜いた位置の昇順)。位置が無い・記録の本の数を
/// 超える位置は 422 `invalid_remove_indexes`、全部を抜くのは 400 `cannot_remove_all`。
///
/// 組み直した記録は [`matcher::enroll_template`] (`FV_CreateVeinTemp` 相当) で作るので静脈の本だけを持ち、モジュールの
/// 記録が持っていた指紋互換 (native) の部分を失う。本数の少ない記録をモジュールが照合に使えるかは実機で未確認
/// (運用で確かめる: A の登録し直しが通るか)。ここでは止めない
pub(crate) fn trim_record(record: &str, remove: &[usize]) -> Result<(String, Vec<i32>), ApiError> {
    let charas = STANDARD
        .decode(record)
        .ok()
        .and_then(|t| vein_match_search::template_to_charas(&t).ok())
        .ok_or_else(unreadable_record)?;
    let mut removed = remove.to_vec();
    removed.sort_unstable();
    removed.dedup();
    if removed.is_empty() || removed.iter().any(|&i| i >= charas.len()) {
        return Err(unprocessable(
            "invalid_remove_indexes",
            "remove_indexes は記録の本の位置 (0 始まり) を 1 つ以上送ってください",
        ));
    }
    let kept: Vec<Vec<u8>> = charas
        .iter()
        .enumerate()
        .filter(|(i, _)| removed.binary_search(i).is_err())
        .map(|(_, c)| c.to_vec())
        .collect();
    if kept.is_empty() {
        return Err(bad_request(
            "cannot_remove_all",
            "本を全部は抜けません (1 本以上残してください)",
        ));
    }
    let trimmed = matcher::enroll_template(&kept).map_err(|_| unreadable_record())?;
    Ok((trimmed, removed.iter().map(|&i| i as i32).collect()))
}

/// 基の記録から一度に抜ける本の数の上限と、抜いた後に残す本の数の下限 (6 本中 2 本まで抜き、4 本以上残す。
/// 2026-12-11 オーナー決定)。
pub const BASE_TRIM_MAX_REMOVED: usize = 2;
pub const BASE_TRIM_MIN_KEPT: usize = 4;

/// 配る記録の hash: base64 の文字列の SHA-256 の先頭 6 バイトを小文字の 16 進 12 文字で。端末も同じ式で出す
/// (`crypto.subtle.digest('SHA-256', TextEncoder.encode(record))`)。記録そのものは送らず、版が同じかを見るのに使う。
pub(crate) fn record_hash(record: &str) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(record.as_bytes())[..6]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[derive(Deserialize)]
struct SyncReportBody {
    employee_id: Uuid,
    slot: i64,
    record_hash: String,
    record_updated_at: DateTime<Utc>,
    written_at: DateTime<Utc>,
}

/// モジュールの枠の番号の上限 (本番の枠は 10〜100。余裕を持たせる)
const SYNC_REPORT_SLOT_MAX: i64 = 1000;

/// 端末が記録をモジュールの枠に書き直したことの報告 (端末の鍵。Refs ippoan/alc-app#745)。(端末, 乗務員) ごとに最後の 1 行を
/// 上書きする。生体データは受けない (hash と版だけ)。`X-Device-Id` 必須 (422 `device_id_required`)、枠が 0〜1000 でない・
/// hash が 1〜64 文字の英数字でないなら 422 `invalid_sync_report`、生きている乗務員が居なければ 404 `employee_not_found`。201 `{}`
async fn post_sync_report(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    headers: HeaderMap,
    Json(body): Json<SyncReportBody>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let Some(device_id) = registered_device_id(&headers)? else {
        return Err(unprocessable(
            "device_id_required",
            "X-Device-Id (端末の token) が要ります",
        ));
    };
    let hash_ok = (1..=64).contains(&body.record_hash.len())
        && body.record_hash.bytes().all(|b| b.is_ascii_alphanumeric());
    if !(0..=SYNC_REPORT_SLOT_MAX).contains(&body.slot) || !hash_ok {
        return Err(unprocessable(
            "invalid_sync_report",
            "slot は 0〜1000、record_hash は 1〜64 文字の英数字で送ってください",
        ));
    }
    let report = NewSyncReport {
        device_id,
        employee_id: body.employee_id,
        slot: body.slot as i32,
        record_hash: body.record_hash,
        record_updated_at: body.record_updated_at,
        written_at: body.written_at,
    };
    let saved = state
        .templates
        .upsert_sync_report(tenant_id, &report)
        .await
        .map_err(|e| internal_error("vein upsert_sync_report", e))?;
    if !saved {
        return Err(not_found("employee_not_found"));
    }
    Ok((StatusCode::CREATED, Json(json!({}))))
}

async fn delete_template(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(employee_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_admin(user)?;
    let deleted = state
        .templates
        .delete(tenant_id, employee_id)
        .await
        .map_err(|e| internal_error("vein delete_template", e))?;
    if deleted {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(not_found("vein_template_not_found"))
    }
}

#[cfg(test)]
#[path = "routes_tests.rs"]
mod tests;
