//! 指静脈テンプレートの口 (Refs ippoan/vein-match#20)。
//!
//! - `PUT /vein/templates/{employee_id}` `{"charas": [hex, ...], "consent_version"}` → 登録し直す (キオスクからも)
//! - `PUT /vein/templates/{employee_id}/module` `{"record": base64, "consent_version"}` → 端末のモジュールの記録全体を預かる
//!   (この 2 つは登録のたびに、生体認証符号・体温・血圧の取扱いへの同意を `biometric_consents` に 1 行残す。
//!   `consent_version` (画面が出した同意の文面の版) が無ければ 422 `consent_required` で登録しない)
//! - `PUT /vein/templates/{employee_id}/module/devices` `{"record": base64}` → その端末で撮った記録を端末ごとに足す
//!   (`X-Device-Id` 必須。承認済みの module の行が在る乗務員だけ。承認は要らない。Refs ippoan/alc-app#558)
//! - `GET /vein/module-templates` → 承認済みのモジュールの記録の一覧 (端末が書き戻して、モジュール自身に照合させる)。
//!   `X-Device-Id` があれば、その端末向けに「その端末の 3 件 + 他の端末の最新の 3 件」へ混ぜて返す。
//!   `?pick=own` なら混ぜずに 1 件を選ぶ (その端末で撮った記録、無ければ他の端末の最新。`source` = `own` / `other`)。
//!   `?employee_id=<uuid>` でその 1 人だけに絞る (端末が免許証で決まった人の版を確かめる)
//! - `GET /vein/module-templates/pending` → 承認待ちのモジュールの記録の一覧 (端末の token で。中身は返さない)
//! - `POST /vein/templates/{employee_id}/approve-by-employee` `{"approver_employee_id", "updated_at"}` → 運行管理者
//!   (社員) による承認 (端末の token で。承認者は端末の照合で決まり、ここで役割・登録・自己承認を検査する)
//! - `GET /vein/devices/approval-check?since=<RFC3339>` → `since` 以降に預かった端末ごとの記録 (自動承認・承認待ち・
//!   それ以外の承認済み) を、今の合格の線で点検する (開発者だけ。数と ID と日時だけを返し、記録は返さない)
//! - `POST /vein/identify` `{"chara": hex}` → 1:N 照合 + 学習の書き戻し
//! - `GET /vein/templates` → オフライン照合用の全件 (`logic_version` つき)
//! - `DELETE /vein/templates/{employee_id}` → 登録の削除 (承認待ちの却下・承認済みの削除もこれ。管理者だけ)
//! - `GET /vein/templates/pending` → 承認待ちの一覧 (管理者だけ)
//! - `GET /vein/templates/approved` → 承認済みの一覧 (管理者だけ。テンプレートは返さない)
//! - `POST /vein/templates/{employee_id}/approve` `{"updated_at": ..., "device_id"?}` → 承認 (管理者だけ。`device_id` があればその端末の記録)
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
//! - `GET /vein/record-trims/candidates?employee_id=&device_id=&partner_id=` / `POST /vein/record-trims`
//!   `{"employee_id", "device_id", "remove_indexes"}` / `POST /vein/record-trims/{id}/revert` / `GET /vein/record-trims` →
//!   重複の相手 (B) の記録から、登録しようとした人 (A) の本が紛れたものを管理者が選んで抜き、残りで組み直した記録を
//!   その端末だけに配る (本ごとの点数・抜く・元に戻す・一覧。管理者だけ。Refs ippoan/alc-app#745)。その端末で B が
//!   登録し直すと元に戻る
//!
//! - `GET /vein/templates/{employee_id}/base-trim` / `POST /vein/templates/{employee_id}/base-trim` `{"removed_indexes"}` /
//!   `POST /vein/templates/{employee_id}/base-trim/revert` → 基の記録から本を抜く (最大 2 本・残り 4 本以上)・元に戻す
//!   (管理者だけ。基の記録を書き換え、元の記録は退避する。配信は基を読むので全端末に効く。Refs ippoan/alc-app#745)
//!
//! モジュールの記録 (`template_format = 'module'`) はサーバーで作り直さず・照合もしない: 検査は base64 と長さだけで、
//! 中身は解釈しない (生体データなのでログにも出さない)。`chara` の行 (identify・`GET /vein/templates`) とは
//! 形式の列で分け、identify の候補・学習の書き戻し・旧一覧には載せない。
//!
//! 登録 (PUT) は経路によらず承認待ちで、照合 (identify) と `GET /vein/templates` は承認済みだけを使う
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
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use alc_core_wasm::api_error::{internal_error, not_found, unprocessable, ApiError};
use alc_core_wasm::{AuthUser, TenantId};

use base64::{engine::general_purpose::STANDARD, Engine};
use vein_match_search::MAXREG;

use crate::matcher::{self, CharaError, MAX_TEMPLATES};
use crate::repo::{
    ApproveByEmployee, BaseRecord, BaseTrimInfo, BiometricConsentItem, CollisionNotice,
    DeviceApproval, DeviceRecordRow, ModuleRecordItem, NewMatchEvent, NewStudyCheckEvent,
    NewSyncReport, RecordTrimRow, SyncReportRow, VeinTemplateItem, VeinTemplateRow, FORMAT_CHARA,
    FORMAT_MODULE, HISTORY_ACCEPTED, HISTORY_STUDY, KEPT_HISTORY_LIMIT,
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

/// 端末向けに混ぜる記録の、1 つの出どころから取る件数 (自分の 3 件 + 他の端末の 3 件 = 記録の上限の 6 件)。
const MIX_TAKE: usize = 3;

pub fn tenant_router() -> Router<VeinState> {
    Router::new()
        .route("/vein/templates", get(list_templates))
        .route("/vein/module-templates", get(list_module_templates))
        .route("/vein/module-templates/pending", get(list_pending_modules))
        .route("/vein/templates/pending", get(list_pending))
        .route("/vein/templates/approved", get(list_approved))
        .route(
            "/vein/templates/{employee_id}/approve",
            post(approve_template),
        )
        .route(
            "/vein/templates/{employee_id}/approve-by-employee",
            post(approve_by_employee),
        )
        .route(
            "/vein/templates/{employee_id}/module",
            put(upsert_module_record),
        )
        .route(
            "/vein/templates/{employee_id}/module/devices",
            put(upsert_device_record),
        )
        .route(
            "/vein/templates/{employee_id}/module/devices/rotate",
            post(rotate_device_record),
        )
        .route(
            "/vein/templates/{employee_id}/module/devices/study-check",
            post(study_check),
        )
        .route(
            "/vein/templates/{employee_id}",
            put(upsert_template).delete(delete_template),
        )
        .route("/vein/identify", post(identify))
        .route("/vein/match-events", post(post_match_event))
        .route("/vein/devices/approval-check", get(approval_check))
        .route("/vein/enroll-collisions", post(notify_enroll_collision))
        .route("/vein/enroll-reports", post(post_enroll_report))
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
        .route(
            "/vein/record-trims",
            get(list_record_trims).post(create_record_trim),
        )
        .route("/vein/record-trims/candidates", get(record_trim_candidates))
        .route("/vein/record-trims/{id}/revert", post(revert_record_trim))
        .route(
            "/vein/templates/{employee_id}/base-trim",
            get(base_trim_candidates).post(create_base_trim),
        )
        .route(
            "/vein/templates/{employee_id}/base-trim/revert",
            post(revert_base_trim),
        )
        .route(
            "/vein/templates/{employee_id}/served-devices",
            get(served_devices),
        )
        .route("/vein/device-sync-reports", post(post_sync_report))
        .merge(crate::auth_shots::router())
        .merge(crate::report::router())
}

#[derive(Deserialize)]
struct UpsertBody {
    charas: Vec<String>,
    /// 画面が出した同意の文面の版 ([`record_consent`])
    #[serde(default)]
    consent_version: Option<String>,
}

#[derive(Deserialize)]
struct ModuleRecordBody {
    record: String,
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
async fn record_consent(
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
struct RotateBody {
    /// 照合が通った直後にその端末で撮った記録 (先頭の 1 件だけを使う)。`study_record` が在れば省略してよい
    /// (省略したときは覚えから選ぶ経路だけ。Refs ippoan/alc-app#813)。どちらも無ければ 400 `record_required`
    #[serde(default)]
    record: Option<String>,
    /// 端末が今どちらの組み方で取っているか (`own` なら [`pick_for_device`]、無ければ [`compose_for_device`])
    pick: Option<String>,
    /// モジュールの覚え込みの記録 (`VEIN SYNC READ <id> STUDY`、base64)。在れば撮った 1 本ではなく、覚えから本人の件を
    /// 選んで入れ替える ([`crate::refine`])
    study_record: Option<String>,
}

#[derive(Deserialize)]
struct StudyCheckBody {
    /// モジュールの覚え込みの記録 (`VEIN SYNC READ <id> STUDY`、base64)
    study_record: String,
    /// 越えた件をその端末の覚えに足し、組んだ覚え込みの記録を返す (無し / `false` は照らすだけ)
    #[serde(default)]
    keep: bool,
    /// `keep` のとき、端末が今どちらの組み方で取っているか (`own` なら [`pick_for_device`]、無ければ [`compose_for_device`])
    pick: Option<String>,
    /// 確かめた枠 (10〜100。日報の覚えの確かめに載せる。古い画面は送らない)
    #[serde(default)]
    slot: Option<i64>,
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
struct ApproveByEmployeeBody {
    approver_employee_id: Uuid,
    updated_at: DateTime<Utc>,
    /// 端末ごとの記録の承認待ちを承認するときの、その端末 (一覧の `device_id`)。無ければ乗務員の記録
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
        .registration_count(tenant_id, employee_id, FORMAT_CHARA)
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
fn valid_device_id(s: &str) -> bool {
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

/// その端末で登録し直した乗務員の、一時的に外す印を消し、本を抜いた記録を元に戻す (Refs ippoan/alc-app#745)。
async fn clear_device_marks(
    state: &VeinState,
    tenant_id: Uuid,
    employee_id: Uuid,
    device_id: &str,
) -> Result<(), ApiError> {
    state
        .templates
        .clear_device_exclusion(tenant_id, employee_id, device_id)
        .await
        .map_err(|e| internal_error("vein clear_device_exclusion", e))?;
    state
        .templates
        .revert_active_record_trim(tenant_id, employee_id, device_id)
        .await
        .map_err(|e| internal_error("vein revert_active_record_trim", e))
}

/// 記録の検査: base64 として読めて、長さが 1〜[`MAX_MODULE_RECORD_BYTES`] バイト。
fn validate_module_record(record: &str) -> Result<(), ApiError> {
    validate_record(record, MAX_MODULE_RECORD_BYTES)
}

/// 記録の検査: base64 として読めて、長さが 1〜`max` バイト。
fn validate_record(record: &str, max: usize) -> Result<(), ApiError> {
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

/// 登録した記録に近い他の人 (警告用の `near`。見比べられなくても登録は止めないので、失敗は空にする)。
async fn near_of(state: &VeinState, tenant_id: Uuid, employee_id: Uuid, record: &str) -> Value {
    let others: Vec<(Uuid, String)> = state
        .templates
        .list(tenant_id, FORMAT_MODULE)
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|r| r.employee_id != employee_id)
        .map(|r| (r.employee_id, r.template))
        .collect();
    Value::Array(crate::auth_shots::near_others(record, &others))
}

/// 端末のモジュールの記録を base64 のまま預かる。検査は base64 として読めることと長さ (1〜[`MAX_MODULE_RECORD_BYTES`]
/// バイト) だけ。新規の登録 (その乗務員がまだ module の行を持たない) で [`MAX_MODULE_RECORDS`] 人を超えるなら 409。
async fn upsert_module_record(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(employee_id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<ModuleRecordBody>,
) -> Result<Json<Value>, ApiError> {
    let device_id = registered_device_id(&headers)?;
    validate_module_record(&body.record)?;
    record_consent(
        &state,
        tenant_id,
        employee_id,
        body.consent_version.as_deref(),
        device_id.as_deref(),
    )
    .await?;
    if let Some(device_id) = device_id.as_deref() {
        if let Some(outcome) =
            register_on_device(&state, tenant_id, employee_id, device_id, &body.record).await?
        {
            clear_device_marks(&state, tenant_id, employee_id, device_id).await?;
            let mut outcome = outcome;
            outcome["near"] = near_of(&state, tenant_id, employee_id, &body.record).await;
            return Ok(Json(outcome));
        }
    }
    let (registered, enrolled) = state
        .templates
        .registration_count(tenant_id, employee_id, FORMAT_MODULE)
        .await
        .map_err(|e| internal_error("vein module registration_count", e))?;
    if !enrolled && registered as usize >= MAX_MODULE_RECORDS {
        let message = format!("モジュールの記録が上限の {MAX_MODULE_RECORDS} 人に達しています");
        return Err((
            StatusCode::CONFLICT,
            Json(json!({ "error": "too_many_module_records", "message": message })),
        ));
    }
    let updated_at = state
        .templates
        .upsert(
            tenant_id,
            employee_id,
            &body.record,
            FORMAT_MODULE,
            device_id.as_deref(),
        )
        .await
        .map_err(|e| internal_error("vein upsert_module_record", e))?
        .ok_or_else(|| not_found("employee_not_found"))?;
    if let Some(device_id) = device_id.as_deref() {
        clear_device_marks(&state, tenant_id, employee_id, device_id).await?;
    }
    let near = near_of(&state, tenant_id, employee_id, &body.record).await;
    Ok(Json(
        json!({ "employee_id": employee_id, "updated_at": updated_at, "near": near }),
    ))
}

/// 承認済みの module の記録が在る乗務員の、端末での登録 (Refs ippoan/alc-app-s3#352、migration 210)。乗務員の記録
/// (vein_templates、1 人 1 件) には上書きせず、その端末の記録として預かる。自動で承認するのは次の両方のとき
/// ([`auto_approve_blocked`])。どちらかを欠けば、その端末の記録だけ承認待ちにする:
///
/// - 本人: 登録した記録の件のうち [`AUTO_APPROVE_MIN_MATCHES`] 件以上が、承認済みの記録 (乗務員の記録か、承認済みの
///   端末ごとの記録のどれか) と `chara_verify` で合う
/// - 他の人: 登録した記録の件が、他の人の承認済みの記録と合格の線 (`passes`) で 1 件も合わない ([`others_passing`])。
///   確かめられなかったときも承認待ちにする
///
/// 承認待ちにしたときは、応答の `auto_approve_blocked` に理由を返す (`too_few_matches` / `near_other` /
/// `others_check_failed`)。他の人の確かめは本人の側が届いたときだけ、登録 1 回につき 1 回。
///
/// 乗務員の記録を上書きすると全端末で承認待ちになり、端末の同期がモジュールの記録を消して指紋互換の部分を失う
/// (2026-11-06)。承認済みの記録が無い乗務員は `Ok(None)` (今までどおり乗務員の記録として承認待ちで登録する)
async fn register_on_device(
    state: &VeinState,
    tenant_id: Uuid,
    employee_id: Uuid,
    device_id: &str,
    record: &str,
) -> Result<Option<Value>, ApiError> {
    let bases = state
        .templates
        .list(tenant_id, FORMAT_MODULE)
        .await
        .map_err(|e| internal_error("vein register_on_device list", e))?;
    let Some(base) = bases.iter().find(|r| r.employee_id == employee_id) else {
        return Ok(None);
    };
    let devices = state
        .templates
        .list_device_records(tenant_id)
        .await
        .map_err(|e| internal_error("vein register_on_device list_device_records", e))?;
    let approved = approved_records(&base.template, devices.iter(), employee_id);
    let (matched, entries) =
        best_match(record, approved, crate::auth_shots::count_matching_entries);
    // 本人の側が届かなければ承認待ちと決まるので、他の人とは見比べない
    let others = if matched >= AUTO_APPROVE_MIN_MATCHES {
        others_passing(record, &bases, &devices, employee_id)
    } else {
        Ok(vec![])
    };
    let blocked = auto_approve_blocked(matched, &others);
    let approval = match blocked {
        None => DeviceApproval::AutoApproved,
        Some(_) => DeviceApproval::Pending,
    };
    let auto = approval == DeviceApproval::AutoApproved;
    // 照合の間に乗務員の記録が承認待ち・削除になった (書けなかった) なら None: 今までどおりの登録に任せる
    Ok(state
        .templates
        .upsert_device_record(tenant_id, employee_id, device_id, record, approval)
        .await
        .map_err(|e| internal_error("vein register_on_device upsert_device_record", e))?
        .map(|updated_at| {
            let mut out = json!({
                "employee_id": employee_id,
                "updated_at": updated_at,
                "device_record": true,
                "approved": auto,
                "auto_approved": auto,
                "matched": matched,
                "entries": entries,
            });
            if let Some(reason) = blocked {
                out["auto_approve_blocked"] = json!(reason);
            }
            match &others {
                Ok(people) if !people.is_empty() => {
                    let (count, most) = (people.len(), people[0].1);
                    // 文は先に組む (warn! が複数行になると、CI の計測で文字列の行が未実行に数えられる)
                    let why = format!("他の人 {count} 人に合う (最多 {most} 件)");
                    tracing::warn!("vein 自動承認を止めた: {why}");
                    out["others_people"] = json!(count);
                    out["others_matched"] = json!(most);
                }
                Ok(_) => {}
                Err(reason) => {
                    tracing::warn!("vein 自動承認を止めた: 他の人と見比べられない ({reason})");
                    out["others_error"] = json!(reason);
                }
            }
            out
        }))
}

/// 自動承認を止める理由。`None` なら自動で承認する。`matched` は本人の承認済みの記録と前の線
/// (`count_matching_entries`) で合った件の数、`others` は他の人との見比べ ([`others_passing`])。
/// 登録 ([`register_on_device`]) と点検 ([`approval_check`]) が同じ判定を使う。
fn auto_approve_blocked(
    matched: usize,
    others: &Result<Vec<(Uuid, usize)>, &'static str>,
) -> Option<&'static str> {
    match others {
        _ if matched < AUTO_APPROVE_MIN_MATCHES => Some("too_few_matches"),
        Err(_) => Some("others_check_failed"),
        Ok(people) if !people.is_empty() => Some("near_other"),
        Ok(_) => None,
    }
}

/// `record` の件が、他の人の承認済みの記録 (乗務員の記録 `bases` と端末ごとの記録 `devices` のうち `employee_id`
/// 以外) と合格の線で合った件の数 (人ごと)。確かめられなければ `Err` ([`crate::auth_shots::passing_others`])。
fn others_passing(
    record: &str,
    bases: &[VeinTemplateRow],
    devices: &[DeviceRecordRow],
    employee_id: Uuid,
) -> Result<Vec<(Uuid, usize)>, &'static str> {
    crate::auth_shots::passing_others(record, &others_of(bases, devices, employee_id))
}

/// 他の人の承認済みの記録 (乗務員の記録 `bases` と端末ごとの記録 `devices` のうち `employee_id` 以外)。
fn others_of(
    bases: &[VeinTemplateRow],
    devices: &[DeviceRecordRow],
    employee_id: Uuid,
) -> Vec<(Uuid, String)> {
    bases
        .iter()
        .map(|b| (b.employee_id, b.template.clone()))
        .chain(devices.iter().map(|d| (d.employee_id, d.record.clone())))
        .filter(|(id, _)| *id != employee_id)
        .collect()
}

/// 自動承認が見比べる相手: 乗務員の記録 `base` と、`devices` のうちその乗務員の端末ごとの記録。
/// 登録 ([`register_on_device`]) と点検 ([`approval_check`]) が同じ集め方を使う。
fn approved_records<'a>(
    base: &'a str,
    devices: impl Iterator<Item = &'a DeviceRecordRow>,
    employee_id: Uuid,
) -> impl Iterator<Item = &'a str> {
    std::iter::once(base).chain(
        devices
            .filter(move |d| d.employee_id == employee_id)
            .map(|d| d.record.as_str()),
    )
}

/// `record` の件が、相手 `approved` のどれかといちばん多く合った (合った件の数, 件の総数)。数え方は `count`
/// (自動承認は `count_matching_entries`、点検は加えて `count_passing_entries`)。比べられる相手が無ければ (0, 0)。
fn best_match<'a>(
    record: &str,
    approved: impl Iterator<Item = &'a str>,
    count: fn(&str, &str) -> Option<(usize, usize)>,
) -> (usize, usize) {
    approved
        .filter_map(|a| count(record, a))
        .max_by_key(|(m, _)| *m)
        .unwrap_or((0, 0))
}

/// 点検の 1 回で見る記録の数の上限。超えたら `more: true` と、続きの `next_since` を返す。
/// 1 件に、本人の記録との 2 通りの数え (前の線・今の線) と他の人との見比べがかかるので小さめにする。
pub const APPROVAL_CHECK_LIMIT: usize = 10;

/// 点検の `since` の既定 (今からこの時間だけ前)。
const APPROVAL_CHECK_DEFAULT_HOURS: i64 = 24;

#[derive(Deserialize)]
struct ApprovalCheckQuery {
    since: Option<DateTime<Utc>>,
}

/// 端末ごとの記録を、今の合格の線で点検する (開発者だけ。Refs ippoan/alc-app-s3#352)。
/// 自動承認 ([`register_on_device`]) の本人の側は `chara_verify` が通したかだけで数え、合格の条件 (`passes`) は他の人の側に使う。
/// 登録のときの数は保存していないので、`since` (既定は直近 24 時間) 以降に預かった記録ごとに数え直す。自動で承認
/// された記録だけでなく、承認待ちで止めた記録も載せる (止めた登録が見えないと、線が厳しすぎるのか正しく止めたのかを
/// 後から確かめられない)。絞るのも並べるのも預かった時刻 `updated_at` (承認待ちには `approved_at` が無い。承認では
/// `updated_at` は変わらないので、後から手で承認された記録も登録の時刻の位置に出る):
///
/// - `status`: `auto_approved` (自動承認) / `pending` (承認待ち) / `manual` (それ以外の承認済み = 運行管理者の承認と、
///   承認済みの本人が足した「この端末の指」)。`approved_at` は承認待ちなら null
/// - `verified`: 前の線 (`count_matching_entries` = 自動承認が今使っている数え方) で合った件の数と、件の総数
/// - `passes`: 参考。本人の側を今の合格の線 (`count_passing_entries`) で数えた件の数と、件の総数 (自動承認の判定には使わない)
/// - `others`: 同じ記録が、他の人の承認済みの記録と今の合格の線で合った件の数 (人ごと。合う人だけ)。
///   確かめられなかったときは空で、`others_error` に理由
/// - `auto_approve_now`: 今 登録し直したら自動で承認されるか ([`auto_approve_blocked`] = 登録と同じ判定:
///   `verified` が [`AUTO_APPROVE_MIN_MATCHES`] 件以上で、`others` が空)
/// - `auto_approve_blocked`: 承認待ちの行だけ。今の判定で止まる理由 (`too_few_matches` / `near_other` /
///   `others_check_failed`)。今の判定なら通る (`auto_approve_now` が true) ときは付けない
///
/// 相手は自動承認と同じ集め方 ([`approved_records`]) で、乗務員の記録と承認済みの端末ごとの記録。ただし今の DB の
/// 中身で数える: 点検する記録そのものと、それより後に預かった端末ごとの記録は外す。その後に登録し直された
/// 乗務員の記録・差し替えられた端末ごとの記録は、当時のものに戻せない。記録そのものは返さない。
async fn approval_check(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    headers: HeaderMap,
    Query(query): Query<ApprovalCheckQuery>,
) -> Result<Json<Value>, ApiError> {
    crate::auth_shots::require_developer(&headers)?;
    let since = query
        .since
        .unwrap_or_else(|| Utc::now() - chrono::Duration::hours(APPROVAL_CHECK_DEFAULT_HOURS));
    let mut rows = state
        .templates
        .list_device_records_since(tenant_id, since, APPROVAL_CHECK_LIMIT as i64 + 1)
        .await
        .map_err(|e| internal_error("vein approval_check list_device_records_since", e))?;
    let next_since = rows.get(APPROVAL_CHECK_LIMIT).map(|r| r.updated_at);
    rows.truncate(APPROVAL_CHECK_LIMIT);
    let bases = state
        .templates
        .list(tenant_id, FORMAT_MODULE)
        .await
        .map_err(|e| internal_error("vein approval_check list", e))?;
    let devices = state
        .templates
        .list_device_records(tenant_id)
        .await
        .map_err(|e| internal_error("vein approval_check list_device_records", e))?;
    let records: Vec<Value> = rows
        .iter()
        .map(|row| {
            let mut out = json!({
                "employee_id": row.employee_id,
                "device_id": row.device_id,
                "status": row.status(),
                "updated_at": row.updated_at,
                "approved_at": row.approved_at,
            });
            let others = others_passing(&row.record, &bases, &devices, row.employee_id);
            out["others"] = others
                .iter()
                .flatten()
                .map(|(id, matched)| json!({ "employee_id": id, "matched": matched }))
                .collect();
            if let Err(reason) = &others {
                out["others_error"] = json!(reason);
            }
            let Some(base) = bases.iter().find(|b| b.employee_id == row.employee_id) else {
                out["error"] = json!("no_approved_record");
                return out;
            };
            let approved: Vec<&str> = approved_records(
                &base.template,
                devices
                    .iter()
                    .filter(|d| d.device_id != row.device_id && d.updated_at < row.updated_at),
                row.employee_id,
            )
            .collect();
            let (verified, entries) = best_match(
                &row.record,
                approved.iter().copied(),
                crate::auth_shots::count_matching_entries,
            );
            let (passed, passed_entries) = best_match(
                &row.record,
                approved.iter().copied(),
                crate::auth_shots::count_passing_entries,
            );
            out["compared"] = json!(approved.len());
            out["verified"] = json!({ "matched": verified, "entries": entries });
            out["passes"] = json!({ "matched": passed, "entries": passed_entries });
            let blocked = auto_approve_blocked(verified, &others);
            out["auto_approve_now"] = json!(blocked.is_none());
            if let (None, Some(reason)) = (row.approved_at, blocked) {
                out["auto_approve_blocked"] = json!(reason);
            }
            out
        })
        .collect();
    let mut out = json!({
        "since": since,
        "min_matches": AUTO_APPROVE_MIN_MATCHES,
        "logic_version": crate::auth_shots::logic_version(),
        "records": records,
    });
    if next_since.is_some() {
        out["more"] = json!(true);
        out["next_since"] = json!(next_since);
    }
    Ok(Json(out))
}

/// 追加の端末で撮った記録を、端末ごとに 1 行預かる (同じ端末なら差し替え)。`X-Device-Id` 必須 (422 `device_id_required`)。
/// 検査は [`upsert_module_record`] と同じ。承認済みの module の行が無い乗務員には足せない (409 `no_approved_module_record`)。
/// vein_templates の承認には触らず、承認も要らない (足したらすぐ [`list_module_templates`] で端末向けに混ざる)。
async fn upsert_device_record(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(employee_id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<ModuleRecordBody>,
) -> Result<Json<Value>, ApiError> {
    let Some(device_id) = registered_device_id(&headers)? else {
        return Err(unprocessable(
            "device_id_required",
            "X-Device-Id (端末の token) が要ります",
        ));
    };
    validate_module_record(&body.record)?;
    let updated_at = state
        .templates
        .upsert_device_record(
            tenant_id,
            employee_id,
            &device_id,
            &body.record,
            DeviceApproval::Approved,
        )
        .await
        .map_err(|e| internal_error("vein upsert_device_record", e))?
        .ok_or_else(|| {
            (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": "no_approved_module_record",
                    "message": "承認済みの module の記録が在る乗務員だけ、端末の記録を足せます",
                })),
            )
        })?;
    clear_device_marks(&state, tenant_id, employee_id, &device_id).await?;
    let near = near_of(&state, tenant_id, employee_id, &body.record).await;
    Ok(Json(
        json!({ "employee_id": employee_id, "updated_at": updated_at, "near": near }),
    ))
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

/// 端末向けの記録の組み方のうち、混ぜる出どころ 1 つ (base64 の記録と、いつの記録か)。
struct MixSource<'a> {
    /// 撮った端末。元の行 (vein_templates) は登録した端末が分からないことがある。
    device_id: Option<&'a str>,
    /// 元の行 (vein_templates) か。端末ごとの記録 (vein_device_records) なら false。
    is_base: bool,
    record: &'a str,
    updated_at: DateTime<Utc>,
}

/// 元の行 `base` と、その乗務員の端末ごとの記録 `devices` から、端末 `requester` へ配る 1 件を組む
/// (Refs ippoan/alc-app#558)。
/// - 自分 = `requester` で撮った記録 (端末ごとの記録、無ければ元の行がその端末のもの)。
///   他 = 自分でない出どころのうち `requester` の端末でない最新 (`updated_at`) のもの。
/// - 自分と他が揃えば、自分の 3 件 + 他の 3 件に混ぜる (`updated_at` は 2 つの新しいほう)。
/// - 自分が無く端末ごとの記録が在れば、新しい順の 2 つを 3 件 + 3 件に混ぜる。
/// - 端末ごとの記録が無い・自分だけで他が無いときは `base` のまま。
/// - 読めない・混ぜられないときは warn を出して `base` のまま。
/// - ただし自分の端末ごとの記録が [`MAXREG`] 件揃っていれば、それ自体を混ぜずに返す (照合のたびに入れ替えた記録
///   [`rotate_device_record`] は、もう他の端末の件を含む。混ぜ直すと入れ替えた件を捨てる)。
fn compose_for_device(
    base: VeinTemplateRow,
    devices: &[&DeviceRecordRow],
    requester: &str,
) -> ModuleRecordItem {
    let mut sources = vec![MixSource {
        device_id: base.registered_device_id.as_deref(),
        is_base: true,
        record: &base.template,
        updated_at: base.updated_at,
    }];
    sources.extend(devices.iter().map(|d| MixSource {
        device_id: Some(d.device_id.as_str()),
        is_base: false,
        record: &d.record,
        updated_at: d.updated_at,
    }));
    // 新しい順 (同時刻は元の行が先。sort は安定)
    sources.sort_by_key(|s| std::cmp::Reverse(s.updated_at));
    let from_requester = |s: &MixSource| s.device_id == Some(requester);
    let mine = sources
        .iter()
        .position(|s| !s.is_base && from_requester(s))
        .or_else(|| sources.iter().position(|s| s.is_base && from_requester(s)));
    let pair = match mine {
        Some(m) => sources
            .iter()
            .position(|s| !from_requester(s))
            .map(|o| (m, o)),
        None => (!devices.is_empty()).then_some((0, 1)),
    };
    if let Some(m) = mine.filter(|&m| !sources[m].is_base) {
        if record_count(sources[m].record) == Some(MAXREG) {
            return ModuleRecordItem {
                employee_id: base.employee_id,
                record: sources[m].record.to_owned(),
                updated_at: sources[m].updated_at,
                registered_device_id: base.registered_device_id.clone(),
                composed: false,
                source: None,
                record_kind: None,
            };
        }
    }
    let Some((a, b)) = pair else {
        return base.into();
    };
    let updated_at = sources[a].updated_at.max(sources[b].updated_at);
    match mix_records(sources[a].record, sources[b].record) {
        Some(record) => ModuleRecordItem {
            employee_id: base.employee_id,
            record,
            updated_at,
            registered_device_id: base.registered_device_id,
            composed: true,
            source: None,
            record_kind: None,
        },
        None => {
            let employee_id = base.employee_id;
            tracing::warn!("vein module-templates: {employee_id} の記録を混ぜられず元のまま返す");
            base.into()
        }
    }
}

/// `pick=own` の 1 件 (Refs ippoan/alc-app-s3#352): 混ぜずに、`requester` で撮った記録 (端末ごとの記録、無ければ
/// 元の行がその端末のもの) を選ぶ。無ければ出どころのうち最新 (`updated_at`) のもの。
fn pick_for_device(
    base: VeinTemplateRow,
    devices: &[&DeviceRecordRow],
    requester: &str,
) -> ModuleRecordItem {
    let own = devices
        .iter()
        .filter(|d| d.device_id == requester)
        .max_by_key(|d| d.updated_at);
    // 自分が無ければ、元の行と端末ごとの記録のうち最新 (同時刻は元の行。[`compose_for_device`] の並べ方と同じ)
    let newest = devices
        .iter()
        .max_by_key(|d| d.updated_at)
        .filter(|d| d.updated_at > base.updated_at);
    let (chosen, source) = match own {
        Some(d) => (Some(d), "own"),
        None if base.registered_device_id.as_deref() == Some(requester) => (None, "own"),
        None => (newest, "other"),
    };
    let mut item: ModuleRecordItem = match chosen {
        Some(d) => ModuleRecordItem {
            employee_id: base.employee_id,
            record: d.record.clone(),
            updated_at: d.updated_at,
            registered_device_id: base.registered_device_id,
            composed: false,
            source: None,
            record_kind: None,
        },
        None => base.into(),
    };
    item.source = Some(source);
    item
}

/// base64 の記録 2 つから先頭 [`MIX_TAKE`] 件ずつを取り、混ぜた記録を base64 で返す。読めなければ `None`。
fn mix_records(a: &str, b: &str) -> Option<String> {
    let a = STANDARD.decode(a).ok()?;
    let b = STANDARD.decode(b).ok()?;
    let mixed = vein_match_search::mix_templates(&[(&a, MIX_TAKE), (&b, MIX_TAKE)]).ok()?;
    Some(STANDARD.encode(mixed))
}

#[derive(Debug, Deserialize)]
struct ModuleTemplatesQuery {
    /// `own` だけ受ける (混ぜずに 1 件を選ぶ。[`pick_for_device`])
    pick: Option<String>,
    /// この乗務員だけに絞る
    employee_id: Option<Uuid>,
}

/// 承認済みのモジュールの記録の一覧 (端末のモジュールへ書き戻す元)。`X-Device-Id` があれば、その端末向けに
/// [`compose_for_device`] で組む (`?pick=own` なら [`pick_for_device`] で選ぶ。端末ごとの記録は 1 回の問い合わせで
/// 全員分)。無ければ (管理者のログイン) 元の行のまま。`?employee_id=` はその 1 人に絞る (居なければ空の一覧)。
///
/// `X-Device-Id` があるとき、その端末で一時的に外している乗務員 (`POST /vein/device-exclusions`) の記録は返さない。
/// `?employee_id=` も付いていれば応答に `excluded` (その人をこの端末で外しているか) を、付いていなければ
/// `excluded_employee_ids` (この端末で外している生きている社員の一覧。端末の同期がモジュールの枠を消す元。承認待ちで
/// 一覧に出ない人と区別するため) を足す (Refs ippoan/alc-app#745)。
///
/// その端末で管理者が本を抜いた記録 (`POST /vein/record-trims`) が効いている乗務員には、それを混ぜ直さずに返す
/// (`record_kind: "trimmed"`)。`?employee_id=` 付きなら `trimmed` (その人の記録を抜いた記録にしているか)、無ければ
/// `trimmed_employee_ids` (その端末で抜いた記録にしている生きている社員の一覧) を足す。画面はこれで「指静脈を登録し直して
/// ください」を出す (照合は抜いた記録で通す)。
async fn list_module_templates(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Query(query): Query<ModuleTemplatesQuery>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let pick_own = parse_pick(query.pick.as_deref())?;
    let requester = registered_device_id(&headers)?;
    let mut rows = state
        .templates
        .list(tenant_id, FORMAT_MODULE)
        .await
        .map_err(|e| internal_error("vein list_module_templates", e))?;
    if let Some(employee_id) = query.employee_id {
        rows.retain(|r| r.employee_id == employee_id);
    }
    let Some(requester) = requester else {
        let templates: Vec<ModuleRecordItem> = rows.into_iter().map(Into::into).collect();
        return Ok(Json(json!({ "templates": templates })));
    };
    let excluded = state
        .templates
        .excluded_on_device(tenant_id, &requester)
        .await
        .map_err(|e| internal_error("vein excluded_on_device", e))?;
    rows.retain(|r| !excluded.contains(&r.employee_id));
    let trims = state
        .templates
        .record_trims_on_device(tenant_id, &requester)
        .await
        .map_err(|e| internal_error("vein record_trims_on_device", e))?;
    let devices = state
        .templates
        .list_device_records(tenant_id)
        .await
        .map_err(|e| internal_error("vein list_device_records", e))?;
    let templates: Vec<ModuleRecordItem> = rows
        .into_iter()
        .map(|base| {
            let own: Vec<&DeviceRecordRow> = devices
                .iter()
                .filter(|d| d.employee_id == base.employee_id)
                .collect();
            let trim = trims.iter().find(|t| t.employee_id == base.employee_id);
            serve_for_device(base, &own, &requester, pick_own, trim)
        })
        .collect();
    let mut out = json!({ "templates": templates });
    match query.employee_id {
        Some(employee_id) => {
            out["excluded"] = json!(excluded.contains(&employee_id));
            out["trimmed"] = json!(trims.iter().any(|t| t.employee_id == employee_id));
        }
        None => {
            out["excluded_employee_ids"] = json!(excluded);
            let trimmed: Vec<Uuid> = trims.iter().map(|t| t.employee_id).collect();
            out["trimmed_employee_ids"] = json!(trimmed);
        }
    }
    Ok(Json(out))
}

/// `pick` の値: 無し = 混ぜる、`own` = 混ぜずに選ぶ。他は 422 `invalid_pick`
pub(crate) fn parse_pick(pick: Option<&str>) -> Result<bool, ApiError> {
    match pick {
        None => Ok(false),
        Some("own") => Ok(true),
        Some(_) => Err(unprocessable(
            "invalid_pick",
            "pick は own だけ指定できます",
        )),
    }
}

/// 端末 `requester` へ配る 1 件 (`pick_own` なら [`pick_for_device`]、でなければ [`compose_for_device`])。
/// その端末で本を抜いた記録 `trim` が効いていれば、それを混ぜ直さずに返す (`record_kind: "trimmed"`。混ぜると
/// 抜いた本が戻る。Refs ippoan/alc-app#745)
pub(crate) fn serve_for_device(
    base: VeinTemplateRow,
    devices: &[&DeviceRecordRow],
    requester: &str,
    pick_own: bool,
    trim: Option<&RecordTrimRow>,
) -> ModuleRecordItem {
    if let Some(t) = trim {
        return ModuleRecordItem {
            employee_id: base.employee_id,
            record: t.trimmed_record.clone(),
            updated_at: t.created_at,
            registered_device_id: base.registered_device_id,
            composed: false,
            source: None,
            record_kind: Some("trimmed"),
        };
    }
    if pick_own {
        pick_for_device(base, devices, requester)
    } else {
        compose_for_device(base, devices, requester)
    }
}

/// 照合が通った端末の 1 本で、その端末へ配っている記録の一番古い 1 本を入れ替え、その端末の記録として預かる
///。記録の件は新しい順に並べる約束: 撮った 1 件を先頭に置き、配っている記録の
/// 先頭から [`MAXREG`] - 1 件を続ける (= 末尾の一番古い 1 件が落ちる。6 件に満たなければ落とさず増える)。
/// 通るたびに呼ばれ、その端末の記録はだんだんその端末で撮った件に入れ替わる。
/// `X-Device-Id` 必須 (422 `device_id_required`)。承認済みの module の行が無ければ 409 `no_approved_module_record`。
/// 撮った記録・配っている記録が読めなければ 422 `invalid_module_record`。返すのは組んだ記録と版。
/// `study_record` が在れば覚えから選ぶ経路 ([`crate::refine`]) だけを通り、`record` は省略してよい。
/// `record` も `study_record` も無ければ 400 `record_required` (Refs ippoan/alc-app#813)
async fn rotate_device_record(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(employee_id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<RotateBody>,
) -> Result<Json<Value>, ApiError> {
    let Some(requester) = registered_device_id(&headers)? else {
        return Err(unprocessable(
            "device_id_required",
            "X-Device-Id (端末の token) が要ります",
        ));
    };
    let pick_own = parse_pick(body.pick.as_deref())?;
    match &body.record {
        Some(record) => validate_module_record(record)?,
        None if body.study_record.is_none() => {
            return Err(bad_request(
                "record_required",
                "record か study_record のどちらかを送ってください",
            ))
        }
        None => {}
    }
    if let Some(study) = &body.study_record {
        validate_record(study, MAX_STUDY_RECORD_BYTES)?;
    }
    // 本を抜いた記録が効いている間は入れ替えない (配っている記録を組み直すと、端末へ返す記録に抜いた本が戻る)。
    // 配っている記録 (抜いた記録) をそのまま返す (Refs ippoan/alc-app#745)
    let trims = state
        .templates
        .record_trims_on_device(tenant_id, &requester)
        .await
        .map_err(|e| internal_error("vein rotate record_trims_on_device", e))?;
    if let Some(t) = trims.iter().find(|t| t.employee_id == employee_id) {
        return Ok(Json(json!({
            "employee_id": employee_id,
            "record": t.trimmed_record,
            "updated_at": t.created_at,
            "record_kind": "trimmed",
        })));
    }
    let no_record = || {
        (
            StatusCode::CONFLICT,
            Json(json!({
                "error": "no_approved_module_record",
                "message": "承認済みの module の記録が在る乗務員だけ、端末の記録を入れ替えられます",
            })),
        )
    };
    let bases = state
        .templates
        .list(tenant_id, FORMAT_MODULE)
        .await
        .map_err(|e| internal_error("vein rotate list", e))?;
    let base = bases
        .iter()
        .find(|r| r.employee_id == employee_id)
        .cloned()
        .ok_or_else(no_record)?;
    let devices = state
        .templates
        .list_device_records(tenant_id)
        .await
        .map_err(|e| internal_error("vein rotate list_device_records", e))?;
    let own: Vec<&DeviceRecordRow> = devices
        .iter()
        .filter(|d| d.employee_id == employee_id)
        .collect();
    let base_record = base.template.clone();
    let served = serve_for_device(base, &own, &requester, pick_own, None);
    if let Some(study) = body.study_record {
        let approved: Vec<&str> =
            approved_records(&base_record, devices.iter(), employee_id).collect();
        let others = others_of(&bases, &devices, employee_id);
        let refine = crate::refine::refine(&served.record, &study, &approved, &others)
            .ok_or_else(|| unprocessable("invalid_study_record", "覚え込みの記録が読めません"))?;
        // 送られてきた覚え込みの記録と、本人の件と選んだ件は、入れ替えたかに関わらず残す (Refs ippoan/alc-app#817)
        let rows = std::iter::once((HISTORY_STUDY, study))
            .chain(
                refine
                    .accepted
                    .iter()
                    .map(|a| (HISTORY_ACCEPTED, a.clone())),
            )
            .collect();
        state
            .templates
            .append_device_record_history(tenant_id, employee_id, &requester, rows)
            .await
            .map_err(|e| internal_error("vein rotate append_device_record_history", e))?;
        let (record, updated_at) = match refine.record {
            Some(record) => {
                let updated_at = state
                    .templates
                    .replace_device_record(
                        tenant_id,
                        employee_id,
                        &requester,
                        &served.record,
                        &record,
                    )
                    .await
                    .map_err(|e| internal_error("vein rotate replace_device_record", e))?
                    .ok_or_else(no_record)?;
                (record, updated_at)
            }
            // 良くならなければ入れ替えず、配っている記録をそのまま返す
            None => (served.record, served.updated_at),
        };
        return Ok(Json(json!({
            "employee_id": employee_id,
            "record": record,
            "updated_at": updated_at,
            "refine": {
                "learned": refine.learned,
                "accepted": refine.accepted.len(),
                "replaced": refine.replaced.into_iter().collect::<Vec<_>>(),
                "before_pairs": refine.before_pairs,
                "after_pairs": refine.after_pairs,
            },
        })));
    }
    // ここへ来るのは study_record が無いときだけで、record は在る (上の検査)
    let record = body
        .record
        .as_deref()
        .and_then(|fresh| rotate_records(fresh, &served.record))
        .ok_or_else(|| unprocessable("invalid_module_record", "記録を組み直せません"))?;
    // 入れ替える前に配っていた記録は、履歴に残してから入れ替える (消さない。Refs ippoan/alc-app#817)
    let updated_at = state
        .templates
        .replace_device_record(tenant_id, employee_id, &requester, &served.record, &record)
        .await
        .map_err(|e| internal_error("vein rotate replace_device_record", e))?
        .ok_or_else(no_record)?;
    Ok(Json(json!({
        "employee_id": employee_id,
        "record": record,
        "updated_at": updated_at,
    })))
}

/// 覚え込みの記録の覚えの各件が、本人の指か・他の誰かの指かを照らすだけの口 (書き換えない)。判定は rotate の
/// `study_record` と同じ ([`crate::refine::judge_entries`])。`X-Device-Id` 必須 (422 `device_id_required`)。
/// 承認済みの module の行が無ければ rotate と同じ 409 `no_approved_module_record`。記録が読めなければ 422
/// `invalid_study_record`。他の人と見比べられなければ 500 `others_unchecked`。返すのは件の番号・bool・社員 id と、
/// 件の要約 `digest` (件のバイトの FNV-1a 64bit。中身は復元できない) と本人の記録の本との s2 の最大 `owner_score`
/// (読める本が無ければ null) (特徴量は返さない)。
///
/// `keep: true` のときは、越えた件 (本人と合い、他の誰とも合わない件。rotate の `accepted` と同じ線) のうち、その端末の
/// 履歴 (`vein_device_record_history`、kind = accepted) に同じ件 (件のバイトで比べる) が無いものを、rotate と同じ形の
/// 1 件だけの記録で足す。そのうえで、その端末に配っている登録部と、その端末で越えた覚えの件 (同じ件を除いて新しい方から
/// 6 件、古い順) で組んだ記録を `kept_study` (base64、mode 0 = 層なし。件が無ければ null) と `kept` (件数) で返す
/// (共通の記録は変えない)。
/// 端末 token に返る範囲は `GET /vein/module-templates` と同じ (`pick` もそちらと同じ)。Refs ippoan/alc-app#817
async fn study_check(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(employee_id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<StudyCheckBody>,
) -> Result<Json<Value>, ApiError> {
    let Some(requester) = registered_device_id(&headers)? else {
        return Err(unprocessable(
            "device_id_required",
            "X-Device-Id (端末の token) が要ります",
        ));
    };
    validate_record(&body.study_record, MAX_STUDY_RECORD_BYTES)?;
    let bases = state
        .templates
        .list(tenant_id, FORMAT_MODULE)
        .await
        .map_err(|e| internal_error("vein study-check list", e))?;
    let base = bases
        .iter()
        .find(|r| r.employee_id == employee_id)
        .ok_or_else(|| {
            (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": "no_approved_module_record",
                    "message": "承認済みの module の記録が在る乗務員だけ、覚えを照らせます",
                })),
            )
        })?;
    let devices = state
        .templates
        .list_device_records(tenant_id)
        .await
        .map_err(|e| internal_error("vein study-check list_device_records", e))?;
    let approved: Vec<&str> =
        approved_records(&base.template, devices.iter(), employee_id).collect();
    let others = others_of(&bases, &devices, employee_id);
    let judged = crate::refine::judge_entries(&body.study_record, &approved, &others)
        .ok_or_else(|| unprocessable("invalid_study_record", "覚え込みの記録が読めません"))?;
    if !judged.others_checked {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({
                "error": "others_unchecked",
                "message": "他の乗務員の記録と見比べられませんでした",
            })),
        ));
    }
    let entries: Vec<Value> = judged
        .entries
        .iter()
        .map(|(j, _)| {
            json!({
                "index": j.index,
                "owner_pass": j.owner_pass,
                "others": j.others,
                "digest": j.digest,
                "owner_score": j.owner_score,
            })
        })
        .collect();
    let mut out = json!({
        "learned": judged.learned,
        "entries": entries,
    });
    let mut kept_count = None;
    if body.keep {
        let pick_own = parse_pick(body.pick.as_deref())?;
        // 端末に配っている記録 (GET /vein/module-templates と同じ組み方。本を抜いた記録が効いていればそれ)
        let trims = state
            .templates
            .record_trims_on_device(tenant_id, &requester)
            .await
            .map_err(|e| internal_error("vein study-check record_trims_on_device", e))?;
        let own: Vec<&DeviceRecordRow> = devices
            .iter()
            .filter(|d| d.employee_id == employee_id)
            .collect();
        let trim = trims.iter().find(|t| t.employee_id == employee_id);
        let served = serve_for_device(base.clone(), &own, &requester, pick_own, trim);
        let history = state
            .templates
            .list_device_record_history(
                tenant_id,
                employee_id,
                &requester,
                HISTORY_ACCEPTED,
                KEPT_HISTORY_LIMIT,
            )
            .await
            .map_err(|e| internal_error("vein study-check list_device_record_history", e))?;
        let kept = crate::refine::keep(&served.record, &judged, &history)
            .ok_or_else(|| unprocessable("invalid_module_record", "記録を組めません"))?;
        if !kept.append.is_empty() {
            let rows = kept
                .append
                .into_iter()
                .map(|r| (HISTORY_ACCEPTED, r))
                .collect();
            state
                .templates
                .append_device_record_history(tenant_id, employee_id, &requester, rows)
                .await
                .map_err(|e| internal_error("vein study-check append_device_record_history", e))?;
        }
        out["kept_study"] = json!(kept.study);
        out["kept"] = json!(kept.kept);
        kept_count = Some(kept.kept);
    }
    // 判定できたら 1 行残す (日報の覚えの確かめ)。書けなくても照合の後の手入れは止めない (ログは 1 行だけ)
    let event = study_check_event(&judged, &body, requester, employee_id, kept_count);
    if state
        .templates
        .insert_study_check_event(tenant_id, &event)
        .await
        .is_err()
    {
        tracing::error!("vein study-check event not saved");
    }
    Ok(Json(out))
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
    captured_at: DateTime<Utc>,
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

/// 端末が結果を受けるたびに送る照合 1 回の記録 (日報の分析用)。`X-Device-Id` 必須 (422 `device_id_required`)。
/// mode は `verify` / `identify`、result は `IDENTIFIED` / `NOMATCH` / `ERROR`、via は `FV` / `FP` だけ。整数は 0〜100000、
/// thresholds は 5 個まで、rule・error・firmware は 64 文字まで (超えたら 422 `invalid_match_event`)。乗務員の存在は確かめない。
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
        captured_at: body.captured_at,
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
    Ok((StatusCode::CREATED, Json(json!({}))))
}

/// study-check の判定 1 回の記録。learned = 件数、passed = 持ち主に合格して他の誰とも合わない件、owner_failed = 持ち主に
/// 合格しない件、others_matched = 他の人とも合う件、kept = 返した件数 (返さなければ `None`)。`slot` は 10〜100 だけ残す
fn study_check_event(
    judged: &crate::refine::StudyJudge,
    body: &StudyCheckBody,
    device_id: String,
    employee_id: Uuid,
    kept: Option<usize>,
) -> NewStudyCheckEvent {
    let count = |f: &dyn Fn(&crate::refine::EntryJudge) -> bool| {
        judged.entries.iter().filter(|(j, _)| f(j)).count() as i32
    };
    NewStudyCheckEvent {
        device_id,
        slot: body
            .slot
            .filter(|s| (10..=100).contains(s))
            .map(|s| s as i32),
        employee_id,
        keep: body.keep,
        learned: judged.learned as i32,
        passed: count(&|j| j.owner_pass && j.others.is_empty()),
        owner_failed: count(&|j| !j.owner_pass),
        others_matched: count(&|j| !j.others.is_empty()),
        kept: kept.map(|k| k as i32),
    }
}

/// 撮った記録 `fresh` の先頭 1 件 + 配っている記録 `served` の先頭 [`MAXREG`] - 1 件 (base64)。読めなければ `None`
fn rotate_records(fresh: &str, served: &str) -> Option<String> {
    let fresh = STANDARD.decode(fresh).ok()?;
    let served = STANDARD.decode(served).ok()?;
    let rotated = vein_match_search::mix_templates(&[(&fresh, 1), (&served, MAXREG - 1)]).ok()?;
    Some(STANDARD.encode(rotated))
}

/// base64 の記録の件数。読めなければ `None`
fn record_count(b64: &str) -> Option<usize> {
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

async fn approve_template(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(employee_id): Path<Uuid>,
    Json(body): Json<ApproveBody>,
) -> Result<StatusCode, ApiError> {
    let approved_by = require_admin(user)?;
    let approved = state
        .templates
        .approve(
            tenant_id,
            employee_id,
            approved_by,
            body.updated_at,
            body.device_id.as_deref(),
        )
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

/// 承認待ちのモジュールの記録の一覧 (端末の画面で承認する 1 人を選ぶ元)。管理者でなくてよい。
async fn list_pending_modules(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
) -> Result<Json<Value>, ApiError> {
    let templates = state
        .templates
        .list_pending_modules(tenant_id)
        .await
        .map_err(|e| internal_error("vein list_pending_modules", e))?;
    Ok(Json(json!({ "templates": templates })))
}

pub(crate) fn forbidden(code: &str, message: &str) -> ApiError {
    (
        StatusCode::FORBIDDEN,
        Json(json!({ "error": code, "message": message })),
    )
}

/// 運行管理者 (社員) による承認。端末の token で呼ばれ、利用者 (`AuthUser`) は見ない。承認者は端末の 1:N 照合で
/// 決まった社員で、ここでは承認者の役割 (manager か admin)・承認者自身の登録・自己承認でないことを検査する。
async fn approve_by_employee(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(employee_id): Path<Uuid>,
    Json(body): Json<ApproveByEmployeeBody>,
) -> Result<StatusCode, ApiError> {
    if body.approver_employee_id == employee_id {
        return Err(forbidden(
            "self_approval",
            "自分の登録は自分で承認できません",
        ));
    }
    let outcome = state
        .templates
        .approve_by_employee(
            tenant_id,
            employee_id,
            body.approver_employee_id,
            body.updated_at,
            body.device_id.as_deref(),
        )
        .await
        .map_err(|e| internal_error("vein approve_by_employee", e))?;
    match outcome {
        ApproveByEmployee::Approved => Ok(StatusCode::NO_CONTENT),
        ApproveByEmployee::ApproverNotManager => Err(forbidden(
            "approver_not_manager",
            "承認できるのは運行管理者だけです",
        )),
        ApproveByEmployee::ApproverNotEnrolled => Err(forbidden(
            "approver_not_enrolled",
            "承認者の指静脈が承認済みで登録されていません",
        )),
        ApproveByEmployee::Conflict => Err((
            StatusCode::CONFLICT,
            Json(json!({
                "error": "approve_conflict",
                "message": "承認待ちの登録が変わっています。一覧を読み直してください",
            })),
        )),
    }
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
/// メールで 1 通知らせる (保存はしない。Refs ippoan/alc-app#745 #813)。端末・管理者のどちらの token でも受ける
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
fn check_device_id(device_id: &str) -> Result<String, ApiError> {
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
fn unreadable_record() -> ApiError {
    unprocessable("unreadable_record", "記録を本に分けられません")
}

/// 本を抜く元: 乗務員 `employee_id` の、端末 `device_id` へ配る記録 (本を抜いた記録を除いた、元の組み方。`pick_own` は
/// 端末の組み方)。承認済みの module の記録の一覧も返す (相手の材料に使う)。記録が無ければ 404 `no_approved_module_record`。
async fn untrimmed_record(
    state: &VeinState,
    tenant_id: Uuid,
    employee_id: Uuid,
    device_id: &str,
    pick_own: bool,
) -> Result<(Vec<VeinTemplateRow>, ModuleRecordItem), ApiError> {
    let bases = state
        .templates
        .list(tenant_id, FORMAT_MODULE)
        .await
        .map_err(|e| internal_error("vein record_trims list", e))?;
    let base = bases
        .iter()
        .find(|b| b.employee_id == employee_id)
        .cloned()
        .ok_or_else(|| not_found("no_approved_module_record"))?;
    let devices = state
        .templates
        .list_device_records(tenant_id)
        .await
        .map_err(|e| internal_error("vein record_trims list_device_records", e))?;
    let own: Vec<&DeviceRecordRow> = devices
        .iter()
        .filter(|d| d.employee_id == employee_id)
        .collect();
    let served = serve_for_device(base, &own, device_id, pick_own, None);
    Ok((bases, served))
}

#[derive(Deserialize)]
struct TrimCandidatesQuery {
    /// 本を抜く乗務員 (B)
    employee_id: Uuid,
    /// 配る端末
    device_id: String,
    /// 重複した登録しようとした人 (A)。省略すると相手の材料は探さず、B の本ごとの「他の本との点数」だけを出す
    partner_id: Option<Uuid>,
    /// 端末の組み方 (`own` = [`pick_for_device`]。無ければ [`compose_for_device`])
    pick: Option<String>,
}

/// 本ごとの点数 (管理者だけ。Refs ippoan/alc-app#745)。B (`employee_id`) の、その端末へ配っている記録 (本を抜いた記録が
/// 効いていれば、その元の記録) を 1 本ずつに分け、本ごとに [`crate::auth_shots::entry_scores`] で「B の他の本との点数」と
/// 「A (`partner_id`) の材料との点数」を出す。A の材料は A の承認済みの module の記録 (`partner_source: "record"`)、
/// 無ければ重複の通知で撮った A の 1 本 (`"capture"`)、どちらも無ければ `null` (`partner` も null)。
/// `record_kind` は元の記録の組み方 (`composed` = 混ぜた / `own`・`other` = `pick=own` で選んだ / `stored` = 預かったまま)。
/// `partner_id` を省略したときは A の材料を探さず (`enrolling_capture` も呼ばない)、`partner_source` は `null`、各本の
/// `partner` は null・`suggested` は false になる (B の本どうしの点数 `self` だけで、似ていない本を管理者が選ぶ)。
/// B の記録が無ければ 404 `no_approved_module_record`、本に分けられなければ 422 `unreadable_record`、
/// A == B は 400 `same_employee` (`partner_id` を指定したときだけ)
async fn record_trim_candidates(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Query(query): Query<TrimCandidatesQuery>,
) -> Result<Json<Value>, ApiError> {
    require_admin(user)?;
    let pick_own = parse_pick(query.pick.as_deref())?;
    let device_id = check_device_id(&query.device_id)?;
    let (employee_id, partner_id) = (query.employee_id, query.partner_id);
    if partner_id == Some(employee_id) {
        return Err(bad_request(
            "same_employee",
            "本を抜く人と重複した相手が同じです",
        ));
    }
    let (bases, served) =
        untrimmed_record(&state, tenant_id, employee_id, &device_id, pick_own).await?;
    let active = state
        .templates
        .record_trims_on_device(tenant_id, &device_id)
        .await
        .map_err(|e| internal_error("vein record_trim_candidates record_trims_on_device", e))?
        .into_iter()
        .find(|t| t.employee_id == employee_id);
    let (partner_source, partner) = partner_material(
        &state,
        tenant_id,
        &bases,
        partner_id,
        employee_id,
        &device_id,
    )
    .await?;
    let templates = crate::auth_shots::entry_scores(&served.record, partner.as_deref())
        .ok_or_else(unreadable_record)?;
    let record_kind = match (served.composed, served.source) {
        (true, _) => "composed",
        (false, Some(source)) => source,
        (false, None) => "stored",
    };
    let active_trim = active.map(
        |t| json!({ "id": t.id, "removed_indexes": t.removed_indexes, "created_at": t.created_at }),
    );
    Ok(Json(json!({
        "employee_id": employee_id,
        "device_id": device_id,
        "record_kind": record_kind,
        "templates": templates,
        "partner_source": partner_source,
        "active_trim": active_trim,
    })))
}

/// 重複の相手 A (`partner_id`) の材料: A の承認済みの module の記録 (`"record"`)、無ければ重複の通知で撮った A の 1 本
/// (`"capture"`、端末 `device_id` の行を先に)、どちらも無ければ `(None, None)`。`partner_id` が無ければ探さない。
async fn partner_material(
    state: &VeinState,
    tenant_id: Uuid,
    bases: &[VeinTemplateRow],
    partner_id: Option<Uuid>,
    employee_id: Uuid,
    device_id: &str,
) -> Result<(Option<&'static str>, Option<String>), ApiError> {
    Ok(match partner_id {
        None => (None, None),
        Some(partner_id) => match bases.iter().find(|b| b.employee_id == partner_id) {
            Some(b) => (Some("record"), Some(b.template.clone())),
            None => {
                let capture = state
                    .templates
                    .enrolling_capture(tenant_id, partner_id, employee_id, device_id)
                    .await
                    .map_err(|e| internal_error("vein enrolling_capture", e))?;
                (capture.is_some().then_some("capture"), capture)
            }
        },
    })
}

/// `record` から位置 `remove` の本を抜き、残りの本で組み直す (base64 と、抜いた位置の昇順)。位置が無い・記録の本の数を
/// 超える位置は 422 `invalid_remove_indexes`、全部を抜くのは 400 `cannot_remove_all`。
///
/// 組み直した記録は [`matcher::enroll_template`] (`FV_CreateVeinTemp` 相当) で作るので静脈の本だけを持ち、モジュールの
/// 記録が持っていた指紋互換 (native) の部分を失う。本数の少ない記録をモジュールが照合に使えるかは実機で未確認
/// (運用で確かめる: A の登録し直しが通るか)。ここでは止めない
fn trim_record(record: &str, remove: &[usize]) -> Result<(String, Vec<i32>), ApiError> {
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

/// 基の記録を読む (管理者の口の共通): 承認済みの module の行が無ければ 404 `no_approved_module_record`。
async fn base_record_of(
    state: &VeinState,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> Result<BaseRecord, ApiError> {
    state
        .templates
        .base_record(tenant_id, employee_id)
        .await
        .map_err(|e| internal_error("vein base_record", e))?
        .ok_or_else(|| not_found("no_approved_module_record"))
}

/// 抜いた跡の応答の形 (記録そのものは返さない)。
fn base_trim_json(t: &BaseTrimInfo) -> Value {
    json!({
        "removed_indexes": t.removed_indexes,
        "trimmed_at": t.trimmed_at,
        "trimmed_by_user_id": t.trimmed_by_user_id,
    })
}

#[derive(Deserialize)]
struct BaseTrimCandidatesQuery {
    /// 重複した登録しようとした人 (A)。省略すると相手の材料は探さない ([`record_trim_candidates`] と同じ)
    partner_id: Option<Uuid>,
}

/// 基の記録の本ごとの点数 (管理者だけ。Refs ippoan/alc-app#745)。基の記録は端末に依らない (端末ごとの `pick`・`device_id` は
/// 要らない)。本を抜いていれば、退避してある元の記録の本を並べる (位置は元の記録の中での順で、抜いた本は `base_trim` の
/// `removed_indexes`)。点数の出し方は [`record_trim_candidates`] と同じ。`record_kind` は `"base"`。
/// 基が無ければ 404 `no_approved_module_record`、本に分けられなければ 422 `unreadable_record`、
/// A == B は 400 `same_employee` (`partner_id` を指定したときだけ)
async fn base_trim_candidates(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(employee_id): Path<Uuid>,
    Query(query): Query<BaseTrimCandidatesQuery>,
) -> Result<Json<Value>, ApiError> {
    require_admin(user)?;
    let partner_id = query.partner_id;
    if partner_id == Some(employee_id) {
        return Err(bad_request(
            "same_employee",
            "本を抜く人と重複した相手が同じです",
        ));
    }
    let base = base_record_of(&state, tenant_id, employee_id).await?;
    let bases = state
        .templates
        .list(tenant_id, FORMAT_MODULE)
        .await
        .map_err(|e| internal_error("vein base_trim_candidates list", e))?;
    let (partner_source, partner) =
        partner_material(&state, tenant_id, &bases, partner_id, employee_id, "").await?;
    let source = base.original_record.as_deref().unwrap_or(&base.template);
    let templates = crate::auth_shots::entry_scores(source, partner.as_deref())
        .ok_or_else(unreadable_record)?;
    Ok(Json(json!({
        "employee_id": employee_id,
        "record_kind": "base",
        "templates": templates,
        "partner_source": partner_source,
        "base_trim": base.trim.as_ref().map(base_trim_json),
    })))
}

#[derive(Deserialize)]
struct BaseTrimBody {
    /// 抜く本の位置 (0 始まり。`GET /vein/templates/{employee_id}/base-trim` の `index`。最大 [`BASE_TRIM_MAX_REMOVED`] 本)
    removed_indexes: Vec<usize>,
}

/// 基の記録から本を抜く (管理者だけ。Refs ippoan/alc-app#745)。基の記録を、`removed_indexes` の本を抜いて組み直した記録
/// ([`trim_record`]) に書き換え、元の記録は退避する。既に抜いていれば、退避してある元の記録から組み直す (二重に抜かず、
/// 抜く本は元の記録の中での位置で選び直す)。基を読むので全端末に効き、端末の同期が書き直すよう `updated_at` を進める。
/// 抜いた本が [`BASE_TRIM_MAX_REMOVED`] 本を超える・残りが [`BASE_TRIM_MIN_KEPT`] 本に満たなければ 422
/// (`too_many_removed` / `too_few_remaining`)。基が無ければ 404 `no_approved_module_record`。読んだ後に登録し直された・
/// 他で抜かれたなら 409 `base_changed`。端末ごとの本を抜いた記録 (`POST /vein/record-trims`) が効いている端末ではそちらが優先。
/// 200 `{"employee_id", "removed_indexes", "base_trimmed_at", "updated_at"}`
async fn create_base_trim(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(employee_id): Path<Uuid>,
    Json(body): Json<BaseTrimBody>,
) -> Result<Json<Value>, ApiError> {
    let trimmed_by = require_admin(user)?;
    let base = base_record_of(&state, tenant_id, employee_id).await?;
    let source = base.original_record.as_deref().unwrap_or(&base.template);
    let (trimmed, removed) = trim_record(source, &body.removed_indexes)?;
    if removed.len() > BASE_TRIM_MAX_REMOVED {
        return Err(unprocessable(
            "too_many_removed",
            "一度に抜けるのは 2 本までです",
        ));
    }
    if record_count(&trimmed).is_none_or(|n| n < BASE_TRIM_MIN_KEPT) {
        return Err(unprocessable(
            "too_few_remaining",
            "残りが 4 本以上になるように抜いてください",
        ));
    }
    let (updated_at, trimmed_at) = state
        .templates
        .base_trim(
            tenant_id,
            employee_id,
            base.updated_at,
            &trimmed,
            &removed,
            trimmed_by,
        )
        .await
        .map_err(|e| internal_error("vein base_trim", e))?
        .ok_or_else(|| {
            (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": "base_changed",
                    "message": "基の記録が変わっています。読み直してください",
                })),
            )
        })?;
    Ok(Json(json!({
        "employee_id": employee_id,
        "removed_indexes": removed,
        "base_trimmed_at": trimmed_at,
        "updated_at": updated_at,
    })))
}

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

/// 端末 1 台に配っている記録の見え方 (`GET /vein/templates/{employee_id}/served-devices` の 1 件)。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct ServedDevice {
    device_id: String,
    /// `base` (基の記録のまま) / `composed` (混ぜた記録) / `own` (端末ごとの記録) / `other` (`pick=own` で他の端末の記録) /
    /// `trimmed` (端末ごとに本を抜いた記録) / `excluded` (この端末で一時的に外していて何も配らない)
    record_kind: &'static str,
    /// 配っている記録の件数 (本。読めなければ・配らなければ null)
    record_count: Option<usize>,
    /// 配っている記録の版 (配らなければ null)
    updated_at: Option<DateTime<Utc>>,
    record_hash: Option<String>,
    /// 配っている記録から外してある本の位置 (0 始まり、元の記録の中での順。外していなければ空)
    removed_indexes: Vec<i32>,
    /// 基の記録から本を抜いていれば、それがこの端末の記録に効いているか。抜いていなければ null
    base_trim: Option<ServedBaseTrim>,
    sync: ServedSync,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct ServedBaseTrim {
    removed_indexes: Vec<i32>,
    /// 効いている = 端末へ基の記録 (抜いた後) をそのまま配っている。`excluded` は配らないので null
    effective: Option<bool>,
    /// 効いていない理由: `device_trim` (端末ごとの印が優先) / `device_record` (端末ごとの記録を混ぜて・選んで配っている)
    #[serde(skip_serializing_if = "Option::is_none")]
    overridden_by: Option<&'static str>,
}

/// 端末が最後に書いた報告と、配っている版との比べ。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct ServedSync {
    /// `synced` (配っている記録と hash が同じ) / `stale` (報告はあるが hash が違う = 古い版か別の記録) / `none` (報告なし、
    /// または記録を配っていない)
    state: &'static str,
    slot: Option<i32>,
    record_hash: Option<String>,
    record_updated_at: Option<DateTime<Utc>>,
    written_at: Option<DateTime<Utc>>,
    reported_at: Option<DateTime<Utc>>,
}

/// [`served_device`] へ渡す、1 人の乗務員についての材料 (端末によらない分)。
struct ServedBasis<'a> {
    base: &'a VeinTemplateRow,
    base_trim: Option<&'a BaseTrimInfo>,
    /// この乗務員の端末ごとの記録 (全端末分)
    own: &'a [&'a DeviceRecordRow],
    pick_own: bool,
}

/// 端末 `device_id` へ配っている記録を [`serve_for_device`] と同じ規則で組み、見え方にする。
/// `trim` = その端末の本を抜いた記録、`excluded` = その端末で一時的に外している、`report` = その端末の最後の報告。
fn served_device(
    basis: &ServedBasis<'_>,
    device_id: &str,
    trim: Option<&RecordTrimRow>,
    excluded: bool,
    report: Option<&SyncReportRow>,
) -> ServedDevice {
    let ServedBasis {
        base,
        base_trim,
        own,
        pick_own,
    } = *basis;
    let served =
        (!excluded).then(|| serve_for_device(base.clone(), own, device_id, pick_own, trim));
    let record_kind = match &served {
        None => "excluded",
        Some(s) if s.record_kind == Some("trimmed") => "trimmed",
        Some(s) if s.composed => "composed",
        Some(s) if s.record == base.template => "base",
        Some(s) if s.source == Some("other") => "other",
        Some(_) => "own",
    };
    let removed_indexes = match (record_kind, trim, base_trim) {
        ("trimmed", Some(t), _) => t.removed_indexes.clone(),
        ("base", _, Some(b)) => b.removed_indexes.clone(),
        _ => Vec::new(),
    };
    let hash = served.as_ref().map(|s| record_hash(&s.record));
    let state = match (report, &hash) {
        (Some(r), Some(h)) if &r.record_hash == h => "synced",
        (Some(_), Some(_)) => "stale",
        _ => "none",
    };
    ServedDevice {
        device_id: device_id.to_owned(),
        record_kind,
        record_count: served.as_ref().and_then(|s| record_count(&s.record)),
        updated_at: served.as_ref().map(|s| s.updated_at),
        record_hash: hash,
        removed_indexes,
        base_trim: base_trim.map(|b| ServedBaseTrim {
            removed_indexes: b.removed_indexes.clone(),
            effective: match record_kind {
                "excluded" => None,
                k => Some(k == "base"),
            },
            overridden_by: match record_kind {
                "trimmed" => Some("device_trim"),
                "composed" | "own" | "other" => Some("device_record"),
                _ => None,
            },
        }),
        sync: ServedSync {
            state,
            slot: report.map(|r| r.slot),
            record_hash: report.map(|r| r.record_hash.clone()),
            record_updated_at: report.map(|r| r.record_updated_at),
            written_at: report.map(|r| r.written_at),
            reported_at: report.map(|r| r.reported_at),
        },
    }
}

#[derive(Deserialize)]
struct ServedDevicesQuery {
    /// 端末の一覧 (カンマ区切り。画面が端末の一覧から渡す)。サーバーが知っている端末 (登録した端末・端末ごとの記録・印・報告)
    /// には足される。形が不正な id は 422 `invalid_device_id`
    device_ids: Option<String>,
    /// `own` = 端末が `pick=own` で取る設定 ([`pick_for_device`] の規則で見る)。省略は混ぜる
    pick: Option<String>,
}

/// 乗務員 1 人の記録を各端末へ何として配っているかと、端末が最後に書いた版 (管理者だけ。Refs ippoan/alc-app#745)。
/// 端末ごとに [`serve_for_device`] を試して、配る種類・件数・版・基の外しが効いているかを返し、端末の報告
/// (`POST /vein/device-sync-reports`) と突き合わせる。記録そのものは返さない。基が無ければ 404 `no_approved_module_record`
async fn served_devices(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(employee_id): Path<Uuid>,
    Query(query): Query<ServedDevicesQuery>,
) -> Result<Json<Value>, ApiError> {
    require_admin(user)?;
    let pick_own = parse_pick(query.pick.as_deref())?;
    let base = state
        .templates
        .list(tenant_id, FORMAT_MODULE)
        .await
        .map_err(|e| internal_error("vein served_devices list", e))?
        .into_iter()
        .find(|r| r.employee_id == employee_id)
        .ok_or_else(|| not_found("no_approved_module_record"))?;
    let base_trim = state
        .templates
        .base_record(tenant_id, employee_id)
        .await
        .map_err(|e| internal_error("vein served_devices base_record", e))?
        .and_then(|b| b.trim);
    let devices: Vec<DeviceRecordRow> = state
        .templates
        .list_device_records(tenant_id)
        .await
        .map_err(|e| internal_error("vein served_devices list_device_records", e))?
        .into_iter()
        .filter(|d| d.employee_id == employee_id)
        .collect();
    let trims = state
        .templates
        .record_trims_of_employee(tenant_id, employee_id)
        .await
        .map_err(|e| internal_error("vein served_devices record_trims", e))?;
    let exclusions = state
        .templates
        .list_device_exclusions(tenant_id)
        .await
        .map_err(|e| internal_error("vein served_devices exclusions", e))?;
    let reports = state
        .templates
        .sync_reports_of_employee(tenant_id, employee_id)
        .await
        .map_err(|e| internal_error("vein served_devices sync_reports", e))?;
    let mut ids: std::collections::BTreeSet<String> = base
        .registered_device_id
        .iter()
        .cloned()
        .chain(devices.iter().map(|d| d.device_id.clone()))
        .chain(trims.iter().map(|t| t.device_id.clone()))
        .chain(
            exclusions
                .iter()
                .filter(|x| x.employee_id == employee_id)
                .map(|x| x.device_id.clone()),
        )
        .chain(reports.iter().map(|r| r.device_id.clone()))
        .collect();
    for raw in query.device_ids.as_deref().unwrap_or("").split(',') {
        if raw.is_empty() {
            continue;
        }
        if !valid_device_id(raw) {
            return Err(unprocessable(
                "invalid_device_id",
                "device_ids は 1〜64 文字の英数字と : _ - だけをカンマで区切って送ってください",
            ));
        }
        ids.insert(normalize_device_id(raw));
    }
    let own: Vec<&DeviceRecordRow> = devices.iter().collect();
    let basis = ServedBasis {
        base: &base,
        base_trim: base_trim.as_ref(),
        own: &own,
        pick_own,
    };
    let served: Vec<ServedDevice> = ids
        .iter()
        .map(|id| {
            served_device(
                &basis,
                id,
                trims.iter().find(|t| &t.device_id == id),
                exclusions
                    .iter()
                    .any(|x| x.employee_id == employee_id && &x.device_id == id),
                reports.iter().find(|r| &r.device_id == id),
            )
        })
        .collect();
    Ok(Json(json!({
        "employee_id": employee_id,
        "base": {
            "updated_at": base.updated_at,
            "record_count": record_count(&base.template),
            "record_hash": record_hash(&base.template),
            "base_trim": base_trim.as_ref().map(base_trim_json),
        },
        "devices": served,
    })))
}

/// 基の記録を、退避した元の記録に戻す (管理者だけ。)204、抜いていなければ 404 `base_trim_not_found`
async fn revert_base_trim(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(employee_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_admin(user)?;
    state
        .templates
        .base_trim_revert(tenant_id, employee_id)
        .await
        .map_err(|e| internal_error("vein base_trim_revert", e))?
        .map(|_| StatusCode::NO_CONTENT)
        .ok_or_else(|| not_found("base_trim_not_found"))
}

/// 応答に出す「本を抜いた記録」の行 (記録そのものは返さない)。
fn trim_json(t: &RecordTrimRow) -> Value {
    json!({
        "id": t.id,
        "employee_id": t.employee_id,
        "device_id": t.device_id,
        "removed_indexes": t.removed_indexes,
        "created_at": t.created_at,
        "created_by_user_id": t.created_by_user_id,
    })
}

#[derive(Deserialize)]
struct TrimBody {
    employee_id: Uuid,
    device_id: String,
    /// 抜く本の位置 (0 始まり。`GET /vein/record-trims/candidates` の `index`)
    remove_indexes: Vec<usize>,
    /// 候補を出したときと同じ組み方 (`own` か無し)
    #[serde(default)]
    pick: Option<String>,
}

/// 本を抜く (管理者だけ。Refs ippoan/alc-app#745)。B の、その端末へ配っている元の記録 ([`untrimmed_record`]) から
/// `remove_indexes` の本を抜いて組み直し ([`trim_record`])、その端末で効いている行があれば元に戻してから新しい行を入れる。
/// 以後その端末へはそれを混ぜ直さずに配る。B の記録が無ければ 404 `no_approved_module_record`、生きている社員が居なければ
/// 404 `employee_not_found`。200 `{"id", "employee_id", "device_id", "removed_indexes", "created_at", "created_by_user_id"}`
async fn create_record_trim(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Json(body): Json<TrimBody>,
) -> Result<Json<Value>, ApiError> {
    let created_by = require_admin(user)?;
    let pick_own = parse_pick(body.pick.as_deref())?;
    let device_id = check_device_id(&body.device_id)?;
    let (_, served) =
        untrimmed_record(&state, tenant_id, body.employee_id, &device_id, pick_own).await?;
    let (trimmed, removed) = trim_record(&served.record, &body.remove_indexes)?;
    let row = state
        .templates
        .create_record_trim(
            tenant_id,
            body.employee_id,
            &device_id,
            &removed,
            &trimmed,
            created_by,
        )
        .await
        .map_err(|e| internal_error("vein create_record_trim", e))?
        .ok_or_else(|| not_found("employee_not_found"))?;
    Ok(Json(trim_json(&row)))
}

/// 本を抜いた記録を元に戻す (管理者だけ)。204、無いか もう戻したなら 404 `record_trim_not_found`
async fn revert_record_trim(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_admin(user)?;
    let reverted = state
        .templates
        .revert_record_trim(tenant_id, id)
        .await
        .map_err(|e| internal_error("vein revert_record_trim", e))?;
    if reverted {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(not_found("record_trim_not_found"))
    }
}

/// 効いている「本を抜いた記録」の一覧 (管理者だけ。新しい順。乗務員の氏名つき、記録は返さない)。200 `{"trims": [...]}`
async fn list_record_trims(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
) -> Result<Json<Value>, ApiError> {
    require_admin(user)?;
    let trims = state
        .templates
        .list_record_trims(tenant_id)
        .await
        .map_err(|e| internal_error("vein list_record_trims", e))?;
    Ok(Json(json!({ "trims": trims })))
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
