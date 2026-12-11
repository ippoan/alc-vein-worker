//! 端末ごとの「何時に誰が指静脈で認証したか」の一覧 (タイムカードの形)。
//!
//! 新しく記録は取らない。端末が認証のたびに送る認証ログ (`vein_auth_shots`。90 日で消える) を、日本時間の 1 日ぶん
//! 古い順に、乗務員の名前と端末の名前を添えて返す。撮影そのもの・判定の中身は返さない。
//!
//! - `GET /vein/auth-log?day=YYYY-MM-DD&device_id=` — 管理者 (`AuthUser` の role = admin。alc-app の管理画面) か
//!   開発者 (`X-User-Developer: 1`。MCP)。`day` を省くと今日 (日本時間)。今日より後と読めない日付は 400 `bad_day`。
//!   `device_id` を省くと全端末。形の違う `device_id` は 400 `bad_device_id`。
//!   200 `{"day", "device_id", "entries": [{at, device_id, device_name, employee_id, employee_name, module_result}], "more"}`。
//!   1 日 [`AUTH_LOG_MAX`] 件を超えたら先頭から [`AUTH_LOG_MAX`] 件と `more: true`。

use alc_core_wasm::api_error::{internal_error, ApiError};
use alc_core_wasm::{AuthUser, TenantId};
use axum::{
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    routing::get,
    Extension, Json, Router,
};
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::auth_shots::require_developer;
use crate::report::{day_range, device_name, today};
use crate::routes::{normalize_device_id, require_admin, valid_device_id};
use crate::VeinState;

/// 1 回に返す件数の上限 (1 日の全端末ぶん)
pub const AUTH_LOG_MAX: usize = 1000;

/// 認証 1 回。`at` はサーバーが受け取った時刻 (端末の時計は狂うことがあるので使わない)
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AuthLogEntry {
    pub at: DateTime<Utc>,
    pub device_id: String,
    /// 画面と読み上げ用の端末の名前 (auth-worker の端末名。引けなければ id の先頭)。DB からは空で返り、口で埋める
    pub device_name: String,
    pub employee_id: Uuid,
    /// 乗務員の名前 (名簿に無ければ None)
    pub employee_name: Option<String>,
    /// モジュールの判定 (`IDENTIFIED` / `NOMATCH` など、端末が送った語のまま)
    pub module_result: String,
}

#[derive(Debug, Default, Deserialize)]
struct LogQuery {
    day: Option<String>,
    device_id: Option<String>,
}

pub fn router() -> Router<VeinState> {
    Router::new().route("/vein/auth-log", get(list_auth_log))
}

/// 一覧の日付。`raw` が無ければ今日 (日本時間)、あれば `YYYY-MM-DD` として読み、今日までを受ける。
/// 読めない・今日より後は 400 `bad_day`
fn log_day(raw: Option<&str>, now: DateTime<Utc>) -> Result<NaiveDate, ApiError> {
    let today = today(now);
    let Some(raw) = raw else {
        return Ok(today);
    };
    NaiveDate::parse_from_str(raw, "%Y-%m-%d")
        .ok()
        .filter(|d| *d <= today)
        .ok_or_else(|| error("bad_day"))
}

/// 絞り込む端末。空・無しは全端末。形が違えば 400 `bad_device_id`。保存の形 ([`normalize_device_id`]) にそろえる
fn log_device(raw: Option<String>) -> Result<Option<String>, ApiError> {
    match raw.filter(|s| !s.is_empty()) {
        None => Ok(None),
        Some(s) if valid_device_id(&s) => Ok(Some(normalize_device_id(&s))),
        Some(_) => Err(error("bad_device_id")),
    }
}

fn error(word: &'static str) -> ApiError {
    (StatusCode::BAD_REQUEST, Json(json!({ "error": word })))
}

async fn list_auth_log(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    headers: HeaderMap,
    user: Option<Extension<AuthUser>>,
    Query(query): Query<LogQuery>,
) -> Result<Json<Value>, ApiError> {
    if require_developer(&headers).is_err() {
        require_admin(user)?;
    }
    let day = log_day(query.day.as_deref(), Utc::now())?;
    let device_id = log_device(query.device_id)?;
    let (from, to) = day_range(day);
    let mut entries = state
        .templates
        .list_auth_log(
            tenant_id,
            from,
            to,
            device_id.clone(),
            AUTH_LOG_MAX as i64 + 1,
        )
        .await
        .map_err(|e| internal_error("vein list_auth_log", e))?;
    let more = entries.len() > AUTH_LOG_MAX;
    entries.truncate(AUTH_LOG_MAX);
    let labels = match (&state.labels, entries.is_empty()) {
        (Some(labels), false) => labels.labels(tenant_id).await,
        _ => None,
    };
    for e in &mut entries {
        e.device_name = device_name(&e.device_id, labels.as_ref());
    }
    Ok(Json(json!({
        "day": day.to_string(),
        "device_id": device_id,
        "entries": entries,
        "more": more,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    #[test]
    fn log_day_defaults_to_today_and_takes_today_and_past_days() {
        // 日本時間の 11/10 7:00
        let now = at("2026-11-09T22:00:00Z");
        assert_eq!(log_day(None, now).unwrap().to_string(), "2026-11-10");
        for ok in ["2026-11-10", "2026-11-09", "2026-01-01"] {
            assert_eq!(log_day(Some(ok), now).unwrap().to_string(), ok);
        }
        for raw in ["2026-11-11", "today", "2026-13-01", ""] {
            let (status, Json(v)) = log_day(Some(raw), now).unwrap_err();
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(v["error"], "bad_day");
        }
    }

    #[test]
    fn log_device_accepts_only_device_id_shapes() {
        assert_eq!(log_device(None).unwrap(), None);
        assert_eq!(log_device(Some(String::new())).unwrap(), None);
        assert_eq!(
            log_device(Some("kiosk-1".into())).unwrap().as_deref(),
            Some("kiosk-1")
        );
        assert_eq!(
            log_device(Some("alarm-0a1b".into())).unwrap().as_deref(),
            Some("alarm:0a1b")
        );
        for bad in ["a b", "x/y", &"a".repeat(65)] {
            let (status, Json(v)) = log_device(Some(bad.to_string())).unwrap_err();
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(v["error"], "bad_device_id");
        }
    }
}
