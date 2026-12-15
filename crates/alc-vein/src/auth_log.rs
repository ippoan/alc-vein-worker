//! 端末ごとの「何時に誰が指静脈で認証・登録したか」の一覧 (タイムカードの形)。
//!
//! 新しく記録は取らない。端末が照合 1 回ごとに送る記録 (`vein_match_events`。撮影の無い回・指紋互換の層で通した回も
//! 届く) と、登録が終わった端末が送る登録の結果 (`vein_enroll_reports`) と、顔認証の照合・登録の結果
//! (`face_auth_events`。[`crate::face_events`]) を 1 本にし、日本時間の 1 日ぶん古い順に、
//! 乗務員の名前と端末の名前を添えて返す (どちらも 90 日で消える)。撮影そのもの・判定の中身は返さない。
//!
//! - `GET /vein/auth-log?day=YYYY-MM-DD&device_id=` — 管理者 (`AuthUser` の role = admin。alc-app の管理画面) か
//!   開発者 (`X-User-Developer: 1`。MCP) か端末の鍵 (`AuthUser` 無し・`X-Device-Id` 在り。運行管理者の画面。
//!   [`list_auth_log`] の doc)。`day` を省くと今日 (日本時間)。今日より後と読めない日付は 400 `bad_day`。
//!   `device_id` を省くと全端末 (端末の無い登録の結果も出る)。形の違う `device_id` は 400 `bad_device_id`。
//!   200 `{"day", "device_id", "entries": [{id, at, device_id, device_name, employee_id, employee_name, module_result,
//!   kind, mode, via, hit_employee_id, hit_employee_name, reason, outcome, shots, kept, page_url, screen,
//!   method, best_similarity, photo_url}], "more"}`。
//!   `kind` = `auth` (照合。mode / via / hit_* / page_url / screen が入る) / `enroll` (登録の結果。reason / outcome / shots / kept が入る)。
//!   `method` = `vein` (指静脈) / `face` (顔認証。module_result は `match` / `nomatch` / `success` / `failure`、
//!   reason・best_similarity・page_url・screen と、画面が上げた顔の写真の URL `photo_url` が入る)。
//!   指静脈の照合の行にも、照合のときに画面が撮った顔の写真の URL `photo_url` が入る (alc-migrations 263。古い行・撮れなかった回は null)。
//!   無い欄は null。1 日 [`AUTH_LOG_MAX`] 件を超えたら先頭から [`AUTH_LOG_MAX`] 件と `more: true`。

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

use crate::enroll_trail::authorize;
use crate::report::{day_range, device_name, today};
use crate::routes::{normalize_device_id, valid_device_id};
use crate::VeinState;

/// 1 回に返す件数の上限 (1 日の全端末ぶん)
pub const AUTH_LOG_MAX: usize = 1000;

/// 照合 1 回か登録の結果 1 件。`at` は照合なら端末で結果を受けた時刻 (`captured_at`)、登録の結果ならサーバーが受け取った時刻
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AuthLogEntry {
    /// 行の id (指静脈の照合は `vein_match_events.id`、登録の結果は `vein_enroll_reports.id`、顔は `face_auth_events.id`)。
    /// 写真を行の id から引く口 (alc-measurements-worker の `GET /api/auth-log/{vein|face}/{id}/photo`) の鍵
    pub id: Uuid,
    pub at: DateTime<Utc>,
    /// 端末 (登録の結果を管理者の token で送ったときは None)
    pub device_id: Option<String>,
    /// 画面と読み上げ用の端末の名前 (auth-worker の端末名。引けなければ id の先頭。端末が無ければ空)。DB からは空で返り、口で埋める
    pub device_name: String,
    /// 乗務員 (照合は本人として照合した人、無ければ当たった人。1:N の不一致は None)
    pub employee_id: Option<Uuid>,
    /// 乗務員の名前 (名簿に無ければ None)
    pub employee_name: Option<String>,
    /// 照合はモジュールの判定 (`IDENTIFIED` / `NOMATCH` / `ERROR`)、登録の結果は `success` / `failure`
    pub module_result: String,
    /// `auth` (照合) / `enroll` (登録の結果)
    pub kind: String,
    /// 照合の形 (`verify` / `identify`)
    pub mode: Option<String>,
    /// 通した層 (`FV` / `FP`)
    pub via: Option<String>,
    /// 照合で当たった乗務員
    pub hit_employee_id: Option<Uuid>,
    pub hit_employee_name: Option<String>,
    /// 登録の失敗の理由
    pub reason: Option<String>,
    /// 登録の成功の扱い (`pending` / `auto_approved` / `device_pending`)
    pub outcome: Option<String>,
    /// 登録の撮影回数・残した枚数
    pub shots: Option<i64>,
    pub kept: Option<i64>,
    /// 照合した画面の URL の path (照合だけ。端末が送らなければ None)
    pub page_url: Option<String>,
    /// 照合した画面の名前 (照合だけ。端末が送らなければ None)
    pub screen: Option<String>,
    /// `vein` (指静脈) / `face` (顔認証)
    pub method: String,
    /// 顔認証のその回でいちばん高かった一致度 (指静脈は None)
    pub best_similarity: Option<f32>,
    /// 顔の写真の URL (既存の顔写真の置き場)。顔認証は終わった時点の写真、指静脈の照合は照合のときの写真
    /// (alc-migrations 263。古い行・撮れなかった回・登録の結果は None)
    pub photo_url: Option<String>,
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

/// 認証の履歴の一覧。通すのは管理者・開発者・端末の鍵 ([`authorize`]: `AuthUser` 無しで `X-Device-Id` の在る要求)。
///
/// この worker は鍵の種類 (運行管理者の席・キオスク・血圧台など) を見分けられない (auth-worker が渡すのは
/// `X-Device-Id` だけ)。**鍵の種類の絞り込みは auth-worker の運行管理者席の鍵の表 (`TENKO_MANAGER_ROUTES`) だけが担う。**
/// キオスク・血圧台の鍵の表にこの口を足すと、それらの鍵でテナント全体の認証の履歴 (氏名・写真の URL) が読めてしまう。
async fn list_auth_log(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    headers: HeaderMap,
    user: Option<Extension<AuthUser>>,
    Query(query): Query<LogQuery>,
) -> Result<Json<Value>, ApiError> {
    authorize(user, &headers)?;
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
        if let Some(id) = &e.device_id {
            e.device_name = device_name(id, labels.as_ref());
        }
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
