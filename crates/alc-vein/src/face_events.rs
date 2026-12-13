//! 顔認証の結果をサーバーに残す口 (Refs ippoan/alc-app#975)。
//!
//! 顔認証は 1:1 だけ (カード・社員番号などで「誰として」始めてから照合する)。画面 (alc-app) が照合 1 回・登録 1 回の
//! 終わりに結果を送り、ここが `face_auth_events` (alc-migrations 253) に 1 行書く。指静脈の照合の記録
//! (`POST /vein/match-events`) と同じく、認証の履歴 ([`crate::auth_log`]) に並べ、毎朝の日報に節を足す
//! ([`report_section`])。メールの宛先は指静脈と同じ ([`crate::pg::recipients`])。
//!
//! - `POST /vein/face-events` — 登録済みの端末 (`X-Device-Id`) か、ブラウザの管理者・運行管理者 (`AuthUser` の role が
//!   `admin` / `manager`) だけ。それ以外は 403 `forbidden`。本文は [`FaceEventBody`] (未知の項目は無視)。
//!   形が違えば 422 `invalid_face_event`、`employee_id` がそのテナントの生きている社員でなければ 422 `employee_not_found`
//!   (他人の ID で不一致のメールを打たせない)。保存して 201 `{"id"}`。保存の後で:
//!   - 照合の不一致 (`kind = auth`・`result = nomatch`、端末から) → 指静脈と同じ数え方で、同じ端末で続いたら 1 通
//!     ([`crate::mismatch_alert`] の [`Source::Face`](crate::mismatch_alert::Source::Face))
//!   - 登録 (`kind = enroll`) → 成功・失敗とも 1 通 ([`compose_enroll`])
//!
//!   メールの失敗は受け口に出さない。
//!
//! 写真は新しく持たない: 画面が既存の顔写真の置き場 (`POST /api/upload/face-photo`。点呼・遠隔点呼と同じ) に上げた
//! URL を `photo_url` で受けて、そのまま残す (中身は検査しない。[`PHOTO_URL_MAX`] 文字を超えたら URL だけ捨てる)。
//! 写真の消し方は既存の顔写真と同じで、ここでは触らない。行は 90 日で消える (`vein_match_events_purge`)。

use std::collections::BTreeMap;

use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
    Extension, Json, Router,
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use alc_core_wasm::api_error::{internal_error, unprocessable, ApiError};
use alc_core_wasm::{AuthUser, TenantId};

use crate::mismatch_alert::Source;
use crate::repo::NewFaceEvent;
use crate::report::{deliver, device_name, jst, single_line};
use crate::routes::{forbidden, match_event_page_url, match_event_screen, registered_device_id};
use crate::VeinState;

/// 通らなかった理由として受ける語 (この順で日報に並べる)
pub const REASONS: &[&str] = &[
    "low_similarity",
    "liveness_timeout",
    "no_face",
    "cancelled",
    "camera_error",
    "model_error",
];

/// 写真の URL の文字数の上限。超えたら URL だけ捨てる (記録の保存は続ける)
pub const PHOTO_URL_MAX: usize = 1024;

/// `POST /vein/face-events` の本文。未知の項目は無視する
#[derive(Debug, Deserialize)]
pub struct FaceEventBody {
    /// `auth` (照合) / `enroll` (登録)
    pub kind: String,
    /// 照合は `match` / `nomatch` (× 中止も含め、通らずに終わった回すべて)、登録は `success` / `failure`
    pub result: String,
    /// 通らなかった理由 ([`REASONS`] のどれか。通った回は送らない)
    pub reason: Option<String>,
    /// 誰として始めたか (登録は必須)
    pub employee_id: Option<Uuid>,
    /// その回でいちばん高かった一致度 (cosine。-1〜1)
    pub best_similarity: Option<f64>,
    /// 終わった時点の顔の写真の URL (画面が既存の顔写真の置き場に上げたもの)
    pub photo_url: Option<String>,
    /// 照合を呼んだ画面の名前と URL (`POST /vein/match-events` と同じ扱い。合わなければ捨てる)
    pub screen: Option<String>,
    pub page_url: Option<String>,
    /// 画面で結果が出た時刻
    pub captured_at: DateTime<Utc>,
}

/// 日報の材料: 前日の顔認証 1 件 (`best_similarity` は百分率に丸めたもの)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FaceReportEvent {
    pub at: DateTime<Utc>,
    pub device_id: Option<String>,
    pub kind: String,
    pub result: String,
    pub reason: Option<String>,
    pub similarity: Option<i32>,
    pub employee_id: Option<Uuid>,
    /// 乗務員の名前 (名簿に無ければ None)
    pub name: Option<String>,
}

/// SQL (placeholder は `$n`)
pub mod sql {
    /// 顔認証 1 件を足す。$1 tenant_id / $2 device_id / $3 employee_id / $4 kind / $5 result / $6 reason /
    /// $7 best_similarity / $8 photo_url / $9 screen / $10 page_url / $11 captured_at → id。
    pub const INSERT: &str = r#"INSERT INTO alc_api.face_auth_events
        (tenant_id, device_id, employee_id, kind, result, reason, best_similarity, photo_url, screen,
         page_url, captured_at)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
    RETURNING id"#;

    /// 日報の前日の顔認証 (古い順)。$1 tenant_id / $2 始め (以上) / $3 終わり (未満) →
    /// captured_at, device_id, kind, result, reason, 一致度 (百分率に丸めた整数), employee_id, 名前
    pub const REPORT_EVENTS: &str =
        "SELECT f.captured_at, f.device_id, f.kind, f.result, f.reason, \
                round(f.best_similarity * 100)::int, f.employee_id, e.name \
         FROM face_auth_events f \
         LEFT JOIN employees e ON e.id = f.employee_id AND e.tenant_id = f.tenant_id \
         WHERE f.tenant_id = $1 AND f.captured_at >= $2 AND f.captured_at < $3 \
         ORDER BY f.captured_at, f.id";
}

pub fn router() -> Router<VeinState> {
    Router::new().route("/vein/face-events", post(post_face_event))
}

fn invalid() -> ApiError {
    unprocessable(
        "invalid_face_event",
        "kind / result の組・reason・best_similarity (-1〜1)・登録の employee_id が正しくありません",
    )
}

/// 端末でない (ブラウザの) 送り手は管理者か運行管理者だけ。それ以外は 403
fn require_staff(user: Option<Extension<AuthUser>>) -> Result<(), ApiError> {
    match user {
        Some(Extension(u)) if matches!(u.role.as_str(), "admin" | "manager") => Ok(()),
        _ => Err(forbidden(
            "forbidden",
            "登録済みの端末か、管理者・運行管理者だけが送れます",
        )),
    }
}

/// 形の検査 (kind と result の組・理由の語・一致度の範囲・登録の本人)
fn valid(body: &FaceEventBody) -> bool {
    let pair = matches!(
        (body.kind.as_str(), body.result.as_str()),
        ("auth", "match" | "nomatch") | ("enroll", "success" | "failure")
    );
    pair && body.reason.as_deref().is_none_or(|r| REASONS.contains(&r))
        && body
            .best_similarity
            .is_none_or(|s| (-1.0..=1.0).contains(&s))
        && (body.kind == "auth" || body.employee_id.is_some())
}

/// 写真の URL。前後の空白を除き、空・[`PHOTO_URL_MAX`] 文字を超えるものは捨てる (4xx にしない)
pub fn photo_url_of(v: Option<String>) -> Option<String> {
    let s = v?;
    let s = s.trim();
    (!s.is_empty() && s.chars().count() <= PHOTO_URL_MAX).then(|| s.to_owned())
}

/// 通らなかった理由の読み方 (メールと日報)
pub fn reason_text(reason: Option<&str>) -> &'static str {
    match reason {
        Some("low_similarity") => "顔が合わない",
        Some("liveness_timeout") => "まばたきの確認が時間切れ",
        Some("no_face") => "顔が映らないまま",
        Some("cancelled") => "× で中止",
        Some("camera_error") => "カメラのエラー",
        Some("model_error") => "顔の判定の読み込みのエラー",
        _ => "理由不明",
    }
}

/// 一致度の読み方 (百分率。無ければ `-`)
pub fn similarity_text(pct: Option<i32>) -> String {
    pct.map_or("-".to_owned(), |p| format!("{p}%"))
}

/// 登録の結果のメールの件名と本文 (text)
pub fn compose_enroll(
    who: &str,
    succeeded: bool,
    reason: Option<&str>,
    device: &str,
) -> (String, String) {
    let (who, device) = (single_line(who), single_line(device));
    let word = if succeeded { "成功" } else { "失敗" };
    let subject = format!("顔の登録: {who} さん {word} ({device})");
    let mut body = format!("{who} さんの顔の登録が終わりました ({device})。\n\n結果: {word}\n");
    if !succeeded {
        body.push_str(&format!("理由: {}\n", reason_text(reason)));
    }
    (subject, body)
}

async fn post_face_event(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    headers: HeaderMap,
    user: Option<Extension<AuthUser>>,
    Json(body): Json<FaceEventBody>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let device_id = registered_device_id(&headers)?;
    if device_id.is_none() {
        require_staff(user)?;
    }
    if !valid(&body) {
        return Err(invalid());
    }
    // 本人がそのテナントの生きている社員か (登録のメールの氏名・宛先もここで引く)
    let ctx = match body.employee_id {
        Some(id) => {
            let ctx = state
                .templates
                .enroll_report_context(tenant_id, &[id])
                .await
                .map_err(|e| internal_error("vein face_event employee", e))?;
            if ctx.names.is_empty() {
                return Err(unprocessable(
                    "employee_not_found",
                    "employee_id がこのテナントの社員ではありません",
                ));
            }
            Some(ctx)
        }
        None => None,
    };
    let nomatch = body.result == "nomatch";
    let event = NewFaceEvent {
        device_id,
        employee_id: body.employee_id,
        kind: body.kind,
        result: body.result,
        reason: body.reason,
        best_similarity: body.best_similarity.map(|s| s as f32),
        photo_url: photo_url_of(body.photo_url),
        screen: match_event_screen(body.screen),
        page_url: match_event_page_url(body.page_url),
        captured_at: body.captured_at,
    };
    let id = state
        .templates
        .insert_face_event(tenant_id, &event)
        .await
        .map_err(|e| internal_error("vein insert_face_event", e))?;
    match (&event.device_id, ctx) {
        (Some(device_id), _) if nomatch => {
            crate::mismatch_alert::notify(
                &state,
                Source::Face,
                tenant_id,
                device_id,
                event.captured_at,
            )
            .await;
        }
        (device_id, Some(ctx)) if event.kind == "enroll" => {
            notify_enroll(&state, tenant_id, device_id.as_deref(), &event, ctx).await;
        }
        _ => {}
    }
    Ok((StatusCode::CREATED, Json(json!({ "id": id }))))
}

/// 登録の結果を 1 通。送り手か宛先が無ければ送らない。失敗はログだけ
async fn notify_enroll(
    state: &VeinState,
    tenant_id: Uuid,
    device_id: Option<&str>,
    event: &NewFaceEvent,
    ctx: crate::enroll_report::Context,
) {
    let Some(mailer) = state.mailer.clone() else {
        return;
    };
    if ctx.emails.is_empty() {
        return;
    }
    let device = match device_id {
        Some(d) => {
            let names = match &state.labels {
                Some(labels) => labels.labels(tenant_id).await,
                None => None,
            };
            format!("端末 {}", device_name(d, names.as_ref()))
        }
        None => "管理画面".to_owned(),
    };
    let (subject, body) = compose_enroll(
        &ctx.names[0].1,
        event.result == "success",
        event.reason.as_deref(),
        &device,
    );
    let log = |m: &str| tracing::error!("{m}");
    deliver(&mailer, ctx.emails, &subject, &body, &log).await;
}

/// 人ごとの回数 (出てきた順)。名前の無い回は「誰か分からない」
fn who_counts(events: &[&FaceReportEvent]) -> String {
    let mut order: Vec<String> = Vec::new();
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    for e in events {
        let who = e.name.as_deref().map_or("誰か分からない".to_owned(), |n| {
            format!("{} さん", single_line(n))
        });
        if !counts.contains_key(&who) {
            order.push(who.clone());
        }
        *counts.entry(who).or_default() += 1;
    }
    order
        .iter()
        .map(|w| format!("{w} {} 回", counts[w]))
        .collect::<Vec<_>>()
        .join("、")
}

/// 日報の「前日の顔認証」節。前日に顔認証の記録が無ければ空 (節を出さない)。警告には数えない
pub fn report_section(events: &[FaceReportEvent]) -> String {
    if events.is_empty() {
        return String::new();
    }
    let mut s = String::from("\n【前日の顔認証】\n");
    let auth: Vec<&FaceReportEvent> = events.iter().filter(|e| e.kind == "auth").collect();
    let nomatch: Vec<&FaceReportEvent> = auth
        .iter()
        .copied()
        .filter(|e| e.result == "nomatch")
        .collect();
    s.push_str(&format!(
        "照合 {} 回 (本人と確認 {} 回・不一致 {} 回)\n",
        auth.len(),
        auth.len() - nomatch.len(),
        nomatch.len()
    ));
    for reason in REASONS.iter().copied().map(Some).chain([None]) {
        let hits: Vec<&FaceReportEvent> = nomatch
            .iter()
            .copied()
            .filter(|e| e.reason.as_deref() == reason)
            .collect();
        if !hits.is_empty() {
            s.push_str(&format!(
                "・{}: {} 回 ({})\n",
                reason_text(reason),
                hits.len(),
                who_counts(&hits)
            ));
        }
    }
    let enroll: Vec<&FaceReportEvent> = events.iter().filter(|e| e.kind == "enroll").collect();
    if !enroll.is_empty() {
        let failed: Vec<&FaceReportEvent> = enroll
            .iter()
            .copied()
            .filter(|e| e.result == "failure")
            .collect();
        s.push_str(&format!(
            "登録 {} 回 (成功 {} 回・失敗 {} 回)\n",
            enroll.len(),
            enroll.len() - failed.len(),
            failed.len()
        ));
        for e in failed {
            s.push_str(&format!(
                "・失敗 {} {} ({})\n",
                e.at.with_timezone(&jst()).format("%H:%M"),
                who_counts(&[e]),
                reason_text(e.reason.as_deref())
            ));
        }
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    fn ev(kind: &str, result: &str, reason: Option<&str>, name: Option<&str>) -> FaceReportEvent {
        FaceReportEvent {
            at: at("2026-12-12T00:30:00Z"),
            device_id: Some("kiosk-1".into()),
            kind: kind.into(),
            result: result.into(),
            reason: reason.map(Into::into),
            similarity: Some(41),
            employee_id: None,
            name: name.map(Into::into),
        }
    }

    #[test]
    fn photo_url_is_kept_as_is_unless_empty_or_too_long() {
        assert_eq!(
            photo_url_of(Some(" https://x.example/p.jpg ".into())).as_deref(),
            Some("https://x.example/p.jpg")
        );
        assert_eq!(photo_url_of(None), None);
        assert_eq!(photo_url_of(Some("  ".into())), None);
        assert_eq!(
            photo_url_of(Some("a".repeat(PHOTO_URL_MAX))).map(|s| s.len()),
            Some(PHOTO_URL_MAX)
        );
        assert_eq!(photo_url_of(Some("a".repeat(PHOTO_URL_MAX + 1))), None);
    }

    #[test]
    fn reasons_and_similarity_read_in_japanese() {
        let texts: Vec<&str> = REASONS.iter().map(|r| reason_text(Some(r))).collect();
        assert_eq!(
            texts,
            [
                "顔が合わない",
                "まばたきの確認が時間切れ",
                "顔が映らないまま",
                "× で中止",
                "カメラのエラー",
                "顔の判定の読み込みのエラー"
            ]
        );
        assert_eq!(reason_text(None), "理由不明");
        assert_eq!(similarity_text(Some(42)), "42%");
        assert_eq!(similarity_text(None), "-");
    }

    #[test]
    fn enroll_mail_names_the_result_and_the_failure_reason() {
        assert_eq!(
            compose_enroll("山田\n太郎", true, None, "端末 事務所"),
            (
                "顔の登録: 山田 太郎 さん 成功 (端末 事務所)".to_owned(),
                "山田 太郎 さんの顔の登録が終わりました (端末 事務所)。\n\n結果: 成功\n".to_owned()
            )
        );
        let (subject, body) = compose_enroll("山田", false, Some("no_face"), "管理画面");
        assert_eq!(subject, "顔の登録: 山田 さん 失敗 (管理画面)");
        assert_eq!(
            body,
            "山田 さんの顔の登録が終わりました (管理画面)。\n\n結果: 失敗\n理由: 顔が映らないまま\n"
        );
    }

    #[test]
    fn report_section_counts_matches_reasons_and_enrollments() {
        assert_eq!(report_section(&[]), "");
        let events = [
            ev("auth", "match", None, Some("山田")),
            ev("auth", "nomatch", Some("low_similarity"), Some("山田")),
            ev("auth", "nomatch", Some("low_similarity"), Some("山田")),
            ev("auth", "nomatch", Some("low_similarity"), Some("佐藤")),
            ev("auth", "nomatch", Some("cancelled"), None),
            ev("auth", "nomatch", None, Some("鈴木")),
            ev("enroll", "success", None, Some("佐藤")),
            ev("enroll", "failure", Some("no_face"), Some("鈴木")),
        ];
        assert_eq!(
            report_section(&events),
            "\n【前日の顔認証】\n\
             照合 6 回 (本人と確認 1 回・不一致 5 回)\n\
             ・顔が合わない: 3 回 (山田 さん 2 回、佐藤 さん 1 回)\n\
             ・× で中止: 1 回 (誰か分からない 1 回)\n\
             ・理由不明: 1 回 (鈴木 さん 1 回)\n\
             登録 2 回 (成功 1 回・失敗 1 回)\n\
             ・失敗 09:30 鈴木 さん 1 回 (顔が映らないまま)\n"
        );
        // 照合だけの日は登録の行を出さない
        assert_eq!(
            report_section(&[ev("auth", "match", None, None)]),
            "\n【前日の顔認証】\n照合 1 回 (本人と確認 1 回・不一致 0 回)\n"
        );
    }
}
