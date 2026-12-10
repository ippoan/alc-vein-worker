//! 指静脈 (vein) の Worker (Refs ippoan/rust-alc-api#680 / ippoan/rust-alc-api#683 / ippoan/rust-alc-api#691)。crates/alc-vein の 4 本の口
//! (`routes::tenant_router`、axum) を workers-rs (`http` / `axum` feature) に載せ、
//! repo だけを tokio-postgres の実装 ([`repo::WorkerVeinTemplatesRepository`]) に差し替える。
//! DB への経路 (staging = Container 内の PgBouncer、本番 = Supabase のプーラー) は
//! [`db::connect`] の 1 か所で出し分ける。monolith と同じく `/api` 付きでも受ける。
//! それとは別に、接続のロール名を返す `GET /internal/db-role` ([`db_role`]) を素にだけ持つ。
//!
//! **この Worker は JWT を検証せず、auth-worker が付け直した tenant ヘッダーを信頼する**
//! (`alc_core_wasm::require_tenant_header`)。本番の到達経路は auth-worker からの Service Binding
//! だけで、`workers_dev` / `preview_urls` / `routes` を持たない (wrangler.toml と
//! scripts/check-exposure.sh が保証する。ippoan/rust-alc-api#556 と同じ穴を開けないため)。
//! staging だけはテストから叩くため `workers_dev = true` で、その workers.dev は Cloudflare Access で
//! 保護する (Access を通らないリクエストは Worker に届かない。README 参照)。

mod db;
mod db_role;
mod device_labels;
mod mail;
mod repo;
mod tcp;
mod twilio;
mod vein_db;

use std::sync::Arc;

use alc_core_wasm::require_tenant_header;
use alc_vein::call::{CallConfig, CallService};
use alc_vein::repo::VeinTemplatesRepository;
use alc_vein::report;
use alc_vein::{auth_shots, routes::tenant_router, VeinState};
use axum::body::Body;
use axum::http::{HeaderValue, Response, StatusCode};
use axum::{middleware, Router};
use tower_service::Service;
use worker::{
    console_error, console_log, event, Context, Date, Env, HttpRequest, Result, ScheduleContext,
    ScheduledEvent, WorkerVersionMetadata,
};

use crate::mail::EmailSender;
use crate::repo::WorkerVeinTemplatesRepository;
use crate::twilio::TwilioPoster;

pub use crate::vein_db::VeinDb;

/// `internal` (tenant ヘッダーを要求しない口、[`db_role`]) は**素にだけ** merge し、`/api` の nest には
/// 出さない (auth-worker の proxy が転送する `/api/vein/…` から届かないようにするため)。
///
/// **`internal` は `vein` より先に merge する。** axum の `merge` は fallback を後から merge した側の
/// もので置き換えるので、後に置くと、どの route にも当たらない path の fallback から tenant の layer が
/// 外れる (ヘッダー無しの未定義の path が 401 でなく 404 になる)。
fn router(state: VeinState, internal: Router) -> Router {
    let vein = tenant_router()
        .layer(middleware::from_fn(require_tenant_header))
        .with_state(state);
    Router::new()
        .merge(internal)
        .merge(vein.clone())
        .nest("/api", vein)
}

fn error_response(status: StatusCode, code: &str) -> Response<Body> {
    let mut resp = Response::new(Body::from(format!(r#"{{"error":"{code}"}}"#)));
    *resp.status_mut() = status;
    resp
}

/// 認証ログの撮影の暗号化・復号の鍵の binding (`[[secrets_store_secrets]]`。auth-worker・alc-cam と同じ Secrets Store の secret)
const SSO_ENCRYPTION_KEY_BINDING: &str = "SSO_ENCRYPTION_KEY";

/// Secrets Store の鍵。取れなければ `None` (その口が 500 `encryption_key_missing` を返す)。
/// JS の値の await なので、transaction の外 (fetch の最初) で取る
async fn auth_shot_key(env: &Env) -> Option<String> {
    match env.secret_store(SSO_ENCRYPTION_KEY_BINDING) {
        Ok(store) => store.get().await.ok().flatten(),
        Err(_) => None,
    }
}

/// 日報メールの `send_email` の binding (wrangler.toml の `[[send_email]]`。本番だけ) と、差出人の変数。
/// どちらかが無ければメールは送らない (ほかの口は動く)
const REPORT_EMAIL_BINDING: &str = "ALERT_EMAIL";
const NOTIFY_EMAIL_FROM_VAR: &str = "NOTIFY_EMAIL_FROM";

/// 送り手を作る。binding が無い・差出人が未設定なら `None`
fn report_mailer(env: &Env) -> Option<report::SharedMailer> {
    let binding = env.send_email(REPORT_EMAIL_BINDING).ok()?;
    let from = env.var(NOTIFY_EMAIL_FROM_VAR).ok()?.to_string();
    if from.is_empty() {
        return None;
    }
    Some(Arc::new(EmailSender::new(binding, from)))
}

/// 日報・重複の知らせの端末名の binding (wrangler.toml の `[[services]]`。auth-worker の `DeviceLabelsEntrypoint`。本番だけ)
const DEVICE_LABELS_BINDING: &str = "AUTH_DEVICE_LABELS";

/// 端末名の引き手を作る。binding が無ければ `None` (端末名は代わりの名で書く)
fn device_labels(env: &Env) -> Option<report::SharedDeviceLabels> {
    let fetcher = env.service(DEVICE_LABELS_BINDING).ok()?;
    Some(Arc::new(device_labels::AuthDeviceLabels::new(fetcher)))
}

/// 不一致が続いたときの電話 (Twilio) の設定: Worker の secret / 変数 (値は wrangler.toml に書かない。README)。
/// どれか 1 つでも無ければ発信しない (`None`)
const TWILIO_ACCOUNT_SID: &str = "TWILIO_ACCOUNT_SID";
const TWILIO_AUTH_TOKEN: &str = "TWILIO_AUTH_TOKEN";
const TWILIO_FROM: &str = "TWILIO_FROM";
const VEIN_ALERT_CALL_TO: &str = "VEIN_ALERT_CALL_TO";

/// 発信の口を作る。secret / 変数が揃わなければ `None` (staging など。ログは判定のあとの 1 行だけ)
fn call_service(env: &Env) -> Option<CallService> {
    let get = |name: &str| {
        env.secret(name)
            .map(|v| v.to_string())
            .or_else(|_| env.var(name).map(|v| v.to_string()))
            .ok()
    };
    let config = CallConfig::from_parts(
        get(TWILIO_ACCOUNT_SID),
        get(TWILIO_AUTH_TOKEN),
        get(TWILIO_FROM),
        get(VEIN_ALERT_CALL_TO),
    )?;
    Some(CallService::new(config, Arc::new(TwilioPoster)))
}

#[event(fetch)]
async fn fetch(req: HttpRequest, env: Env, _ctx: Context) -> Result<Response<Body>> {
    // 鍵が要る口 (撮影を書く・判定し直す) のときだけ取る。他の口の待ち時間を増やさない
    let auth_shot_key = if auth_shots::needs_key(req.method().as_str(), req.uri().path()) {
        auth_shot_key(&env).await
    } else {
        None
    };
    let started = Date::now().as_millis();
    let client = match db::connect(&env).await {
        Ok(c) => c,
        Err(db::ConnectError::NotConfigured) => {
            console_error!("vein: {}", db::ConnectError::NotConfigured);
            return Ok(error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "database_not_configured",
            ));
        }
        Err(e) => {
            console_error!("vein: {e}");
            return Ok(error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
            ));
        }
    };
    let connect_ms = Date::now().as_millis() - started;
    let repo = Arc::new(WorkerVeinTemplatesRepository::new(client));
    let state = VeinState {
        templates: repo.clone(),
        auth_shot_key,
        mailer: report_mailer(&env),
        labels: device_labels(&env),
        call: call_service(&env),
    };
    let internal = db_role::internal_router(repo.clone());
    let mut resp = match router(state, internal).call(req).await {
        Ok(r) => r,
        Err(e) => match e {},
    };
    // 測定用 (ippoan/rust-alc-api#683): 接続・DB (repo の全メソッドの合計)・それ以外 (照合など Worker の CPU)。
    // ローカル (wrangler dev) の Date.now は CPU 実行中も進むが、Cloudflare 上では
    // Spectre 対策で I/O まで止まるので app は 0 に寄る (本番の CPU 時間は dashboard で見る)
    let db_ms = repo.db_ms();
    let app_ms = (Date::now().as_millis() - started).saturating_sub(connect_ms + db_ms);
    let timing = format!("connect;dur={connect_ms}, db;dur={db_ms}, app;dur={app_ms}");
    if let Ok(v) = HeaderValue::from_str(&timing) {
        resp.headers_mut().insert("server-timing", v);
    }
    // どの版が応えたかを応答ヘッダーで分かるようにする (ippoan/rust-alc-api#697)。binding が取れなければ何も付けない
    if let Ok(meta) = env.get_binding::<WorkerVersionMetadata>("CF_VERSION_METADATA") {
        if let Ok(v) = HeaderValue::from_str(&meta.id()) {
            resp.headers_mut().insert("x-worker-version", v);
        }
        let tag = meta.tag();
        if !tag.is_empty() {
            if let Ok(v) = HeaderValue::from_str(&tag) {
                resp.headers_mut().insert("x-worker-tag", v);
            }
        }
    }
    Ok(resp)
}

/// 定時実行 (wrangler.toml の `[triggers]`、本番だけ)。cron の文字列で分ける。DB の経路は fetch と同じ [`db::connect`]
/// - [`report::DAILY_CRON`] (毎朝 7:00 日本時間): 「指静脈の日報」メールを、宛先のあるテナントへ送る。ログは件数だけ
/// - それ以外 (毎日 3:00 日本時間): 90 日より古い認証ログの撮影を消す (`vein_auth_shots_purge`。判定は CASCADE で消える)。
///   続けて 90 日より古い照合・覚えの確かめの記録も消す (`vein_match_events_purge`)。ログは消した件数だけ
#[event(scheduled)]
async fn scheduled(event: ScheduledEvent, env: Env, _ctx: ScheduleContext) {
    let client = match db::connect(&env).await {
        Ok(c) => c,
        Err(e) => {
            console_error!("vein: scheduled {e}");
            return;
        }
    };
    let repo = WorkerVeinTemplatesRepository::new(client);
    if event.cron() == report::DAILY_CRON {
        let Some(now) = report::from_millis(event.schedule()) else {
            console_error!("vein: report skipped: no time");
            return;
        };
        let log = |m: &str| console_error!("{m}");
        if let Some(summary) =
            report::run(&repo, report_mailer(&env), device_labels(&env), &log, now).await
        {
            console_log!("{}", summary.line());
        }
        return;
    }
    // 失敗は repo がログに残す
    if let Ok(purged) = repo.purge_auth_shots().await {
        console_log!("vein: purged {purged} auth shots");
    }
    // 照合・覚えの確かめの記録 (90 日)。失敗は repo がログに残す。止めずにログだけ
    if let Ok(purged) = repo.purge_match_events().await {
        console_log!("vein: purged {purged} match events");
    }
}
