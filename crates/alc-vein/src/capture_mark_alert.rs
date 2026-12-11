//! 撮影の印 `bH` / `bL` (指静脈モジュールの撮影ログに出る値。意味は未確定で、明るすぎ・暗すぎの印と推定) が入った
//! 照合の記録を受けたら、日報を待たずにすぐメールで知らせる (Refs ippoan/alc-app-s3#352)。
//!
//! 送るのは、同じテナント・同じ端末で、同じ JST の日 (受けた記録の `captured_at` の日) に、すでに `bh` か `bl` の入った
//! 記録が無いとき (= 端末ごとに 1 日 1 通)。送った記録の表は作らず、照合の記録 `vein_match_events` を数えて判定する
//! (保存の後なので、今回の 1 件は数に入っている。今回の 1 件だけなら送る)。宛先は日報と同じ ([`crate::pg::recipients`])。
//!
//! 構造は [`crate::mismatch_alert`] と同じ: 送るのは保存の後で、失敗は受け口に出さない (照合の記録の保存が本筋)。
//! 送り手か宛先が無ければ何もしない。

use chrono::{DateTime, Utc};
use tokio_postgres::types::Type;
use uuid::Uuid;

use crate::repo::NewMatchEvent;
use crate::report::{deliver, device_name, jst, single_line};
use crate::VeinState;

/// 送るかどうかの判定
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// 送らない (その日にもう印の入った記録がある・宛先が無い)
    Quiet,
    /// 送る。`emails` は宛先
    Send { emails: Vec<String> },
}

/// SQL (placeholder は `$n`)
pub mod sql {
    /// その端末の、$3 と同じ JST の日の、`bh` か `bl` の入った照合の記録の数 (保存した今回の分を含む)。
    /// $1 tenant_id / $2 device_id / $3 今回の captured_at → bigint。
    pub const MARKED_TODAY: &str = "SELECT count(*) FROM vein_match_events \
         WHERE tenant_id = $1 AND device_id = $2 AND (bh IS NOT NULL OR bl IS NOT NULL) \
         AND ((captured_at AT TIME ZONE 'UTC') + interval '9 hours')::date \
         = (($3 AT TIME ZONE 'UTC') + interval '9 hours')::date";
}

/// 1 つの transaction の中で判定する: その日の印の数 (今回の 1 件だけなら) → 宛先
pub async fn lookup(
    tx: &alc_worker_db::TenantTx<'_>,
    tenant_id: Uuid,
    device_id: &str,
    captured_at: DateTime<Utc>,
) -> Result<Decision, tokio_postgres::Error> {
    let row = tx
        .query_typed_one(
            sql::MARKED_TODAY,
            &[
                (&tenant_id, Type::UUID),
                (&device_id, Type::TEXT),
                (&captured_at, Type::TIMESTAMPTZ),
            ],
        )
        .await?;
    // 今回の 1 件を除いて 1 件でもあれば (= 数が 2 以上) もう送ってある
    if row.get::<_, i64>(0) > 1 {
        return Ok(Decision::Quiet);
    }
    let emails = crate::pg::recipients(tx, tenant_id).await?;
    if emails.is_empty() {
        return Ok(Decision::Quiet);
    }
    Ok(Decision::Send { emails })
}

/// 件名
pub fn subject(device_name: &str) -> String {
    format!(
        "指静脈: 撮影の印 bH/bL が出ました ({})",
        single_line(device_name)
    )
}

fn show(v: Option<i32>) -> String {
    v.map_or_else(|| "-".to_owned(), |n| n.to_string())
}

/// 件名と本文 (text)。時刻は JST
pub fn compose(device_name: &str, e: &NewMatchEvent) -> (String, String) {
    let name = single_line(device_name);
    let body = format!(
        "端末 {name} で、指静脈の撮影に印 (bH / bL) が出ました。\n\n\
         時刻 (JST): {}\n\
         bH: {}\n\
         bL: {}\n\
         結果: {}\n\
         明るさ (gray): {}\n\
         赤外 (ir): {}\n\
         枚数 (frames): {}\n\
         firmware: {}\n\n\
         印の意味は確定していません (明るすぎ・暗すぎの印と推定)。この端末からは、今日はこれ以降このメールを送りません。\n",
        e.captured_at
            .with_timezone(&jst())
            .format("%Y-%m-%d %H:%M:%S"),
        show(e.bh),
        show(e.bl),
        single_line(&e.result),
        show(e.gray),
        show(e.ir),
        show(e.frames),
        e.firmware.as_deref().map_or_else(|| "-".to_owned(), single_line),
    );
    (subject(&name), body)
}

/// 保存の後に呼ぶ。`bh` も `bl` も無い記録・送り手が無いときは DB も引かない。
/// 判定の失敗・送信の失敗はログ 1 行だけで、受け口の応答に出さない
pub async fn notify(state: &VeinState, tenant_id: Uuid, event: &NewMatchEvent) {
    if event.bh.is_none() && event.bl.is_none() {
        return;
    }
    let Some(mailer) = state.mailer.clone() else {
        return;
    };
    let decision = match state
        .templates
        .capture_mark_decision(tenant_id, &event.device_id, event.captured_at)
        .await
    {
        Ok(d) => d,
        Err(_) => {
            tracing::error!("vein capture_mark_decision failed");
            return;
        }
    };
    let Decision::Send { emails } = decision else {
        return;
    };
    let names = match &state.labels {
        Some(labels) => labels.labels(tenant_id).await,
        None => None,
    };
    let name = device_name(&event.device_id, names.as_ref());
    let (subject, body) = compose(&name, event);
    let log = |m: &str| tracing::error!("{m}");
    deliver(&mailer, emails, &subject, &body, &log).await;
}
