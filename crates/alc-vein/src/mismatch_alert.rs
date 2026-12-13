//! 同じ端末で指静脈の不一致が続いたら、日報を待たずにすぐメールで知らせる (Refs ippoan/alc-app#813)。
//!
//! 不一致 = 認証ログ `vein_auth_shots` の `module_result = 'NOMATCH'`、照合の記録 `vein_match_events` の
//! `result = 'NOMATCH'`。顔認証 (Refs ippoan/alc-app#975) も同じ数え方で、`face_auth_events` の照合の
//! `result = 'nomatch'` を数える ([`Source::Face`]。件名・本文は「顔認証」で、理由と一致度も書く)。
//! 新しい不一致を受けた時点で、同じテナント・同じ端末の直近 [`WINDOW_MINUTES`] 分
//! (その不一致の `captured_at` から遡る。この 1 件を含む) の不一致が [`MIN_COUNT`] 回以上なら 1 通送る
//! (間引きはしない。送った記録の表も作らない)。
//!
//! 1 回の不一致が両方の表に届く端末で 2 通にならないよう、数えるのは受けた口と同じ表だけで、認証ログの口は
//! その端末から直近 [`MATCH_EVENT_SILENT_HOURS`] 時間に照合の記録が 1 件も届いていない (= 照合の記録を送らない
//! 古い版の画面) ときだけ判定する。宛先は日報と同じ ([`crate::pg::recipients`])。
//!
//! 送るのは保存の後で、失敗は受け口に出さない (撮影・照合の記録の保存が本筋)。送り手か宛先が無ければ何もしない。

use chrono::{DateTime, Utc};
use tokio_postgres::types::Type;
use uuid::Uuid;

use crate::report::{deliver, device_name, jst, single_line};
use crate::VeinState;

/// 不一致を数える窓 (分)
pub const WINDOW_MINUTES: i64 = 10;
/// この回数以上で送る
pub const MIN_COUNT: usize = 2;
/// 認証ログの口が判定するのは、この時間 (時間) 照合の記録が届いていない端末だけ
pub const MATCH_EVENT_SILENT_HOURS: i64 = 24;

/// どちらの口で受けた不一致か (数える表と、照合の記録の有無の見方が変わる)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// `POST /vein/match-events` (`vein_match_events`)
    MatchEvents,
    /// `POST /vein/auth-shots` (`vein_auth_shots`)
    AuthShots,
    /// `POST /vein/face-events` (`face_auth_events` の照合の不一致。顔認証は 1:1 だけ。[`crate::face_events`])
    Face,
}

impl Source {
    /// 件名・本文の認証の名前
    pub fn word(self) -> &'static str {
        match self {
            Source::Face => "顔認証",
            Source::MatchEvents | Source::AuthShots => "指静脈",
        }
    }
}

/// 窓の中の不一致 1 回
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hit {
    /// 端末で結果を受けた時刻
    pub at: DateTime<Utc>,
    /// その回の本人として照合しようとした乗務員の氏名 (1:N などで分からなければ `None`)
    pub name: Option<String>,
    /// 顔認証の通らなかった理由 (指静脈は `None`)
    pub reason: Option<String>,
    /// 顔認証の一致度 (百分率に丸めたもの。指静脈は `None`)
    pub similarity: Option<i32>,
}

/// 送るかどうかの判定
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// 送らない (回数が足りない・照合の記録を送る端末の認証ログ・宛先が無い)
    Quiet,
    /// 送る。`hits` は古い順、`emails` は宛先
    Send { hits: Vec<Hit>, emails: Vec<String> },
}

/// SQL (placeholder は `$n`)
pub mod sql {
    /// 窓の中の照合の記録の不一致 (新しい順、20 件まで)。
    /// $1 tenant_id / $2 device_id / $3 起点の時刻 → captured_at, 氏名 (`expected_employee_id` の乗務員。無ければ NULL),
    /// 理由・一致度 (顔認証の [`FACE_HITS`] と列を揃えるための NULL)。
    pub const MATCH_EVENT_HITS: &str = "SELECT m.captured_at, e.name, NULL::text, NULL::int FROM vein_match_events m \
         LEFT JOIN employees e ON e.tenant_id = m.tenant_id AND e.id = m.expected_employee_id AND e.deleted_at IS NULL \
         WHERE m.tenant_id = $1 AND m.device_id = $2 AND m.result = 'NOMATCH' \
         AND m.captured_at BETWEEN $3 - interval '10 minutes' AND $3 \
         ORDER BY m.captured_at DESC, m.id LIMIT 20";

    /// 窓の中の認証ログの不一致 (新しい順、20 件まで)。引数と戻り値は [`MATCH_EVENT_HITS`] と同じ
    /// (氏名は `employee_id` の乗務員)。
    pub const AUTH_SHOT_HITS: &str = "SELECT s.captured_at, e.name, NULL::text, NULL::int FROM vein_auth_shots s \
         LEFT JOIN employees e ON e.tenant_id = s.tenant_id AND e.id = s.employee_id AND e.deleted_at IS NULL \
         WHERE s.tenant_id = $1 AND s.device_id = $2 AND s.module_result = 'NOMATCH' \
         AND s.captured_at BETWEEN $3 - interval '10 minutes' AND $3 \
         ORDER BY s.captured_at DESC, s.id LIMIT 20";

    /// 窓の中の顔認証の照合の不一致 (新しい順、20 件まで)。引数は [`MATCH_EVENT_HITS`] と同じ
    /// → captured_at, 氏名 (`employee_id` の乗務員), 理由, 一致度 (百分率に丸めた整数)。
    pub const FACE_HITS: &str = "SELECT f.captured_at, e.name, f.reason, round(f.best_similarity * 100)::int \
         FROM face_auth_events f \
         LEFT JOIN employees e ON e.tenant_id = f.tenant_id AND e.id = f.employee_id AND e.deleted_at IS NULL \
         WHERE f.tenant_id = $1 AND f.device_id = $2 AND f.kind = 'auth' AND f.result = 'nomatch' \
         AND f.captured_at BETWEEN $3 - interval '10 minutes' AND $3 \
         ORDER BY f.captured_at DESC, f.id LIMIT 20";

    /// その端末から、この時刻以降に照合の記録が届いているか (`created_at` = サーバーが受けた時刻)。
    /// $1 tenant_id / $2 device_id / $3 この時刻 → bool。
    pub const MATCH_EVENTS_RECENT: &str = "SELECT EXISTS (SELECT 1 FROM vein_match_events \
         WHERE tenant_id = $1 AND device_id = $2 AND created_at >= $3)";
}

/// 1 つの transaction の中で判定する: 窓の不一致 → 回数が足りれば (認証ログの口は照合の記録の有無 →) 宛先。
/// `anchor` = 受けた不一致の `captured_at`、`now` = 受けた時刻 (照合の記録の有無の見方にだけ使う)
pub async fn lookup(
    tx: &alc_worker_db::TenantTx<'_>,
    tenant_id: Uuid,
    source: Source,
    device_id: &str,
    anchor: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<Decision, tokio_postgres::Error> {
    let query = match source {
        Source::MatchEvents => sql::MATCH_EVENT_HITS,
        Source::AuthShots => sql::AUTH_SHOT_HITS,
        Source::Face => sql::FACE_HITS,
    };
    let rows = tx
        .query_typed(
            query,
            &[
                (&tenant_id, Type::UUID),
                (&device_id, Type::TEXT),
                (&anchor, Type::TIMESTAMPTZ),
            ],
        )
        .await?;
    if rows.len() < MIN_COUNT {
        return Ok(Decision::Quiet);
    }
    if source == Source::AuthShots {
        let since = now - chrono::Duration::hours(MATCH_EVENT_SILENT_HOURS);
        let recent = tx
            .query_typed_one(
                sql::MATCH_EVENTS_RECENT,
                &[
                    (&tenant_id, Type::UUID),
                    (&device_id, Type::TEXT),
                    (&since, Type::TIMESTAMPTZ),
                ],
            )
            .await?;
        if recent.get::<_, bool>(0) {
            return Ok(Decision::Quiet);
        }
    }
    let emails = crate::pg::recipients(tx, tenant_id).await?;
    if emails.is_empty() {
        return Ok(Decision::Quiet);
    }
    let hits = rows
        .iter()
        .rev()
        .map(|r| Hit {
            at: r.get(0),
            name: r.get(1),
            reason: r.get(2),
            similarity: r.get(3),
        })
        .collect();
    Ok(Decision::Send { hits, emails })
}

/// 件名
pub fn subject(source: Source, device_name: &str) -> String {
    format!(
        "{}の不一致が続いています ({})",
        source.word(),
        single_line(device_name)
    )
}

/// 件名と本文 (text)。時刻は JST の HH:MM:SS。顔認証は理由と一致度も書く
pub fn compose(source: Source, device_name: &str, hits: &[Hit]) -> (String, String) {
    let name = single_line(device_name);
    let mut body = format!(
        "端末 {name} で、{}の不一致が {WINDOW_MINUTES} 分以内に {} 回ありました。\n\n",
        source.word(),
        hits.len()
    );
    for hit in hits {
        let who = match (&hit.name, source) {
            (Some(n), _) => format!("{} さん", single_line(n)),
            (None, Source::Face) => "誰として始めたか分からない".to_owned(),
            (None, _) => "誰か分からない (1:N)".to_owned(),
        };
        let detail = if source == Source::Face {
            format!(
                " ({}・一致度 {})",
                crate::face_events::reason_text(hit.reason.as_deref()),
                crate::face_events::similarity_text(hit.similarity)
            )
        } else {
            String::new()
        };
        body.push_str(&format!(
            "・{} {who}{detail}\n",
            hit.at.with_timezone(&jst()).format("%H:%M:%S")
        ));
    }
    body.push_str("\n詳しくは翌朝の日報に載ります。\n");
    (subject(source, &name), body)
}

/// 保存の後に呼ぶ。送り手が無ければ DB も引かない。判定の失敗・送信の失敗はログ 1 行だけで、受け口の応答に出さない
pub async fn notify(
    state: &VeinState,
    source: Source,
    tenant_id: Uuid,
    device_id: &str,
    anchor: DateTime<Utc>,
) {
    let Some(mailer) = state.mailer.clone() else {
        return;
    };
    let decision = match state
        .templates
        .mismatch_decision(tenant_id, source, device_id, anchor, Utc::now())
        .await
    {
        Ok(d) => d,
        Err(_) => {
            tracing::error!("vein mismatch_decision failed");
            return;
        }
    };
    let Decision::Send { hits, emails } = decision else {
        return;
    };
    let names = match &state.labels {
        Some(labels) => labels.labels(tenant_id).await,
        None => None,
    };
    let name = device_name(device_id, names.as_ref());
    let (subject, body) = compose(source, &name, &hits);
    let log = |m: &str| tracing::error!("{m}");
    deliver(&mailer, emails, &subject, &body, &log).await;
}
