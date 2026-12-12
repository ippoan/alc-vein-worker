//! 指静脈の登録が終わったときの結果のメール (成功・失敗とも。Refs ippoan/alc-app#745 #813)。
//!
//! 端末が登録の終わりに結果を `POST /vein/enroll-reports` で送ると、日報と同じ宛先 ([`crate::pg::recipients`]) へ 1 通送る。
//! メールの前に `vein_enroll_reports` へ 1 行保存する (alc-migrations 248。撮影は DB に置かない)。失敗の報告は、撮影を暗号化して
//! R2 に 24 時間だけ置く ([`crate::enroll_trail`]。Refs ippoan/alc-app-s3#390)。端末は乗務員の ID しか送らず、氏名はここで引く
//! (本人・似ていた相手)。送り手か宛先が無ければ送らずに 200 `{sent:false, reason}`。構造は [`crate::mismatch_alert`] に寄せてある。

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use chrono::{DateTime, Utc};

use crate::report::{deliver, device_name, jst, single_line};
use crate::VeinState;

/// 枚ごとの判定の上限 (端末が撮るのは 10 回まで)
pub const SHOTS_MAX: usize = 20;
/// 参考 (NEAR) の上限
pub const NEAR_MAX: usize = 100;
/// 文字列の上限
pub const TEXT_MAX: usize = 64;
/// 整数の上限
pub const INT_MAX: i64 = 100_000;

/// 他の人との点数 (`scores` = s0, s1, s2。`coarse` = 粗い比較。出せなければ `None`)
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Rival {
    pub employee_id: Uuid,
    pub scores: Vec<i64>,
    #[serde(default)]
    pub coarse: Option<i64>,
}

/// 撮った 1 枚の判定。`verdict` = `ok` / `self` (自分の他の枚と合わない) / `other` (他の人と似ている。`rival` が付く)
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ShotResult {
    pub n: i64,
    pub verdict: String,
    #[serde(default)]
    pub rival: Option<Rival>,
}

/// 規則 A はかすったが厳しい線に届かなかった相手 (参考。抜かない)
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Near {
    pub shot: i64,
    #[serde(flatten)]
    pub rival: Rival,
}

/// `POST /vein/enroll-reports` の本文
#[derive(Debug, Clone, Deserialize)]
pub struct Report {
    /// `success` / `failure`
    pub result: String,
    /// 登録した乗務員
    pub employee_id: Uuid,
    /// 失敗の理由 (`not_enough` / `others_unavailable` / `collision` / それ以外は短い文)
    #[serde(default)]
    pub reason: Option<String>,
    /// 撮影回数
    #[serde(default)]
    pub shots: Option<i64>,
    /// 残した枚数
    #[serde(default)]
    pub kept: Option<i64>,
    /// 線 (規則。`A` / `C` など)
    #[serde(default)]
    pub line: Option<String>,
    /// 成功の扱い: `pending` / `auto_approved` / `device_pending`
    #[serde(default)]
    pub outcome: Option<String>,
    /// 比べる相手から外した人数
    #[serde(default)]
    pub others_skipped: Option<i64>,
    #[serde(default)]
    pub shot_results: Vec<ShotResult>,
    #[serde(default)]
    pub near: Vec<Near>,
    /// 登録 1 回ごとの番号 (端末で作る。古い端末は送らない)
    #[serde(default)]
    pub run_id: Option<Uuid>,
    /// 撮った枚 (失敗のときだけ使い、暗号化して R2 に 24 時間置く。成功のときは捨てる)。既存の撮影回数 `shots` とは別。
    /// 上限・形の検査は [`crate::enroll_trail`] がして、通らない枚は捨てる (報告は 422 にしない)
    #[serde(default)]
    pub shot_images: Option<Vec<EnrollShot>>,
}

/// 撮った 1 枚 (`n` = 何枚目、`shot` = base64 の生のテンプレートか 0xbdbd の特徴量)
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EnrollShot {
    pub n: u8,
    pub shot: String,
}

fn int_ok(n: i64) -> bool {
    (0..=INT_MAX).contains(&n)
}

fn rival_ok(r: &Rival) -> bool {
    r.scores.len() == 3 && r.scores.iter().all(|s| int_ok(*s)) && r.coarse.is_none_or(int_ok)
}

impl Report {
    /// 形の検査 (違えば 422 にする)
    pub fn valid(&self) -> bool {
        let text_ok =
            |t: &Option<String>| t.as_deref().is_none_or(|s| s.chars().count() <= TEXT_MAX);
        matches!(self.result.as_str(), "success" | "failure")
            && text_ok(&self.reason)
            && text_ok(&self.line)
            && self
                .outcome
                .as_deref()
                .is_none_or(|o| matches!(o, "pending" | "auto_approved" | "device_pending"))
            && [self.shots, self.kept, self.others_skipped]
                .iter()
                .all(|n| n.is_none_or(int_ok))
            && self.shot_results.len() <= SHOTS_MAX
            && self.shot_results.iter().all(|s| {
                int_ok(s.n)
                    && match s.verdict.as_str() {
                        "ok" | "self" => s.rival.is_none(),
                        "other" => s.rival.as_ref().is_some_and(rival_ok),
                        _ => false,
                    }
            })
            && self.near.len() <= NEAR_MAX
            && self
                .near
                .iter()
                .all(|n| int_ok(n.shot) && rival_ok(&n.rival))
    }

    /// 氏名を引く乗務員 (本人と、似ていた相手。重複なし)
    pub fn employee_ids(&self) -> Vec<Uuid> {
        let mut ids = vec![self.employee_id];
        let others = self
            .shot_results
            .iter()
            .filter_map(|s| s.rival.as_ref())
            .chain(self.near.iter().map(|n| &n.rival))
            .map(|r| r.employee_id);
        for id in others {
            if !ids.contains(&id) {
                ids.push(id);
            }
        }
        ids
    }

    pub(crate) fn succeeded(&self) -> bool {
        self.result == "success"
    }
}

/// DB で引いた氏名と宛先
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Context {
    /// 生きている社員の (id, 氏名)
    pub names: Vec<(Uuid, String)>,
    pub emails: Vec<String>,
}

fn name_of(names: &[(Uuid, String)], id: Uuid) -> String {
    names
        .iter()
        .find(|(e, _)| *e == id)
        .map_or_else(|| "不明な乗務員".to_owned(), |(_, n)| single_line(n))
}

fn scores_text(r: &Rival) -> String {
    let scores: Vec<String> = r.scores.iter().map(i64::to_string).collect();
    let coarse = r.coarse.map_or("-".to_owned(), |c| c.to_string());
    format!("点数 {} ・粗い比較 {coarse}", scores.join("/"))
}

fn reason_text(reason: Option<&str>) -> String {
    match reason {
        Some("not_enough") => "良い撮影が 6 枚そろわなかった".to_owned(),
        Some("others_unavailable") => "他の人の記録を取れなかった".to_owned(),
        Some("collision") => "モジュールの重複検査で他の人と一致した".to_owned(),
        Some(other) => single_line(other),
        None => "不明".to_owned(),
    }
}

fn outcome_text(outcome: Option<&str>) -> &'static str {
    match outcome {
        Some("auto_approved") => "自動承認",
        Some("device_pending") => "この端末だけ承認待ち",
        Some("pending") => "承認待ち",
        _ => "不明",
    }
}

/// 件名
pub fn subject(employee: &str, succeeded: bool, device: &str) -> String {
    format!(
        "指静脈の登録: {} さん {} ({})",
        single_line(employee),
        if succeeded { "成功" } else { "失敗" },
        single_line(device)
    )
}

/// 件名と本文 (text)
pub fn compose(report: &Report, names: &[(Uuid, String)], device: &str) -> (String, String) {
    let who = name_of(names, report.employee_id);
    let count = |n: Option<i64>| n.map_or("-".to_owned(), |n| n.to_string());
    let mut body = format!(
        "{who} さんの指静脈の登録が終わりました (端末 {})。\n\n",
        single_line(device)
    );
    if report.succeeded() {
        body.push_str(&format!(
            "結果: 成功 ({} 枚で登録)\n撮影: {} 回\n線: {}\n承認: {}\n",
            count(report.kept),
            count(report.shots),
            report.line.as_deref().map_or("-".to_owned(), single_line),
            outcome_text(report.outcome.as_deref()),
        ));
    } else {
        let self_n = report
            .shot_results
            .iter()
            .filter(|s| s.verdict == "self")
            .count();
        let other_n = report
            .shot_results
            .iter()
            .filter(|s| s.verdict == "other")
            .count();
        body.push_str(&format!(
            "結果: 失敗\n理由: {}\n撮影: {} 回 (残せた枚: {})\n自分の他の枚と合わない枚: {self_n}\n他の人と似ていた枚: {other_n}\n",
            reason_text(report.reason.as_deref()),
            count(report.shots),
            count(report.kept),
        ));
    }
    body.push_str(&format!(
        "比べる相手から外した人数: {}\n",
        count(report.others_skipped)
    ));
    if !report.shot_results.is_empty() {
        body.push_str("\n枚ごとの判定:\n");
        let mut shots: Vec<&ShotResult> = report.shot_results.iter().collect();
        shots.sort_by_key(|s| s.n);
        for s in shots {
            let verdict = match (s.verdict.as_str(), &s.rival) {
                ("self", _) => "× 自分の他の枚と合わない".to_owned(),
                ("other", Some(r)) => format!(
                    "× 他の人と似ている ({} さん・{})",
                    name_of(names, r.employee_id),
                    scores_text(r)
                ),
                _ => "○".to_owned(),
            };
            body.push_str(&format!("・{} 枚目: {verdict}\n", s.n));
        }
    }
    if !report.near.is_empty() {
        body.push_str(
            "\n参考 (規則 A はかすったが、厳しい線に届かなかった相手。枚は抜いていません):\n",
        );
        for n in &report.near {
            body.push_str(&format!(
                "・{} 枚目: {} さん・{}\n",
                n.shot,
                name_of(names, n.rival.employee_id),
                scores_text(&n.rival)
            ));
        }
    }
    (subject(&who, report.succeeded(), device), body)
}

/// 送った結果。`reason` は送らなかった理由
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sent {
    pub sent: bool,
    pub reason: Option<&'static str>,
    pub delivered: usize,
    pub failed: usize,
}

fn not_sent(reason: &'static str) -> Sent {
    Sent {
        sent: false,
        reason: Some(reason),
        delivered: 0,
        failed: 0,
    }
}

/// 送り手が無ければ DB も引かない。宛先が無ければ送らない。失敗は呼び手には出さず `Sent` に数える
pub async fn notify(
    state: &VeinState,
    tenant_id: Uuid,
    device_id: Option<&str>,
    report: &Report,
) -> Result<Sent, alc_core_wasm::DbError> {
    let Some(mailer) = state.mailer.clone() else {
        return Ok(not_sent("mail_unavailable"));
    };
    let ctx = state
        .templates
        .enroll_report_context(tenant_id, &report.employee_ids())
        .await?;
    if ctx.emails.is_empty() {
        return Ok(not_sent("no_recipients"));
    }
    let names = match &state.labels {
        Some(labels) => labels.labels(tenant_id).await,
        None => None,
    };
    let device = device_id.map_or("端末不明".to_owned(), |d| {
        device_name(d, names.as_ref())
    });
    let (subject, body) = compose(report, &ctx.names, &device);
    let log = |m: &str| tracing::error!("{m}");
    let (delivered, failed) = deliver(&mailer, ctx.emails, &subject, &body, &log).await;
    Ok(Sent {
        sent: delivered > 0,
        reason: None,
        delivered,
        failed,
    })
}

/// 世代が育った (study-check の `keep` で、越えた件を本へ移して承認済みの新しい世代にした) ことの知らせ。生体データは載せない。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrownMail {
    pub employee_id: Uuid,
    /// 新しい世代の番号
    pub generation: i32,
    /// 本の枚数 (育つ前)
    pub before: usize,
    /// 本の枚数 (育った後)
    pub after: usize,
    /// 育った世代の作った時刻
    pub at: DateTime<Utc>,
}

/// 育った知らせの件名と本文 (text)。時刻は日本時間。管理画面で世代を見る・1 つ前に戻す案内つき。
pub fn compose_grown(mail: &GrownMail, who: &str, device: &str) -> (String, String) {
    let who = single_line(who);
    let device = single_line(device);
    let subject = format!(
        "指静脈の記録が育ちました: {who} さん {} 世代目 ({device})",
        mail.generation
    );
    let body = format!(
        "{who} さんの指静脈の記録が育ちました (端末 {device} の照合で)。\n\n\
         世代: {} 世代目 (判定なしで承認済み。全端末へ配ります)\n\
         本の枚数: {} 枚 → {} 枚 (厳しい線を通った {} 枚を覚えから本へ移しました)\n\
         時刻: {} (日本時間)\n\n\
         管理画面の「指静脈」の人ごとのタブで、世代の一覧を見られます。\n\
         おかしいと思ったら、同じ画面から 1 つ前の世代へ戻せます (戻した世代は、あとで承認し直せます)。\n",
        mail.generation,
        mail.before,
        mail.after,
        mail.after.saturating_sub(mail.before),
        mail.at.with_timezone(&jst()).format("%Y-%m-%d %H:%M"),
    );
    (subject, body)
}

/// 育った知らせを、登録結果のメールと同じ送り手・宛先へ送る。送り手が無ければ DB も引かない。宛先が無ければ送らない。
/// 失敗は `Sent` に数えるだけ (呼び手は育てるのを失敗にしない)
pub async fn notify_grown(
    state: &VeinState,
    tenant_id: Uuid,
    device_id: &str,
    mail: &GrownMail,
) -> Result<Sent, alc_core_wasm::DbError> {
    let Some(mailer) = state.mailer.clone() else {
        return Ok(not_sent("mail_unavailable"));
    };
    let ctx = state
        .templates
        .enroll_report_context(tenant_id, &[mail.employee_id])
        .await?;
    if ctx.emails.is_empty() {
        return Ok(not_sent("no_recipients"));
    }
    let names = match &state.labels {
        Some(labels) => labels.labels(tenant_id).await,
        None => None,
    };
    let device = device_name(device_id, names.as_ref());
    let (subject, body) = compose_grown(mail, &name_of(&ctx.names, mail.employee_id), &device);
    let log = |m: &str| tracing::error!("{m}");
    let (delivered, failed) = deliver(&mailer, ctx.emails, &subject, &body, &log).await;
    Ok(Sent {
        sent: delivered > 0,
        reason: None,
        delivered,
        failed,
    })
}
