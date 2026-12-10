//! 不一致が続いたとき (メールと同じ判定。[`crate::mismatch_alert`]) に、Twilio の REST API で管理者の電話へ発信する
//! (Refs ippoan/alc-app#813)。
//!
//! `POST https://api.twilio.com/2010-04-01/Accounts/{AccountSid}/Calls.json` (Basic 認証 `AccountSid:AuthToken`、
//! form: `To` / `From` / `Twiml`)。HTTP そのものは [`Poster`] の後ろ (Worker では `fetch`、テストでは偽物) で、
//! ここは宛先・認証ヘッダ・form の組み立てだけを持つ。読み上げるのは端末名と回数だけで、氏名は読まない。
//!
//! 設定は Worker の secret / 変数だけ (`TWILIO_ACCOUNT_SID` / `TWILIO_AUTH_TOKEN` / `TWILIO_FROM` /
//! `VEIN_ALERT_CALL_TO`)。1 つでも無ければ [`CallConfig::from_parts`] が `None` を返し、発信しない。
//! エラーは段の名前だけを持つ ([`CallError`])。番号・SID・トークン・応答の本文をログに出さない。

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use futures_util::future::BoxFuture;
use std::sync::Arc;

use crate::report::single_line;

/// 発信の設定 (Worker の secret / 変数から作る)
#[derive(Clone, PartialEq, Eq)]
pub struct CallConfig {
    account_sid: String,
    auth_token: String,
    from: String,
    to: String,
}

impl std::fmt::Debug for CallConfig {
    /// 値を出さない (ログ・panic の文面に番号やトークンが載らないように)
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CallConfig(..)")
    }
}

impl CallConfig {
    /// 4 つの値が全部あって空でなければ `Some`。前後の空白は落とす
    pub fn from_parts(
        account_sid: Option<String>,
        auth_token: Option<String>,
        from: Option<String>,
        to: Option<String>,
    ) -> Option<Self> {
        let pick = |v: Option<String>| Some(v?.trim().to_owned()).filter(|s| !s.is_empty());
        Some(Self {
            account_sid: pick(account_sid)?,
            auth_token: pick(auth_token)?,
            from: pick(from)?,
            to: pick(to)?,
        })
    }
}

/// 送る POST 1 本 (Worker の `fetch` が、この通りに送る)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FormRequest {
    pub url: String,
    /// `Authorization` ヘッダの値 (`Basic ...`)
    pub authorization: String,
    /// `application/x-www-form-urlencoded` の本文
    pub body: String,
}

/// 発信の失敗。持つのは段の名前だけ (番号・応答の本文・ランタイムのエラー文を持たない)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallError(pub &'static str);

/// HTTP の送り手 (Worker では `fetch` + タイムアウト、テストでは偽物)。2xx 以外・タイムアウトは `Err`
pub trait Poster: Send + Sync {
    fn post<'a>(&'a self, req: &'a FormRequest) -> BoxFuture<'a, Result<(), CallError>>;
}

pub type SharedPoster = Arc<dyn Poster>;

/// 設定と送り手 (`VeinState` が持つ。設定が揃わなければ作られない)
#[derive(Clone)]
pub struct CallService {
    config: CallConfig,
    poster: SharedPoster,
}

impl CallService {
    pub fn new(config: CallConfig, poster: SharedPoster) -> Self {
        Self { config, poster }
    }

    /// 1 本発信する
    pub async fn place(&self, twiml: &str) -> Result<(), CallError> {
        self.poster.post(&request(&self.config, twiml)).await
    }
}

/// form の値の %エンコード (英数字と `-._~` 以外を `%XX` にする)
fn encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Twilio への POST を組み立てる
pub fn request(config: &CallConfig, twiml: &str) -> FormRequest {
    let credentials = format!("{}:{}", config.account_sid, config.auth_token);
    FormRequest {
        url: format!(
            "https://api.twilio.com/2010-04-01/Accounts/{}/Calls.json",
            encode(&config.account_sid)
        ),
        authorization: format!("Basic {}", STANDARD.encode(credentials)),
        body: format!(
            "To={}&From={}&Twiml={}",
            encode(&config.to),
            encode(&config.from),
            encode(twiml)
        ),
    }
}

/// XML の本文に入れる文字列のエスケープ
fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c => out.push(c),
        }
    }
    out
}

/// 読み上げの TwiML。端末名 (1 行にして XML エスケープ) と回数だけで、氏名は含めない
pub fn twiml(device_name: &str, window_minutes: i64, count: usize) -> String {
    format!(
        "<Response><Say language=\"ja-JP\">指静脈の不一致が続いています。端末 {}。{window_minutes}分以内に {count} 回です。</Say></Response>",
        xml_escape(&single_line(device_name))
    )
}
