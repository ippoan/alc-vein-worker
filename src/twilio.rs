//! 電話の発信 ([`alc_vein::call::Poster`]) の Workers での実装: `fetch` で Twilio の REST API に form を POST する。
//! 設定の読み出しは `src/lib.rs` (`call_service`)。
//!
//! 10 秒で打ち切る (`AbortController`)。2xx 以外・タイムアウト・通信の失敗はどれも段の名前だけの `CallError` に落とす
//! (応答の本文・URL・番号はログに出さない)。JS の値は `Send` でないので `SendFuture` で包む (Workers は単一 thread)。
//!
//! このファイルは wasm 専用で、CI のテストと coverage の gate の外 (確かめるのは本番の実物)。

use std::time::Duration;

use alc_vein::call::{CallError, FormRequest, Poster};
use futures_util::future::{select, BoxFuture, Either};
use worker::send::SendFuture;
use worker::wasm_bindgen::JsValue;
use worker::{AbortController, Delay, Fetch, Headers, Method, Request, RequestInit};

const TIMEOUT: Duration = Duration::from_secs(10);

pub struct TwilioPoster;

impl Poster for TwilioPoster {
    fn post<'a>(&'a self, req: &'a FormRequest) -> BoxFuture<'a, Result<(), CallError>> {
        Box::pin(SendFuture::new(async move {
            let headers = Headers::new();
            headers
                .set("Authorization", &req.authorization)
                .and_then(|_| headers.set("Content-Type", "application/x-www-form-urlencoded"))
                .map_err(|_| CallError("build"))?;
            let mut init = RequestInit::new();
            init.with_method(Method::Post)
                .with_headers(headers)
                .with_body(Some(JsValue::from_str(&req.body)));
            let request =
                Request::new_with_init(&req.url, &init).map_err(|_| CallError("build"))?;
            let controller = AbortController::default();
            let signal = controller.signal();
            let fetch = Fetch::Request(request);
            let send = Box::pin(async { fetch.send_with_signal(&signal).await });
            let outcome = select(send, Box::pin(Delay::from(TIMEOUT))).await;
            match outcome {
                Either::Left((Ok(resp), _)) if (200..300).contains(&resp.status_code()) => Ok(()),
                Either::Left((Ok(_), _)) => Err(CallError("status")),
                Either::Left((Err(_), _)) => Err(CallError("send")),
                Either::Right(_) => {
                    controller.abort();
                    Err(CallError("timeout"))
                }
            }
        }))
    }
}
