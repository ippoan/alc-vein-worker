//! 登録の失敗の跡の置き場 ([`alc_vein::enroll_trail::TrailStore`]) の Workers での実装: R2 の binding `ENROLL_TRAIL`
//! (bucket `alc-crash-logs`、prefix `vein-enroll-trail/`。lifecycle が 1 日で消す。Refs ippoan/alc-app-s3#390)。
//!
//! `TrailStore` は `Send + Sync` で `Send` な future を返す。`Bucket` と future は JS の値で `Send` でないので、
//! `worker::send` の `SendWrapper`・`SendFuture` で包む (Workers は単一 thread。`src/mail.rs` と同じ形)。
//!
//! エラーは段の名前だけを持つ `TrailError` に落とす。**key・中身・ランタイムの生のエラー文はログに出さない。**
//! このファイルは wasm 専用で、CI のテストと coverage の gate の外。

use alc_vein::enroll_trail::{TrailError, TrailStore};
use futures_util::future::BoxFuture;
use worker::send::{SendFuture, SendWrapper};
use worker::{Bucket, HttpMetadata};

/// 1 回の list で読む key の上限 (R2 の既定・最大は 1000)。乗務員 1 人の 1 日ぶんには十分
const LIST_PAGES_MAX: usize = 5;

pub struct R2TrailStore {
    bucket: SendWrapper<Bucket>,
}

impl R2TrailStore {
    pub fn new(bucket: Bucket) -> Self {
        Self {
            bucket: SendWrapper::new(bucket),
        }
    }
}

impl TrailStore for R2TrailStore {
    fn put(&self, key: String, body: String) -> BoxFuture<'_, Result<(), TrailError>> {
        Box::pin(SendFuture::new(async move {
            self.bucket
                .put(key, body)
                .http_metadata(HttpMetadata {
                    content_type: Some("application/json".to_owned()),
                    ..Default::default()
                })
                .execute()
                .await
                .map(|_| ())
                .map_err(|_| TrailError("put"))
        }))
    }

    fn list(&self, prefix: String) -> BoxFuture<'_, Result<Vec<String>, TrailError>> {
        Box::pin(SendFuture::new(async move {
            let mut keys = Vec::new();
            let mut cursor: Option<String> = None;
            for _ in 0..LIST_PAGES_MAX {
                let mut req = self.bucket.list().prefix(prefix.clone());
                if let Some(c) = cursor.take() {
                    req = req.cursor(c);
                }
                let page = req.execute().await.map_err(|_| TrailError("list"))?;
                keys.extend(page.objects().iter().map(|o| o.key()));
                match page.cursor() {
                    Some(c) if page.truncated() => cursor = Some(c),
                    _ => break,
                }
            }
            Ok(keys)
        }))
    }

    fn get(&self, key: String) -> BoxFuture<'_, Result<Option<String>, TrailError>> {
        Box::pin(SendFuture::new(async move {
            let Some(obj) = self
                .bucket
                .get(key)
                .execute()
                .await
                .map_err(|_| TrailError("get"))?
            else {
                return Ok(None);
            };
            match obj.body() {
                Some(body) => body.text().await.map(Some).map_err(|_| TrailError("read")),
                None => Ok(None),
            }
        }))
    }
}
