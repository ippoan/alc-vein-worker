//! 日報・重複の知らせの端末名 (`alc_vein::report::DeviceLabels`) の Workers での実装:
//! auth-worker の named entrypoint `DeviceLabelsEntrypoint` の RPC `labelsInternal` (Service Binding `AUTH_DEVICE_LABELS`、本番だけ)。
//! 共有の秘密は持たない (呼べるのは binding を持つこの worker だけ)。Refs ippoan/alc-vein-worker#53
//!
//! 値と future は JS の値で `Send` でないので、`worker::send` の `SendWrapper`・`SendFuture` で包む (Workers は単一 thread)。
//! 戻り値は `Array<{ device_id, label }>` (どちらも空でない文字列の要素だけ拾う)。null・形が違う・throw はどれも `None`
//! (理由は捨てる。日報は代わりの名で書く)。
//!
//! このファイルは wasm 専用で、CI のテストと coverage の gate の外 (確かめるのは本番の実物)。

use std::collections::HashMap;

use alc_vein::report::DeviceLabels;
use futures_util::future::BoxFuture;
use uuid::Uuid;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;
use worker::send::{SendFuture, SendWrapper};
use worker::Fetcher;

#[wasm_bindgen]
extern "C" {
    /// auth-worker の named entrypoint `DeviceLabelsEntrypoint` (binding `AUTH_DEVICE_LABELS`)
    #[wasm_bindgen(extends = js_sys::Object)]
    type DeviceLabelsRpc;

    #[wasm_bindgen(method, catch, js_name = labelsInternal)]
    fn labels_internal(this: &DeviceLabelsRpc, tenant_id: &str)
        -> Result<js_sys::Promise, JsValue>;
}

pub struct AuthDeviceLabels(SendWrapper<DeviceLabelsRpc>);

impl AuthDeviceLabels {
    pub fn new(fetcher: Fetcher) -> Self {
        Self(SendWrapper::new(fetcher.into_rpc::<DeviceLabelsRpc>()))
    }
}

/// `{ device_id, label }` の文字列の欄を読む (空は無いものとする)
fn field(value: &JsValue, key: &str) -> Option<String> {
    js_sys::Reflect::get(value, &JsValue::from_str(key))
        .ok()?
        .as_string()
        .filter(|s| !s.is_empty())
}

impl DeviceLabels for AuthDeviceLabels {
    fn labels(&self, tenant_id: Uuid) -> BoxFuture<'_, Option<HashMap<String, String>>> {
        Box::pin(SendFuture::new(async move {
            let promise = self.0.labels_internal(&tenant_id.to_string()).ok()?;
            let value = JsFuture::from(promise).await.ok()?;
            if !js_sys::Array::is_array(&value) {
                return None;
            }
            let items = js_sys::Array::from(&value);
            Some(
                items
                    .iter()
                    .filter_map(|item| Some((field(&item, "device_id")?, field(&item, "label")?)))
                    .collect(),
            )
        }))
    }
}
