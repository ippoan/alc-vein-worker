//! 指静脈 (Waveshare Finger Vein Module) の登録と 1:N 照合をサーバーで回す crate
//! (Refs ippoan/vein-match#20)。
//!
//! 照合の本体は XGComApi.dll と一致させた Rust 実装 `vein-match-search`
//! (private repo ippoan/vein-match を git 依存で tag 固定) にあり、この crate は
//! alc-vein Worker (この repo の直下) から見た窓口になる。登録データ (テンプレート) の正本はサーバーの
//! `vein_templates` (migrations/151)。学習 (テンプレートの更新) はオンライン照合
//! (`POST /vein/identify`) のときだけで、オフライン (alc-app 同梱の wasm) では学習しない。
//!
//! - [`matcher`]: 特徴量の検査・テンプレートの組み立て・1:N 照合 (DB を持たない)
//! - [`repo`]: `vein_templates` の読み書き (trait・型・SQL の定数)
//! - [`pg`]: その tokio-postgres 実装 (共通 crate `alc-worker-db` のテナントの transaction に載せる。接続は持たない)
//! - [`routes`]: 4 本の口
//! - [`auth_shots`]: 認証ログ (撮影と判定) の口
//! - 覚えから選ぶ入れ替え ([`refine`]): モジュールの覚えから本人の件を選び、端末に配る記録の弱い本と入れ替える
//! - 日報メール ([`report`]): 毎朝の「指静脈の日報」(定時実行とテスト送信の口)
//! - 登録の結果のメール ([`enroll_report`]): 登録が終わった端末が送る結果 (`POST /vein/enroll-reports`) を管理者へ 1 通 (`vein_enroll_reports` にも保存し、認証の一覧 [`auth_log`] に出す)
//! - 登録の失敗の跡 ([`enroll_trail`]): 失敗の報告を撮影 (暗号化) ごと R2 に 24 時間置き、`GET /vein/enroll-reports` で読む
//! - 診断の結果 ([`diagnosis_trail`]): 端末の診断画面が送る結果と撮影 (どちらも暗号化) を R2 に 1 日置き、`GET /vein/diagnosis-reports` で管理者・開発者が読む
//! - 記録の弱い 1 枚の置き換え ([`record_replace`]): 診断の撮影で、配っている記録のどの回とも合わない 1 枚を置き換える提案と、押されたときの新しい世代
//! - 顔認証の結果 ([`face_events`]): 画面が送る照合・登録の結果 (`POST /vein/face-events`) を `face_auth_events` に残し、認証の一覧・不一致が続いたときのメール・登録の結果のメール・日報の節に使う
//! - 日報の照合・覚えの確かめの節 ([`report_events`]): 端末が送る照合 1 回ごとの記録 (`POST /vein/match-events`) の集計と文面

pub mod auth_log;
pub mod auth_shots;
pub mod capture_mark_alert;
pub mod diagnosis_trail;
pub mod enroll_report;
pub mod enroll_trail;
pub mod face_events;
pub mod generations;
pub mod matcher;
pub mod mismatch_alert;
pub mod pg;
pub mod record_replace;
pub mod refine;
pub mod repo;
pub mod report;
pub mod report_events;
pub mod routes;

use std::sync::Arc;

use crate::repo::VeinTemplatesRepository;

/// vein 用の最小 State。Worker は `routes::tenant_router().with_state(..)` で
/// tenant 系ルートに merge する。repo は trait object で持つ (テストが mock に差し替える)。
#[derive(Clone)]
pub struct VeinState {
    pub templates: Arc<dyn VeinTemplatesRepository>,
    /// 認証ログの撮影を暗号化・復号する鍵 (Secrets Store の `SSO_ENCRYPTION_KEY`)。worker が
    /// [`auth_shots::needs_key`] の口のときだけ取る。取れなければ `None` (その口は 500 `encryption_key_missing`)
    pub auth_shot_key: Option<String>,
    /// 日報のテスト送信の送り手 (Worker では `send_email` の binding)。無ければ `POST /vein/daily-report-test` は 503
    pub mailer: Option<report::SharedMailer>,
    /// 日報・重複の知らせに出す端末名の引き手 (Worker では auth-worker の `DeviceLabelsEntrypoint` の RPC。本番だけ)。
    /// 無ければ代わりの名 ([`report::device_name`])
    pub labels: Option<report::SharedDeviceLabels>,
    /// 登録の失敗の跡の置き場 (Worker では R2 の binding `ENROLL_TRAIL`)。無ければ置かず、`GET /vein/enroll-reports` は 503
    pub enroll_trail: Option<enroll_trail::SharedTrailStore>,
}
