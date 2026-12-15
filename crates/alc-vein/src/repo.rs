//! `vein_templates` (乗務員 1 人 1 件の指静脈テンプレート、migrations/151) の読み書き。
//!
//! ここに在るのは trait・型・SQL の定数だけで、DB 実装は [`crate::pg`] が持つ (handler のテストが
//! mock に差し替えられるよう `VeinState` は trait object で持つ)。RLS に加えて
//! `WHERE tenant_id` を明示する (staging は superuser 接続で RLS が効かないため)。

use chrono::{DateTime, Utc};
use serde::Serialize;
use uuid::Uuid;

use alc_core_wasm::DbError;

use crate::auth_log::AuthLogEntry;
use crate::auth_shots::{AuthShotStatus, Judgment, NewAuthShot, StoredShot};
use crate::report::Facts;

/// 端末が送る照合 1 回 (`POST /vein/match-events`。表は alc-migrations 239 の `vein_match_events`)。
/// 生体データは持たない (モジュールが出した番号・点数・撮影の明るさの値だけ)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewMatchEvent {
    pub device_id: String,
    pub firmware: Option<String>,
    /// `verify` (1:1) / `identify` (1:N)
    pub mode: String,
    pub expected_employee_id: Option<Uuid>,
    /// `IDENTIFIED` / `NOMATCH` / `ERROR`
    pub result: String,
    pub slot: Option<i32>,
    pub slot_employee_id: Option<Uuid>,
    /// `FV` / `FP`
    pub via: Option<String>,
    pub rule: Option<String>,
    pub score: Option<i32>,
    pub threshold: Option<i32>,
    pub thresholds: Option<Vec<i32>>,
    /// 0 = 静脈の層が候補を出さなかった
    pub fv_slot: Option<i32>,
    pub fp_slot: Option<i32>,
    pub fv_score: Option<i32>,
    pub learned_slot: Option<i32>,
    pub gray: Option<i32>,
    pub ir: Option<i32>,
    pub frames: Option<i32>,
    pub xg: Option<i32>,
    pub ident_ms: Option<i32>,
    pub error: Option<String>,
    /// 撮影の印 bH / bL (意味は未確定。入っていたらすぐメール。[`crate::capture_mark_alert`])
    pub bh: Option<i32>,
    pub bl: Option<i32>,
    pub captured_at: DateTime<Utc>,
    /// 照合した画面の URL の path (`/` で始まる。300 文字まで。alc-migrations 249)
    pub page_url: Option<String>,
    /// 照合した画面の名前 (`[a-z0-9-]` の 1〜32 文字。alc-migrations 249)
    pub screen: Option<String>,
    /// 照合のときに撮った顔写真の URL (顔と同じ置き場・同じ検査 [`crate::face_events::photo_url_of`]。alc-migrations 263)
    pub photo_url: Option<String>,
}

/// 顔認証の照合 1 回・登録 1 回 (`POST /vein/face-events`。表は alc-migrations 253 の `face_auth_events`)。
/// 写真は既存の顔写真の置き場の URL だけ ([`crate::face_events::photo_url_of`])
#[derive(Debug, Clone, PartialEq)]
pub struct NewFaceEvent {
    /// 登録済みの端末 (ブラウザの管理者・運行管理者から来た回は None)
    pub device_id: Option<String>,
    /// 誰として始めたか
    pub employee_id: Option<Uuid>,
    /// `auth` / `enroll`
    pub kind: String,
    /// `match` / `nomatch` / `success` / `failure`
    pub result: String,
    pub reason: Option<String>,
    pub best_similarity: Option<f32>,
    pub photo_url: Option<String>,
    pub screen: Option<String>,
    pub page_url: Option<String>,
    pub captured_at: DateTime<Utc>,
}

/// 覚えの確かめ 1 回 (表は alc-migrations 239 の `vein_study_check_events`。各件の中身は持たない)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewStudyCheckEvent {
    pub device_id: String,
    pub slot: Option<i32>,
    pub employee_id: Uuid,
    pub keep: bool,
    pub learned: i32,
    pub passed: i32,
    pub owner_failed: i32,
    pub others_matched: i32,
    /// `keep` のとき返した件数
    pub kept: Option<i32>,
}

/// 照合に使う 1 行 (乗務員名つき。削除済みの乗務員は含めない)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VeinTemplateRow {
    pub id: Uuid,
    pub employee_id: Uuid,
    pub name: String,
    pub template: String,
    pub updated_at: DateTime<Utc>,
    /// 記録を登録した端末の id (alc-migrations 183。登録した端末が分からない行は None)。
    pub registered_device_id: Option<String>,
}

/// `vein_templates.template_format` (alc-migrations 182)。`chara` = 特徴量から作ったテンプレート (サーバーが照合する)、
/// `module` = 端末のモジュールが作った記録全体 (サーバーは作り直さず照合もしない)。
pub const FORMAT_CHARA: &str = "chara";
pub const FORMAT_MODULE: &str = "module";

/// 端末の記録の履歴 (`vein_device_record_history.kind`、alc-migrations 230) の種類: 入れ替える前に配っていた記録。
pub const HISTORY_PREVIOUS: &str = "previous";
/// 同じく: 端末から送られてきた覚え込みの記録。
pub const HISTORY_STUDY: &str = "study";
/// 同じく: 覚えから本人の件と選んだ 1 件だけの記録 (共通の記録には足さず、他の端末で一から登録するときの候補)。
pub const HISTORY_ACCEPTED: &str = "accepted";

/// 端末ごとに足していく覚え (study-check の `keep`) のために読む履歴 (kind = [`HISTORY_ACCEPTED`]) の行数の上限。
/// 使うのは同じ件を除いた新しい方から 6 件 ([`crate::refine::KEEP_MAX`]) で、同じ件が続いても足りるよう多めに読む。
pub const KEPT_HISTORY_LIMIT: i64 = 30;

/// `GET /vein/templates` の 1 件 (オフライン照合用)。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VeinTemplateItem {
    pub employee_id: Uuid,
    pub template: String,
    pub updated_at: DateTime<Utc>,
}

/// `GET /vein/templates/pending` と `GET /vein/templates/approved` の 1 件 (テンプレートは返さない)。
/// 承認待ちの `updated_at` は承認の版 (`POST .../approve` の body に同じ値を返す)。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ApprovalItem {
    pub employee_id: Uuid,
    pub updated_at: DateTime<Utc>,
    /// 基の記録から本を抜いているときだけ (alc-migrations 240。抜いていなければ応答に出さない)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_trim: Option<BaseTrimInfo>,
}

/// 基の記録 (`vein_templates`) から本を抜いた跡 (alc-migrations 240。Refs ippoan/alc-app#745)。記録そのものは持たない。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BaseTrimInfo {
    /// 抜いた本の位置 (0 始まり、元の記録の中での順。昇順)
    pub removed_indexes: Vec<i32>,
    pub trimmed_at: DateTime<Utc>,
    /// 抜いた管理者のログインの user_id (社員 ID ではない)
    pub trimmed_by_user_id: Option<Uuid>,
}

/// `GET /vein/module-templates/pending` の 1 件 (記録の中身は返さない)。`updated_at` は承認の版
/// (`POST .../approve-by-employee` の body に同じ値を返す)。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PendingModuleItem {
    pub employee_id: Uuid,
    pub name: String,
    pub updated_at: DateTime<Utc>,
    pub registered_device_id: Option<String>,
    /// 古い画面が承認の body に付け返す端末 (世代では登録した端末と同じ。登録した端末が分からない世代は応答に出さない)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_id: Option<String>,
    /// 承認待ちの世代 (`POST /vein/generations/{generation_id}/approve` の対象)
    pub generation_id: Uuid,
    /// その人の世代の番号
    pub generation: i32,
}

/// 運行管理者 (社員) による承認の結果。`Approved` 以外は書き込んでいない。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApproveByEmployee {
    Approved,
    /// 承認者が居ない・削除済み・`role` に manager も admin も無い。
    ApproverNotManager,
    /// 承認者自身の module の記録が承認済みでない。
    ApproverNotEnrolled,
    /// 版が違う (登録し直された) か、承認待ちでない (承認済み・登録が無い)。
    Conflict,
}

/// `GET /vein/module-templates` の 1 件。`record` は端末のモジュールの記録を base64 のまま (中身は解釈しない)。
/// 配る世代 (承認済みの一番新しい世代、`?generations=1` の端末にはその端末で登録した承認待ちの新しい世代) の記録で、
/// `updated_at` はその世代の版 (`content_version`)。印が効いていれば抜いた後の記録。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ModuleRecordItem {
    pub employee_id: Uuid,
    pub record: String,
    pub updated_at: DateTime<Utc>,
    /// 配る世代を登録した端末の id (JSON では null か文字列)。
    pub registered_device_id: Option<String>,
    /// 常に false (混ぜることは無くなった。古いアプリの型が持っているので残す)。
    pub composed: bool,
    /// 記録の種類。`trimmed` = 世代の印で本を抜いた記録をそのまま返した (古い画面が登録し直しの案内に使う。
    /// Refs ippoan/alc-app#745)。`replaced` = 診断の撮影で弱い 1 枚を置き換えた世代 (origin `replace`。端末は「その場の記録を
    /// 残す」設定でも書き直す。Refs ippoan/alc-app-s3#390)。どちらでもなければ JSON に出さない
    #[serde(skip_serializing_if = "Option::is_none")]
    pub record_kind: Option<&'static str>,
    /// 配る世代の番号と id
    pub generation: i32,
    pub generation_id: Uuid,
    /// `approved` (承認済み) / `pending_own` (この端末で登録した承認待ち。`?generations=1` の端末にだけ配る)
    pub generation_state: &'static str,
}

/// 乗務員を端末ごとに一時的に外す印 1 行 (`vein_device_exclusions`、alc-migrations 223。Refs ippoan/alc-app#745)。
/// `GET /vein/device-exclusions` の 1 件 (乗務員の氏名つき)。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DeviceExclusionItem {
    pub id: Uuid,
    pub employee_id: Uuid,
    pub name: String,
    pub device_id: String,
    pub excluded_at: DateTime<Utc>,
    /// 外した管理者のログインの user_id (社員 ID ではない)
    pub excluded_by_user_id: Option<Uuid>,
    pub reason: Option<String>,
}

/// 同意の記録 1 行 (`biometric_consents`、alc-migrations 226)。`GET /vein/consents` の 1 件 (社員番号・氏名つき)。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BiometricConsentItem {
    pub id: Uuid,
    pub employee_id: Uuid,
    pub code: Option<String>,
    pub name: String,
    pub consent_version: String,
    pub agreed_at: DateTime<Utc>,
    pub device_id: Option<String>,
}

/// 同意の記録の「同意がまだの人」から外した社員 1 人 (`biometric_consent_exclusions`、alc-migrations 228)。
/// `GET /vein/consent-exclusions` の 1 件。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConsentExclusionItem {
    pub employee_id: Uuid,
    pub excluded_at: DateTime<Utc>,
}

/// 重複の通知 (`POST /vein/enroll-collisions`) を送ってよいかの判定 ([`VeinTemplatesRepository::claim_collision_notice`])。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CollisionNotice {
    /// 登録しようとした人か衝突した相手が、そのテナントの生きている社員でない (404 に写す)
    UnknownEmployee,
    /// 「指静脈の日報」のグループに使える宛先が無い (送らない。印も付けない)
    NoRecipients,
    /// 同じ (登録しようとした人, 衝突した相手, 端末) に 24 時間以内に送った (送らない)
    Throttled,
    /// 送る (印は付けた)。宛先と 2 人の氏名
    Send {
        enrolling_name: String,
        colliding_name: String,
        emails: Vec<String>,
    },
}

/// `GET /vein/record-trims` の 1 件 (効いている行。乗務員の氏名つき。記録は返さない)。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RecordTrimItem {
    pub id: Uuid,
    pub employee_id: Uuid,
    pub name: String,
    pub generation_id: Uuid,
    pub generation: i32,
    /// 世代を登録した端末 (印は世代に付くので端末ごとの印ではない。古い画面の表示のために返す)
    pub device_id: Option<String>,
    pub removed_indexes: Vec<i32>,
    pub created_at: DateTime<Utc>,
    pub created_by_user_id: Option<Uuid>,
}

/// 端末が送る「モジュールの枠に記録を書き直した」報告 (`POST /vein/device-sync-reports`。表は alc-migrations 241 の
/// `vein_device_sync_reports`)。記録そのものは持たない (hash と版だけ)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSyncReport {
    pub device_id: String,
    pub employee_id: Uuid,
    /// 書いたモジュールの枠
    pub slot: i32,
    /// 書いた記録の hash ([`crate::routes::record_hash`] と同じ形)
    pub record_hash: String,
    /// 書いた記録の版 (サーバーが配った `updated_at`)
    pub record_updated_at: DateTime<Utc>,
    /// 端末が枠に書いた時刻 (端末の時計)
    pub written_at: DateTime<Utc>,
}

/// 端末が最後に書いた報告 1 行 (乗務員 1 人の分。`GET /vein/templates/{id}/served-devices` の材料)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncReportRow {
    pub device_id: String,
    pub slot: i32,
    pub record_hash: String,
    pub record_updated_at: DateTime<Utc>,
    pub written_at: DateTime<Utc>,
    /// サーバーが報告を受けた時刻
    pub reported_at: DateTime<Utc>,
}

impl From<VeinTemplateRow> for VeinTemplateItem {
    fn from(r: VeinTemplateRow) -> Self {
        Self {
            employee_id: r.employee_id,
            template: r.template,
            updated_at: r.updated_at,
        }
    }
}

/// 世代の状態 (`vein_record_generations.status`、alc-migrations 243)。
pub const GEN_PENDING: &str = "pending";
pub const GEN_APPROVED: &str = "approved";
pub const GEN_REVOKED: &str = "revoked";

/// 世代の作られ方 (`origin`): 登録 / この端末の指を足す / 覚えから育てた / 診断の撮影で弱い 1 枚を置き換えた。
pub const ORIGIN_REGISTER: &str = "register";
pub const ORIGIN_ADD_FINGER: &str = "add_finger";
pub const ORIGIN_GROW: &str = "grow";
/// 診断の撮影で記録の弱い 1 枚を置き換えた世代 (`POST /vein/diagnosis-reports/replace`。Refs ippoan/alc-app-s3#390)
pub const ORIGIN_REPLACE: &str = "replace";

/// 承認の方法 (`approval_kind`): 自動判定 / 厳しい線を通った枚だけで組んだ (判定なし) / 管理者 / 運行管理者の指。
pub const APPROVAL_AUTO: &str = "auto";
pub const APPROVAL_STRICT_LINE: &str = "strict_line";
pub const APPROVAL_ADMIN: &str = "admin";
pub const APPROVAL_MANAGER: &str = "manager";

/// 世代に付く、効いている印 (外した枚。`vein_generation_trims` の `reverted_at` が NULL の行)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenerationTrim {
    pub id: Uuid,
    /// 外した枚の位置 (0 始まり。世代の元の記録の中での順。昇順)
    pub removed_indexes: Vec<i32>,
    /// 残りの枚で組み直した記録 (base64)。生体データなので一覧の応答には出さない
    pub trimmed_record: String,
    pub created_at: DateTime<Utc>,
    /// 外した管理者のログインの user_id (社員 ID ではない)
    pub created_by_user_id: Option<Uuid>,
}

/// 世代 1 行 (`vein_record_generations`、alc-migrations 243) と、効いている印。生きている乗務員の分だけ。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenerationRow {
    pub id: Uuid,
    pub employee_id: Uuid,
    /// 人ごとの通し番号 (1 から)
    pub generation: i32,
    /// 登録した元の記録 (base64。書き換えない)
    pub record: String,
    pub entry_count: i32,
    pub registered_device_id: Option<String>,
    /// `pending` / `approved` / `revoked`
    pub status: String,
    /// `register` / `add_finger` / `grow` / `replace` / `migrated`
    pub origin: String,
    pub approval_kind: Option<String>,
    pub approved_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
    pub revoke_reason: Option<String>,
    pub created_at: DateTime<Utc>,
    /// 端末が版として比べる値 (承認では変えず、印を付ける・戻すときだけ進める)
    pub content_version: DateTime<Utc>,
    pub trim: Option<GenerationTrim>,
}

impl GenerationRow {
    pub fn is_approved(&self) -> bool {
        self.status == GEN_APPROVED
    }

    /// 配る記録: 印が効いていれば抜いた後の記録、無ければ元の記録。
    pub fn served_record(&self) -> &str {
        self.trim
            .as_ref()
            .map_or(self.record.as_str(), |t| t.trimmed_record.as_str())
    }
}

/// 世代を作るときの承認。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GenApproval {
    /// 承認待ち
    Pending,
    /// すぐ承認済み。値は `approval_kind` ([`APPROVAL_AUTO`] / [`APPROVAL_STRICT_LINE`])
    Approved(&'static str),
}

/// 新しい世代 ([`VeinTemplatesRepository::create_generation`])。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewGeneration {
    pub employee_id: Uuid,
    pub device_id: Option<String>,
    pub record: String,
    pub origin: &'static str,
    pub approval: GenApproval,
}

/// 作った世代 (`id`・`generation`・`content_version` = 端末が版として比べる値)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatedGeneration {
    pub id: Uuid,
    pub generation: i32,
    pub content_version: DateTime<Utc>,
}

/// 承認する世代の選び方。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GenSelector {
    /// 世代の id。承認待ちか、取り消した世代 (承認し直す)
    Id(Uuid),
    /// 古い画面の承認 (`POST /vein/templates/{id}/approve`): 人と版 (`content_version`)。端末があれば登録した端末も合わせる。
    /// 承認待ちの世代だけ
    Version {
        employee_id: Uuid,
        version: DateTime<Utc>,
        device_id: Option<String>,
    },
}

/// 承認する人。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Approver {
    /// 管理者のログインの user_id
    User(Uuid),
    /// 運行管理者 (社員)。役割と承認済みの記録の検査は同じ transaction の中で行う
    Employee(Uuid),
}

/// 世代を取り消した結果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RevokeOutcome {
    Revoked,
    /// 世代が無い・もう取り消してある
    NotFound,
    /// 承認済みの最後の 1 つなので取り消さなかった (`allow_empty` でなければ)
    WouldEmpty,
}

/// 備考 1 件 (`vein_generation_notes`、alc-migrations 243)。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GenerationNote {
    pub id: Uuid,
    pub generation_id: Uuid,
    pub employee_id: Uuid,
    /// その人の世代の番号
    pub generation: i32,
    pub body: String,
    pub tags: Vec<String>,
    /// 書いたログイン管理者の user_id
    pub author_user_id: Uuid,
    pub created_at: DateTime<Utc>,
    pub retracted_at: Option<DateTime<Utc>>,
    pub retracted_by_user_id: Option<Uuid>,
}

/// 備考の検索 (`GET /vein/generation-notes`)。取り下げた備考は含めない。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct NoteSearch {
    /// 本文の部分一致 (大文字小文字を区別しない)
    pub query: Option<String>,
    pub tag: Option<String>,
    pub employee_id: Option<Uuid>,
    pub limit: i64,
}

/// 世代ごとの備考の件数 (取り下げを除く)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoteCount {
    pub generation_id: Uuid,
    pub count: i64,
}

/// `vein_templates` の SQL。実装は `crate::pg` (worker と `tests/sql_db.rs` のテストが使う) で、そこが
/// これを使う (placeholder は `$n`)。
/// RLS に加えて `WHERE tenant_id` を明示する。
pub mod sql {
    /// 乗務員のテンプレートを登録し直す。$1 tenant_id / $2 employee_id / $3 template / $4 template_format
    /// (`chara` か `module`) / $5 registered_device_id (登録した端末の id。無ければ NULL) → updated_at (乗務員が居なければ 0 行)。
    /// 登録は常に承認待ち (`approved_at` / `approved_by` / `approved_by_employee_id` = NULL)。上書きも承認待ちに戻す (migration 181 / 185)。
    /// 登録した端末も上書きする (登録し直しで $5 が NULL なら NULL に戻る。migration 183)。
    /// 形式も上書きする (module の行を chara で登録し直したら chara に戻る。逆も同じ。migration 182)。
    /// 基の記録から本を抜いた跡と、退避した元の記録も消す (新しい記録が基になる。migration 240)。
    pub const UPSERT: &str = r#"INSERT INTO vein_templates (tenant_id, employee_id, template, template_format, registered_device_id, approved_at, approved_by)
    SELECT e.tenant_id, e.id, $3, $4, $5, NULL::timestamptz, NULL::uuid FROM employees e
    WHERE e.tenant_id = $1 AND e.id = $2 AND e.deleted_at IS NULL
    ON CONFLICT (tenant_id, employee_id)
    DO UPDATE SET template = EXCLUDED.template, template_format = EXCLUDED.template_format,
        registered_device_id = EXCLUDED.registered_device_id, updated_at = NOW(), approved_at = NULL, approved_by = NULL,
        approved_by_employee_id = NULL,
        original_record = NULL, base_trimmed_indexes = NULL, base_trimmed_at = NULL, base_trimmed_by_user_id = NULL
    RETURNING updated_at"#;

    /// 登録の履歴を 1 行足す ([`UPSERT`] が行を返したときだけ、同じ transaction で)。拠点カメラの録画から
    /// 登録の前後を切り出す cron が読む (ippoan/alc-cam#2、migration 187)。上書きしない。
    /// $1 tenant_id / $2 employee_id / $3 registered_device_id (無ければ NULL)。is_dev は列の DEFAULT
    /// (`app.device_dev` の設定値) で決まるので書かない。
    pub const INSERT_ENROLL_EVENT: &str =
        "INSERT INTO alc_api.vein_enroll_events (tenant_id, employee_id, registered_device_id) VALUES ($1, $2, $3)";

    /// テナントの承認済みの、$2 の形式のテンプレート (削除済みの乗務員を除く、登録順)。照合 (identify) と
    /// `GET /vein/templates` は `chara`、`GET /vein/module-templates` は `module`。承認待ちは載せない。
    /// $1 tenant_id / $2 template_format → id, employee_id, name, template, updated_at, registered_device_id。
    pub const LIST: &str = r#"SELECT v.id, v.employee_id, e.name, v.template, v.updated_at, v.registered_device_id
    FROM vein_templates v
    JOIN employees e ON e.id = v.employee_id AND e.tenant_id = v.tenant_id
    WHERE v.tenant_id = $1 AND e.deleted_at IS NULL AND v.approved_at IS NOT NULL AND v.template_format = $2
    ORDER BY v.created_at, v.id"#;

    /// 承認する (chara の行だけ。module は世代で承認する)。$4 = 一覧で見た updated_at のままで、承認待ちのときだけ (版の固定)。
    /// $1 tenant_id / $2 employee_id / $3 approved_by (承認した管理者の user_id) / $4 updated_at。0 行 = 409。
    pub const APPROVE: &str = r#"UPDATE vein_templates SET approved_at = NOW(), approved_by = $3
    WHERE tenant_id = $1 AND employee_id = $2 AND updated_at = $4 AND approved_at IS NULL AND template_format = 'chara'"#;

    /// chara の登録の人数 (承認待ちを含む、削除済みの乗務員を除く) と、$2 employee_id がその中に既に居るか。
    /// $1 tenant_id / $2 employee_id → (COUNT, BOOL)。
    pub const REGISTRATION_COUNT: &str = r#"SELECT COUNT(*), COALESCE(BOOL_OR(v.employee_id = $2), FALSE)
    FROM vein_templates v
    JOIN employees e ON e.id = v.employee_id AND e.tenant_id = v.tenant_id
    WHERE v.tenant_id = $1 AND e.deleted_at IS NULL AND v.template_format = 'chara'"#;

    /// 乗務員の旧い端末ごとの記録を消す ([`DELETE`] と同じ transaction で)。$1 tenant_id / $2 employee_id。
    pub const DELETE_DEVICE_RECORDS: &str =
        "DELETE FROM vein_device_records WHERE tenant_id = $1 AND employee_id = $2";

    /// 乗務員のテンプレート (基) を消す。$1 tenant_id / $2 employee_id。
    pub const DELETE: &str = "DELETE FROM vein_templates WHERE tenant_id = $1 AND employee_id = $2";

    /// 学習後のテンプレートの書き戻し ($4 = 読んだときの updated_at のままのときだけ)。$1 tenant_id / $2 id / $3 template。
    pub const UPDATE_LEARNED: &str = r#"UPDATE vein_templates SET template = $3, updated_at = NOW()
    WHERE tenant_id = $1 AND id = $2 AND updated_at = $4"#;

    /// 端末の記録の履歴を 1 行足す (追記だけ。生きている社員だけで、居なければ 0 行)。表は alc-migrations 230。
    /// $1 tenant_id / $2 employee_id / $3 device_id / $4 kind ([`super::HISTORY_PREVIOUS`] 等) / $5 record (base64)。
    pub const INSERT_DEVICE_RECORD_HISTORY: &str = r#"INSERT INTO vein_device_record_history
        (tenant_id, employee_id, device_id, kind, record)
    SELECT e.tenant_id, e.id, $3, $4, $5 FROM employees e
    WHERE e.tenant_id = $1 AND e.id = $2 AND e.deleted_at IS NULL"#;

    /// 端末の記録の履歴のうち、1 人の 1 端末の 1 種類の記録を新しい順に (索引
    /// `(tenant_id, employee_id, device_id, created_at DESC)` が効く形)。同じ時刻 (同じ transaction で足した行) は id の順。
    /// $1 tenant_id / $2 employee_id / $3 device_id / $4 kind / $5 行数の上限 → record。
    pub const LIST_DEVICE_RECORD_HISTORY: &str = r#"SELECT record FROM vein_device_record_history
    WHERE tenant_id = $1 AND employee_id = $2 AND device_id = $3 AND kind = $4
    ORDER BY created_at DESC, id DESC
    LIMIT $5"#;

    /// 認証ログの撮影と状態を 1 行足す (生きている乗務員だけ。居なければ 0 行)。
    /// $1 id / $2 tenant_id / $3 employee_id / $4 device_id / $5 firmware / $6 module_result / $7 module_slot /
    /// $8 module_hit / $9 module_score / $10 module_thresholds / $11 shot_kind / $12 shot_encrypted / $13 captured_at / $14 pick / $15 enroll_encrypted /
    /// $16 module_via / $17 module_rule / $18 module_fv_slot / $19 module_fp_slot / $20 module_fv_score /
    /// $21 module_fv_employee_id / $22 module_fp_employee_id。
    pub const INSERT_AUTH_SHOT: &str = r#"INSERT INTO alc_api.vein_auth_shots
        (id, tenant_id, employee_id, device_id, firmware, module_result, module_slot, module_hit, module_score,
         module_thresholds, shot_kind, shot_encrypted, captured_at, pick, enroll_encrypted,
         module_via, module_rule, module_fv_slot, module_fp_slot, module_fv_score, module_fv_employee_id, module_fp_employee_id)
    SELECT $1, e.tenant_id, e.id, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22 FROM employees e
    WHERE e.tenant_id = $2 AND e.id = $3 AND e.deleted_at IS NULL"#;

    /// 判定を 1 行足す (受けたときに 1 回、判定し直すたびに 1 回。前の判定は消さない)。candidates は JSON の文字列で渡す。
    /// $1 tenant_id / $2 shot_id / $3 logic_version / $4 method / $5 result / $6 matched_employee_id /
    /// $7 candidates / $8 error / $9 elapsed_us。
    pub const INSERT_AUTH_JUDGMENT: &str = r#"INSERT INTO alc_api.vein_auth_judgments
        (tenant_id, shot_id, logic_version, method, result, matched_employee_id, candidates, error, elapsed_us)
    VALUES ($1, $2, $3, $4, $5, $6, $7::text::jsonb, $8, $9)"#;

    /// 判定し直しの対象 (古い順。$2 = この保存時刻以降、NULL なら全部)。
    /// $1 tenant_id / $2 since / $3 limit → id, employee_id, device_id, shot_encrypted, enroll_encrypted, pick, created_at。
    pub const LIST_AUTH_SHOTS: &str = r#"SELECT id, employee_id, device_id, shot_encrypted, enroll_encrypted, pick, created_at
    FROM vein_auth_shots
    WHERE tenant_id = $1 AND ($2::timestamptz IS NULL OR created_at >= $2)
    ORDER BY created_at, id
    LIMIT $3"#;

    /// 新しい順の状態と、method ごと (self / top10) の最新の判定 (撮影そのものは選ばない)。$1 tenant_id / $2 limit。
    /// 最後の列は認証した乗務員の名前 (`employees` に無ければ NULL)。
    pub const LIST_AUTH_SHOT_STATUS: &str = r#"SELECT s.id, s.employee_id, s.device_id, s.firmware, s.module_result, s.module_slot,
        s.module_hit, s.module_score, s.module_thresholds, s.pick, s.shot_kind, s.captured_at, s.created_at, s.enroll_encrypted IS NOT NULL,
        j.logic_version, j.method, j.result, j.matched_employee_id, j.candidates::text, j.error, j.elapsed_us, j.created_at,
        t.logic_version, t.method, t.result, t.matched_employee_id, t.candidates::text, t.error, t.elapsed_us, t.created_at,
        s.module_via, s.module_rule, s.module_fv_slot, s.module_fp_slot, s.module_fv_score, e.name
    FROM vein_auth_shots s
    LEFT JOIN employees e ON e.id = s.employee_id AND e.tenant_id = s.tenant_id
    LEFT JOIN LATERAL (
        SELECT * FROM vein_auth_judgments x
        WHERE x.tenant_id = s.tenant_id AND x.shot_id = s.id AND x.method = 'self'
        ORDER BY x.created_at DESC, x.id DESC LIMIT 1
    ) j ON TRUE
    LEFT JOIN LATERAL (
        SELECT * FROM vein_auth_judgments x
        WHERE x.tenant_id = s.tenant_id AND x.shot_id = s.id AND x.method = 'top10'
        ORDER BY x.created_at DESC, x.id DESC LIMIT 1
    ) t ON TRUE
    WHERE s.tenant_id = $1
    ORDER BY s.created_at DESC, s.id DESC
    LIMIT $2"#;

    /// 端末ごとの認証の一覧 (タイムカードの形。古い順)。照合 1 回ごとの記録 (`vein_match_events`。日付と時刻は
    /// `captured_at`) と登録の結果 (`vein_enroll_reports`。`created_at`) と顔認証 (`face_auth_events`。照合・登録とも
    /// `captured_at`。alc-migrations 253) を 1 本にする。
    /// $1 tenant_id / $2 始め (以上) / $3 終わり (未満) / $4 端末 (NULL なら全端末。端末の無い登録の結果は出ない) / $5 limit
    /// → at, device_id, employee_id, 名前, module_result, kind (`auth` / `enroll`), mode, via, hit_employee_id, hit の名前,
    /// reason, outcome, shots, kept, page_url, screen (page_url・screen は照合だけ), method (`vein` / `face`),
    /// best_similarity (顔の行だけ), photo_url (顔の行と指静脈の照合の行。alc-migrations 263。登録の結果の行は NULL),
    /// id (行の id。各表の id)。
    /// 名前は生きている社員だけ (`mismatch_alert::sql::MATCH_EVENT_HITS` と同じ引き方)。
    pub const LIST_AUTH_LOG: &str = r#"SELECT l.at, l.device_id, l.employee_id, e.name, l.module_result, l.kind, l.mode, l.via,
        l.hit_employee_id, h.name, l.reason, l.outcome, l.shots, l.kept, l.page_url, l.screen,
        l.method, l.best_similarity, l.photo_url, l.id
    FROM (
        SELECT m.tenant_id, m.id, m.captured_at AS at, m.device_id,
            COALESCE(m.expected_employee_id, m.slot_employee_id) AS employee_id, m.result AS module_result,
            'auth'::text AS kind, m.mode, m.via, m.slot_employee_id AS hit_employee_id,
            NULL::text AS reason, NULL::text AS outcome, NULL::bigint AS shots, NULL::bigint AS kept,
            m.page_url, m.screen,
            'vein'::text AS method, NULL::real AS best_similarity, m.photo_url
        FROM vein_match_events m
        WHERE m.tenant_id = $1 AND m.captured_at >= $2 AND m.captured_at < $3
          AND ($4::text IS NULL OR m.device_id = $4)
        UNION ALL
        SELECT r.tenant_id, r.id, r.created_at, r.device_id, r.employee_id, r.result,
            'enroll'::text, NULL::text, NULL::text, NULL::uuid,
            r.reason, r.outcome, r.shots::bigint, r.kept::bigint, NULL::text, NULL::text,
            'vein'::text, NULL::real, NULL::text
        FROM vein_enroll_reports r
        WHERE r.tenant_id = $1 AND r.created_at >= $2 AND r.created_at < $3
          AND ($4::text IS NULL OR r.device_id = $4)
        UNION ALL
        SELECT f.tenant_id, f.id, f.captured_at, f.device_id, f.employee_id, f.result,
            f.kind, NULL::text, NULL::text, NULL::uuid,
            f.reason, NULL::text, NULL::bigint, NULL::bigint, f.page_url, f.screen,
            'face'::text, f.best_similarity, f.photo_url
        FROM face_auth_events f
        WHERE f.tenant_id = $1 AND f.captured_at >= $2 AND f.captured_at < $3
          AND ($4::text IS NULL OR f.device_id = $4)
    ) l
    LEFT JOIN employees e ON e.tenant_id = l.tenant_id AND e.id = l.employee_id AND e.deleted_at IS NULL
    LEFT JOIN employees h ON h.tenant_id = l.tenant_id AND h.id = l.hit_employee_id AND h.deleted_at IS NULL
    ORDER BY l.at, l.kind, l.id
    LIMIT $5"#;

    /// 登録の結果を 1 行足す (`POST /vein/enroll-reports`。乗務員は確かめない。表は alc-migrations 248)。
    /// $1 tenant_id / $2 device_id (NULL あり) / $3 employee_id / $4 result / $5 reason / $6 shots / $7 kept /
    /// $8 line / $9 outcome / $10 others_skipped。
    pub const INSERT_ENROLL_REPORT: &str = r#"INSERT INTO alc_api.vein_enroll_reports
        (tenant_id, device_id, employee_id, result, reason, shots, kept, line, outcome, others_skipped)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)"#;

    /// 90 日より古い撮影を消す (テナントをまたぐ。SECURITY DEFINER の関数。判定は CASCADE で消える)。消した行数を返す。
    pub const PURGE_AUTH_SHOTS: &str = "SELECT alc_api.vein_auth_shots_purge()";

    /// 照合 1 回を 1 行足す (端末の `POST /vein/match-events`。乗務員は確かめない。表は alc-migrations 239)。
    /// $1 tenant_id / $2 device_id / $3 firmware / $4 mode / $5 expected_employee_id / $6 result / $7 slot /
    /// $8 slot_employee_id / $9 via / $10 rule / $11 score / $12 threshold / $13 thresholds / $14 fv_slot /
    /// $15 fp_slot / $16 fv_score / $17 learned_slot / $18 gray / $19 ir / $20 frames / $21 xg / $22 ident_ms /
    /// $23 error / $24 captured_at / $25 bh / $26 bl / $27 page_url / $28 screen / $29 photo_url。
    pub const INSERT_MATCH_EVENT: &str = r#"INSERT INTO alc_api.vein_match_events
        (tenant_id, device_id, firmware, mode, expected_employee_id, result, slot, slot_employee_id, via, rule,
         score, threshold, thresholds, fv_slot, fp_slot, fv_score, learned_slot, gray, ir, frames, xg, ident_ms,
         error, captured_at, bh, bl, page_url, screen, photo_url)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22,
            $23, $24, $25, $26, $27, $28, $29)"#;

    /// 覚えの確かめ 1 回を 1 行足す (study-check が判定したたびに)。
    /// $1 tenant_id / $2 device_id / $3 slot / $4 employee_id / $5 keep / $6 learned / $7 passed / $8 owner_failed /
    /// $9 others_matched / $10 kept。
    pub const INSERT_STUDY_CHECK_EVENT: &str = r#"INSERT INTO alc_api.vein_study_check_events
        (tenant_id, device_id, slot, employee_id, keep, learned, passed, owner_failed, others_matched, kept)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)"#;

    /// 90 日より古い照合・覚えの確かめ・登録の結果・顔認証の行を消す (テナントをまたぐ。SECURITY DEFINER の関数)。消した行数 (4 表の合計) を返す。
    pub const PURGE_MATCH_EVENTS: &str = "SELECT alc_api.vein_match_events_purge()";

    /// 生きている社員の氏名 ($2 の id のうち、そのテナントに居る人だけ)。$1 tenant_id / $2 UUID[] → id, name。
    pub const EMPLOYEE_NAMES: &str = "SELECT e.id, e.name FROM employees e \
         WHERE e.tenant_id = $1 AND e.id = ANY($2) AND e.deleted_at IS NULL";

    /// 重複の通知の印を付ける (同じ組に 24 時間以内に付けていたら付けない)。行が返れば送ってよい。
    /// $1 tenant_id / $2 enrolling_employee_id / $3 colliding_employee_id / $4 device_id → id。
    /// 判定と印を 1 文にする (同時に 2 本来ても送るのは 1 通)。表は alc-migrations 223
    pub const CLAIM_COLLISION_NOTICE: &str = r#"INSERT INTO vein_enroll_collision_notices
        (tenant_id, enrolling_employee_id, colliding_employee_id, device_id)
    VALUES ($1, $2, $3, $4)
    ON CONFLICT (tenant_id, enrolling_employee_id, colliding_employee_id, device_id)
    DO UPDATE SET notified_at = NOW()
        WHERE vein_enroll_collision_notices.notified_at < NOW() - INTERVAL '24 hours'
    RETURNING id"#;

    /// 乗務員を端末で一時的に外す (既にあれば外した時刻・管理者・理由を上書きする)。生きている社員だけ (居なければ 0 行)。
    /// $1 tenant_id / $2 employee_id / $3 device_id / $4 excluded_by_user_id / $5 reason → id, excluded_at。
    pub const UPSERT_DEVICE_EXCLUSION: &str = r#"INSERT INTO vein_device_exclusions
        (tenant_id, employee_id, device_id, excluded_by_user_id, reason)
    SELECT e.tenant_id, e.id, $3, $4, $5 FROM employees e
    WHERE e.tenant_id = $1 AND e.id = $2 AND e.deleted_at IS NULL
    ON CONFLICT (tenant_id, employee_id, device_id)
    DO UPDATE SET excluded_at = NOW(), excluded_by_user_id = EXCLUDED.excluded_by_user_id, reason = EXCLUDED.reason
    RETURNING id, excluded_at"#;

    /// テナントの一時的に外している印 (生きている社員の分。新しい順)。
    /// $1 tenant_id → id, employee_id, name, device_id, excluded_at, excluded_by_user_id, reason。
    pub const LIST_DEVICE_EXCLUSIONS: &str = r#"SELECT x.id, x.employee_id, e.name, x.device_id, x.excluded_at, x.excluded_by_user_id, x.reason
    FROM vein_device_exclusions x
    JOIN employees e ON e.id = x.employee_id AND e.tenant_id = x.tenant_id
    WHERE x.tenant_id = $1 AND e.deleted_at IS NULL
    ORDER BY x.excluded_at DESC, x.id"#;

    /// 印を 1 つ取り消す。$1 tenant_id / $2 id。
    pub const DELETE_DEVICE_EXCLUSION: &str =
        "DELETE FROM vein_device_exclusions WHERE tenant_id = $1 AND id = $2";

    /// 端末 $2 で外している乗務員 (生きている社員だけ。古い順)。$1 tenant_id / $2 device_id → employee_id。
    pub const EXCLUDED_ON_DEVICE: &str = r#"SELECT x.employee_id FROM vein_device_exclusions x
    JOIN employees e ON e.id = x.employee_id AND e.tenant_id = x.tenant_id
    WHERE x.tenant_id = $1 AND x.device_id = $2 AND e.deleted_at IS NULL
    ORDER BY x.excluded_at, x.id"#;

    /// 生体認証符号・体温・血圧の取扱いへの同意を 1 行足す (登録のたびに。生きている社員だけ。居なければ 0 行)。
    /// $1 tenant_id / $2 employee_id / $3 consent_version / $4 device_id (端末の鍵でなければ NULL) → id。表は alc-migrations 226
    pub const INSERT_BIOMETRIC_CONSENT: &str = r#"INSERT INTO biometric_consents
        (tenant_id, employee_id, consent_version, device_id)
    SELECT e.tenant_id, e.id, $3, $4 FROM employees e
    WHERE e.tenant_id = $1 AND e.id = $2 AND e.deleted_at IS NULL
    RETURNING id"#;

    /// 同意の記録の一覧 (新しい順。削除済みの社員の行も返す — 同意の証拠なので)。$2 が NULL なら全員、
    /// あればその社員だけ。$1 tenant_id / $2 employee_id / $3 limit →
    /// id, employee_id, code, name, consent_version, agreed_at, device_id。
    pub const LIST_BIOMETRIC_CONSENTS: &str = r#"SELECT c.id, c.employee_id, e.code, e.name, c.consent_version, c.agreed_at, c.device_id
    FROM biometric_consents c
    JOIN employees e ON e.id = c.employee_id AND e.tenant_id = c.tenant_id
    WHERE c.tenant_id = $1 AND ($2::uuid IS NULL OR c.employee_id = $2)
    ORDER BY c.agreed_at DESC, c.id
    LIMIT $3"#;

    /// 社員を「同意がまだの人」から外す (既に外していれば何もしない)。生きている社員だけ (居なければ false)。
    /// $1 tenant_id / $2 employee_id / $3 excluded_by → found。
    pub const INSERT_CONSENT_EXCLUSION: &str = r#"WITH e AS (
        SELECT id FROM employees WHERE tenant_id = $1 AND id = $2 AND deleted_at IS NULL
    ), ins AS (
        INSERT INTO biometric_consent_exclusions (tenant_id, employee_id, excluded_by)
        SELECT $1, e.id, $3 FROM e
        ON CONFLICT (tenant_id, employee_id) DO NOTHING
    )
    SELECT EXISTS (SELECT 1 FROM e)"#;

    /// 「同意がまだの人」から外した社員 (新しい順)。$1 tenant_id → employee_id, excluded_at。
    pub const LIST_CONSENT_EXCLUSIONS: &str = r#"SELECT employee_id, excluded_at
    FROM biometric_consent_exclusions
    WHERE tenant_id = $1
    ORDER BY excluded_at DESC, employee_id"#;

    /// 外した社員を戻す。$1 tenant_id / $2 employee_id。
    pub const DELETE_CONSENT_EXCLUSION: &str =
        "DELETE FROM biometric_consent_exclusions WHERE tenant_id = $1 AND employee_id = $2";

    /// その端末で登録し直した乗務員の印を消す。$1 tenant_id / $2 employee_id / $3 device_id。
    pub const CLEAR_DEVICE_EXCLUSION: &str =
        "DELETE FROM vein_device_exclusions WHERE tenant_id = $1 AND employee_id = $2 AND device_id = $3";

    /// 重複の通知の行に、登録しようとした人 (A) の 1 本入りの記録を入れる (最新に差し替える。行が無ければ 0 行)。
    /// [`CLAIM_COLLISION_NOTICE`] の後に同じ transaction で流す (24 時間の間引きで送らない回でも差し替える)。
    /// $1 tenant_id / $2 enrolling_employee_id / $3 colliding_employee_id / $4 device_id / $5 enrolling_capture。
    /// 列は alc-migrations 224
    pub const SET_ENROLLING_CAPTURE: &str = r#"UPDATE vein_enroll_collision_notices SET enrolling_capture = $5
    WHERE tenant_id = $1 AND enrolling_employee_id = $2 AND colliding_employee_id = $3 AND device_id = $4"#;

    /// 登録しようとした人 $2 が相手 $3 と重複したときに撮った 1 本入りの記録 (端末 $4 の行を先に、無ければ他の端末の
    /// 新しい通知の行)。$1 tenant_id / $2 enrolling_employee_id / $3 colliding_employee_id / $4 device_id → enrolling_capture。
    pub const ENROLLING_CAPTURE: &str = r#"SELECT n.enrolling_capture FROM vein_enroll_collision_notices n
    WHERE n.tenant_id = $1 AND n.enrolling_employee_id = $2 AND n.colliding_employee_id = $3
        AND n.enrolling_capture IS NOT NULL
    ORDER BY (n.device_id = $4) DESC, n.notified_at DESC, n.id
    LIMIT 1"#;

    /// 端末が書き直したことの報告を (テナント, 端末, 乗務員) ごとに 1 行だけ持つ (生きている社員だけ。居なければ 0 行)。
    /// $1 tenant_id / $2 device_id / $3 employee_id / $4 slot / $5 record_hash / $6 record_updated_at / $7 written_at。表は alc-migrations 241
    pub const UPSERT_SYNC_REPORT: &str = r#"INSERT INTO vein_device_sync_reports
        (tenant_id, device_id, employee_id, slot, record_hash, record_updated_at, written_at)
    SELECT e.tenant_id, $2, e.id, $4, $5, $6, $7 FROM employees e
    WHERE e.tenant_id = $1 AND e.id = $3 AND e.deleted_at IS NULL
    ON CONFLICT (tenant_id, device_id, employee_id) DO UPDATE
    SET slot = EXCLUDED.slot, record_hash = EXCLUDED.record_hash, record_updated_at = EXCLUDED.record_updated_at,
        written_at = EXCLUDED.written_at, reported_at = now()"#;

    /// 乗務員 $2 の報告を端末ごとに (端末の昇順)。$1 tenant_id / $2 employee_id
    /// → device_id, slot, record_hash, record_updated_at, written_at, reported_at。
    pub const SYNC_REPORTS_OF_EMPLOYEE: &str = r#"SELECT r.device_id, r.slot, r.record_hash, r.record_updated_at, r.written_at, r.reported_at
    FROM vein_device_sync_reports r
    WHERE r.tenant_id = $1 AND r.employee_id = $2
    ORDER BY r.device_id"#;

    // ---- 世代 (vein_record_generations / vein_generation_trims / vein_generation_notes、alc-migrations 243) ----
    // 世代の行の列の並び (GEN_COLS): id, employee_id, generation, record, entry_count, registered_device_id, status, origin,
    // approval_kind, approved_at, revoked_at, revoke_reason, created_at, content_version,
    // 効いている印の id, removed_indexes, trimmed_record, 印の created_at, created_by_user_id (印が無ければ 5 つとも NULL)。

    /// 配る世代の材料: 乗務員ごとに、(1) 承認済みで一番番号が大きい世代、(2) 端末ごとに、その端末で登録した承認済みで一番番号が大きい世代
    /// (端末 $3 があればその端末の分だけ。NULL なら全部の端末の分)、(3) 承認待ちの世代のうち、その世代を登録した端末に配っている世代
    /// (その端末で登録した承認済みの最新、無ければ (1)) より新しいもの。どれを誰に配るかは `generations::serve` が選ぶ
    /// (端末 R には、R で登録した承認済みの最新があればそれ、無ければ (1)。R で登録した新しい承認待ちは R にだけ)。
    /// 削除済みの乗務員を除く、乗務員・番号の順。
    /// $1 tenant_id / $2 employee_id (NULL なら全員) / $3 device_id (NULL なら端末ごとの分は全部) → GEN_COLS。
    pub const SERVABLE_GENERATIONS: &str = r#"SELECT g.id, g.employee_id, g.generation, g.record, g.entry_count, g.registered_device_id, g.status, g.origin,
        g.approval_kind, g.approved_at, g.revoked_at, g.revoke_reason, g.created_at, g.content_version,
        t.id, t.removed_indexes, t.trimmed_record, t.created_at, t.created_by_user_id
    FROM vein_record_generations g
    JOIN employees e ON e.id = g.employee_id AND e.tenant_id = g.tenant_id
    LEFT JOIN vein_generation_trims t ON t.tenant_id = g.tenant_id AND t.generation_id = g.id AND t.reverted_at IS NULL
    LEFT JOIN (
        SELECT a.employee_id, MAX(a.generation) AS latest
        FROM vein_record_generations a
        WHERE a.tenant_id = $1 AND a.status = 'approved'
        GROUP BY a.employee_id
    ) l ON l.employee_id = g.employee_id
    LEFT JOIN (
        SELECT d.employee_id, d.registered_device_id, MAX(d.generation) AS latest
        FROM vein_record_generations d
        WHERE d.tenant_id = $1 AND d.status = 'approved' AND d.registered_device_id IS NOT NULL
            AND ($3::text IS NULL OR d.registered_device_id = $3)
        GROUP BY d.employee_id, d.registered_device_id
    ) pd ON pd.employee_id = g.employee_id AND pd.registered_device_id = g.registered_device_id
    WHERE g.tenant_id = $1 AND e.deleted_at IS NULL AND ($2::uuid IS NULL OR g.employee_id = $2)
        AND ((g.status = 'approved' AND (g.generation = l.latest OR g.generation = pd.latest))
          OR (g.status = 'pending' AND g.generation > COALESCE(pd.latest, l.latest, 0)))
    ORDER BY g.employee_id, g.generation"#;

    /// 承認済みの世代 (取り消していない全部。見比べる相手)。$1 tenant_id → GEN_COLS。乗務員・番号の順。
    pub const APPROVED_GENERATIONS: &str = r#"SELECT g.id, g.employee_id, g.generation, g.record, g.entry_count, g.registered_device_id, g.status, g.origin,
        g.approval_kind, g.approved_at, g.revoked_at, g.revoke_reason, g.created_at, g.content_version,
        t.id, t.removed_indexes, t.trimmed_record, t.created_at, t.created_by_user_id
    FROM vein_record_generations g
    JOIN employees e ON e.id = g.employee_id AND e.tenant_id = g.tenant_id
    LEFT JOIN vein_generation_trims t ON t.tenant_id = g.tenant_id AND t.generation_id = g.id AND t.reverted_at IS NULL
    WHERE g.tenant_id = $1 AND e.deleted_at IS NULL AND g.status = 'approved'
    ORDER BY g.employee_id, g.generation"#;

    /// 乗務員 1 人の世代の全部 (取り消しも)。新しい順。$1 tenant_id / $2 employee_id → GEN_COLS。
    pub const GENERATIONS_OF_EMPLOYEE: &str = r#"SELECT g.id, g.employee_id, g.generation, g.record, g.entry_count, g.registered_device_id, g.status, g.origin,
        g.approval_kind, g.approved_at, g.revoked_at, g.revoke_reason, g.created_at, g.content_version,
        t.id, t.removed_indexes, t.trimmed_record, t.created_at, t.created_by_user_id
    FROM vein_record_generations g
    JOIN employees e ON e.id = g.employee_id AND e.tenant_id = g.tenant_id
    LEFT JOIN vein_generation_trims t ON t.tenant_id = g.tenant_id AND t.generation_id = g.id AND t.reverted_at IS NULL
    WHERE g.tenant_id = $1 AND g.employee_id = $2 AND e.deleted_at IS NULL
    ORDER BY g.generation DESC"#;

    /// 世代 1 つ (取り消しも)。$1 tenant_id / $2 generation_id → GEN_COLS。
    pub const GENERATION_BY_ID: &str = r#"SELECT g.id, g.employee_id, g.generation, g.record, g.entry_count, g.registered_device_id, g.status, g.origin,
        g.approval_kind, g.approved_at, g.revoked_at, g.revoke_reason, g.created_at, g.content_version,
        t.id, t.removed_indexes, t.trimmed_record, t.created_at, t.created_by_user_id
    FROM vein_record_generations g
    JOIN employees e ON e.id = g.employee_id AND e.tenant_id = g.tenant_id
    LEFT JOIN vein_generation_trims t ON t.tenant_id = g.tenant_id AND t.generation_id = g.id AND t.reverted_at IS NULL
    WHERE g.tenant_id = $1 AND g.id = $2 AND e.deleted_at IS NULL"#;

    /// `since` 以降に作った世代 (承認待ち・承認済み・取り消しのどれも。作った時刻の古い順)。
    /// $1 tenant_id / $2 since / $3 件数の上限 → GEN_COLS。
    pub const GENERATIONS_SINCE: &str = r#"SELECT g.id, g.employee_id, g.generation, g.record, g.entry_count, g.registered_device_id, g.status, g.origin,
        g.approval_kind, g.approved_at, g.revoked_at, g.revoke_reason, g.created_at, g.content_version,
        t.id, t.removed_indexes, t.trimmed_record, t.created_at, t.created_by_user_id
    FROM vein_record_generations g
    JOIN employees e ON e.id = g.employee_id AND e.tenant_id = g.tenant_id
    LEFT JOIN vein_generation_trims t ON t.tenant_id = g.tenant_id AND t.generation_id = g.id AND t.reverted_at IS NULL
    WHERE g.tenant_id = $1 AND e.deleted_at IS NULL AND g.created_at >= $2
    ORDER BY g.created_at, g.id
    LIMIT $3"#;

    /// 同じ端末 (端末が分からない登録どうしも同じ扱い) で前に登録した承認待ちの世代を取り消す (次の登録で置き換わった)。
    /// $1 tenant_id / $2 employee_id / $3 device_id (NULL = 端末が分からない) / $4 今作った世代 (取り消さない)。
    pub const REPLACE_PENDING_OF_DEVICE: &str = r#"UPDATE vein_record_generations
    SET status = 'revoked', revoked_at = NOW(), revoke_reason = 'replaced'
    WHERE tenant_id = $1 AND employee_id = $2 AND registered_device_id IS NOT DISTINCT FROM $3 AND status = 'pending' AND id <> $4"#;

    /// 新しい世代を足す (生きている乗務員だけ。番号はその人の今の最大の次)。
    /// $1 tenant_id / $2 employee_id / $3 record / $4 record_hash / $5 entry_count / $6 registered_device_id /
    /// $7 status (`pending` か `approved`) / $8 origin / $9 approval_kind (承認待ちなら NULL) → id, generation, content_version。
    pub const INSERT_GENERATION: &str = r#"INSERT INTO vein_record_generations
        (tenant_id, employee_id, generation, record, record_hash, entry_count, registered_device_id, status, origin,
         approval_kind, approved_at)
    SELECT e.tenant_id, e.id,
        COALESCE((SELECT MAX(g.generation) FROM vein_record_generations g
                   WHERE g.tenant_id = e.tenant_id AND g.employee_id = e.id), 0) + 1,
        $3, $4, $5, $6, $7, $8, $9, CASE WHEN $7 = 'approved' THEN NOW() END
    FROM employees e
    WHERE e.tenant_id = $1 AND e.id = $2 AND e.deleted_at IS NULL
    RETURNING id, generation, content_version"#;

    /// 世代の id で承認する (承認待ちか、取り消した世代の承認し直し。取り消しの跡は消す)。
    /// $1 tenant_id / $2 generation_id / $3 approval_kind / $4 approved_by_user_id / $5 approved_by_employee_id → employee_id。0 行 = 409。
    pub const APPROVE_GENERATION_BY_ID: &str = r#"UPDATE vein_record_generations
    SET status = 'approved', approval_kind = $3, approved_at = NOW(), approved_by_user_id = $4, approved_by_employee_id = $5,
        revoked_at = NULL, revoked_by_user_id = NULL, revoke_reason = NULL
    WHERE tenant_id = $1 AND id = $2 AND status IN ('pending', 'revoked')
    RETURNING employee_id"#;

    /// 人と版で承認する (古い画面の承認。承認待ちだけ)。$6 = 端末 (NULL なら端末は見ない)。
    /// $1 tenant_id / $2 employee_id / $3 approval_kind / $4 approved_by_user_id / $5 approved_by_employee_id / $6 content_version /
    /// $7 registered_device_id → employee_id。0 行 = 409。
    pub const APPROVE_GENERATION_BY_VERSION: &str = r#"UPDATE vein_record_generations
    SET status = 'approved', approval_kind = $3, approved_at = NOW(), approved_by_user_id = $4, approved_by_employee_id = $5
    WHERE tenant_id = $1 AND employee_id = $2 AND content_version = $6 AND status = 'pending'
        AND ($7::text IS NULL OR registered_device_id = $7)
    RETURNING employee_id"#;

    /// 承認者 $2 の検査。生きている社員が居なければ 0 行。居れば (`role` に manager か admin を含むか,
    /// 自分の記録 (世代) が承認済みか)。$1 tenant_id / $2 approver_employee_id → (BOOL, BOOL)。
    pub const APPROVER_CHECK: &str = r#"SELECT COALESCE(e.role && ARRAY['manager', 'admin']::TEXT[], FALSE),
        EXISTS (SELECT 1 FROM vein_record_generations g
            WHERE g.tenant_id = e.tenant_id AND g.employee_id = e.id AND g.status = 'approved')
    FROM employees e
    WHERE e.tenant_id = $1 AND e.id = $2 AND e.deleted_at IS NULL"#;

    /// 世代の取り消しの前の検査。$1 tenant_id / $2 generation_id → (status, ほかに承認済みの世代が在るか)。無ければ 0 行。
    pub const REVOKE_CHECK: &str = r#"SELECT g.status,
        EXISTS (SELECT 1 FROM vein_record_generations o
            WHERE o.tenant_id = g.tenant_id AND o.employee_id = g.employee_id AND o.status = 'approved' AND o.id <> g.id)
    FROM vein_record_generations g
    WHERE g.tenant_id = $1 AND g.id = $2"#;

    /// 世代を取り消す (承認待ちか承認済みのとき)。$1 tenant_id / $2 generation_id / $3 revoked_by_user_id / $4 reason
    /// (`manual` / `rollback`)。
    pub const REVOKE_GENERATION: &str = r#"UPDATE vein_record_generations
    SET status = 'revoked', revoked_at = NOW(), revoked_by_user_id = $3, revoke_reason = $4
    WHERE tenant_id = $1 AND id = $2 AND status IN ('pending', 'approved')"#;

    /// 承認待ちの世代の一覧 (削除済みの乗務員を除く、古い順)。記録の中身は返さない。
    /// $1 tenant_id → employee_id, name, content_version, registered_device_id, id, generation。
    pub const LIST_PENDING_GENERATIONS: &str = r#"SELECT g.employee_id, e.name, g.content_version, g.registered_device_id, g.id, g.generation
    FROM vein_record_generations g
    JOIN employees e ON e.id = g.employee_id AND e.tenant_id = g.tenant_id
    WHERE g.tenant_id = $1 AND e.deleted_at IS NULL AND g.status = 'pending'
    ORDER BY g.content_version, g.employee_id"#;

    /// 承認待ち ($2 = false) か承認済み ($2 = true) の一覧 (削除済みの乗務員を除く、古い順)。記録は返さない。
    /// chara の行 (`vein_templates`) と、module の世代 (承認済みは人ごとに配る世代 1 つ、承認待ちは世代ごと)。
    /// $1 tenant_id / $2 承認済みか → employee_id, updated_at (世代なら content_version), 印の removed_indexes, 印の時刻, 印の管理者。
    pub const LIST_BY_APPROVAL: &str = r#"SELECT v.employee_id, v.updated_at, NULL::INT[] AS removed, NULL::TIMESTAMPTZ AS trimmed_at, NULL::UUID AS trimmed_by
    FROM vein_templates v
    JOIN employees e ON e.id = v.employee_id AND e.tenant_id = v.tenant_id
    WHERE v.tenant_id = $1 AND e.deleted_at IS NULL AND (v.approved_at IS NOT NULL) = $2 AND v.template_format = 'chara'
    UNION ALL
    SELECT g.employee_id, g.content_version, t.removed_indexes, t.created_at, t.created_by_user_id
    FROM vein_record_generations g
    JOIN employees e ON e.id = g.employee_id AND e.tenant_id = g.tenant_id
    LEFT JOIN vein_generation_trims t ON t.tenant_id = g.tenant_id AND t.generation_id = g.id AND t.reverted_at IS NULL
    WHERE g.tenant_id = $1 AND e.deleted_at IS NULL
        AND ((NOT $2 AND g.status = 'pending')
          OR ($2 AND g.status = 'approved' AND g.generation = (
                SELECT MAX(a.generation) FROM vein_record_generations a
                WHERE a.tenant_id = g.tenant_id AND a.employee_id = g.employee_id AND a.status = 'approved')))
    ORDER BY 2, 1"#;

    /// module の登録の人数 (取り消しだけの人と削除済みの乗務員を除く) と、$2 employee_id がその中に既に居るか。
    /// $1 tenant_id / $2 employee_id → (COUNT, BOOL)。
    pub const REGISTRATION_COUNT_MODULE: &str = r#"SELECT COUNT(DISTINCT g.employee_id), COALESCE(BOOL_OR(g.employee_id = $2), FALSE)
    FROM vein_record_generations g
    JOIN employees e ON e.id = g.employee_id AND e.tenant_id = g.tenant_id
    WHERE g.tenant_id = $1 AND e.deleted_at IS NULL AND g.status <> 'revoked'"#;

    /// 乗務員の世代を消す (印・備考は外部キーの CASCADE で消える)。$1 tenant_id / $2 employee_id。
    pub const DELETE_GENERATIONS: &str =
        "DELETE FROM vein_record_generations WHERE tenant_id = $1 AND employee_id = $2";

    /// 世代が印を付けられるか (取り消しでない、生きている乗務員)。$1 tenant_id / $2 generation_id → employee_id。
    pub const TRIMMABLE_GENERATION: &str = r#"SELECT g.employee_id FROM vein_record_generations g
    JOIN employees e ON e.id = g.employee_id AND e.tenant_id = g.tenant_id
    WHERE g.tenant_id = $1 AND g.id = $2 AND e.deleted_at IS NULL AND g.status <> 'revoked'"#;

    /// 世代で効いている印を戻す。$1 tenant_id / $2 generation_id / $3 reverted_by_user_id。
    pub const REVERT_ACTIVE_GENERATION_TRIM: &str = r#"UPDATE vein_generation_trims
    SET reverted_at = NOW(), reverted_by_user_id = $3
    WHERE tenant_id = $1 AND generation_id = $2 AND reverted_at IS NULL"#;

    /// 印を付ける。$1 tenant_id / $2 generation_id / $3 employee_id / $4 removed_indexes / $5 trimmed_record / $6 trimmed_hash /
    /// $7 created_by_user_id → id, created_at。
    pub const INSERT_GENERATION_TRIM: &str = r#"INSERT INTO vein_generation_trims
        (tenant_id, generation_id, employee_id, removed_indexes, trimmed_record, trimmed_hash, created_by_user_id)
    VALUES ($1, $2, $3, $4, $5, $6, $7)
    RETURNING id, created_at"#;

    /// 印の id で戻す (効いているものだけ)。$1 tenant_id / $2 trim_id / $3 reverted_by_user_id → generation_id。
    pub const REVERT_GENERATION_TRIM: &str = r#"UPDATE vein_generation_trims
    SET reverted_at = NOW(), reverted_by_user_id = $3
    WHERE tenant_id = $1 AND id = $2 AND reverted_at IS NULL
    RETURNING generation_id"#;

    /// 印を付ける・戻すたびに、端末が書き直すよう世代の版を進める。$1 tenant_id / $2 generation_id。
    pub const BUMP_GENERATION_VERSION: &str = r#"UPDATE vein_record_generations SET content_version = NOW()
    WHERE tenant_id = $1 AND id = $2"#;

    /// 効いている印の一覧 (生きている乗務員の、取り消していない世代。新しい順。記録は返さない)。
    /// $1 tenant_id → id, employee_id, name, generation_id, generation, registered_device_id, removed_indexes, created_at, created_by_user_id。
    pub const LIST_GENERATION_TRIMS: &str = r#"SELECT t.id, t.employee_id, e.name, g.id, g.generation, g.registered_device_id,
        t.removed_indexes, t.created_at, t.created_by_user_id
    FROM vein_generation_trims t
    JOIN vein_record_generations g ON g.tenant_id = t.tenant_id AND g.id = t.generation_id
    JOIN employees e ON e.id = t.employee_id AND e.tenant_id = t.tenant_id
    WHERE t.tenant_id = $1 AND t.reverted_at IS NULL AND e.deleted_at IS NULL AND g.status <> 'revoked'
    ORDER BY t.created_at DESC, t.id"#;

    /// 備考を足す (生きている乗務員の世代だけ)。$1 tenant_id / $2 generation_id / $3 body / $4 tags / $5 author_user_id
    /// → id, created_at, employee_id, generation。
    pub const INSERT_GENERATION_NOTE: &str = r#"INSERT INTO vein_generation_notes
        (tenant_id, generation_id, employee_id, body, tags, author_user_id)
    SELECT g.tenant_id, g.id, g.employee_id, $3, $4, $5
    FROM vein_record_generations g
    JOIN employees e ON e.id = g.employee_id AND e.tenant_id = g.tenant_id
    WHERE g.tenant_id = $1 AND g.id = $2 AND e.deleted_at IS NULL
    RETURNING id, created_at, employee_id, (SELECT x.generation FROM vein_record_generations x WHERE x.tenant_id = $1 AND x.id = $2)"#;

    /// 世代の備考 (取り下げも。古い順)。$1 tenant_id / $2 generation_id
    /// → id, generation_id, employee_id, generation, body, tags, author_user_id, created_at, retracted_at, retracted_by_user_id。
    pub const LIST_GENERATION_NOTES: &str = r#"SELECT n.id, n.generation_id, n.employee_id, g.generation, n.body, n.tags, n.author_user_id,
        n.created_at, n.retracted_at, n.retracted_by_user_id
    FROM vein_generation_notes n
    JOIN vein_record_generations g ON g.tenant_id = n.tenant_id AND g.id = n.generation_id
    WHERE n.tenant_id = $1 AND n.generation_id = $2
    ORDER BY n.created_at, n.id"#;

    /// 備考の検索 (取り下げを除く。新しい順)。$2 = 本文の部分一致 (LIKE 用に `%` `_` `\` を逃がした語。NULL なら見ない) /
    /// $3 = タグ (NULL なら見ない) / $4 = 乗務員 (NULL なら見ない) / $5 = 件数。列は [`LIST_GENERATION_NOTES`] と同じ。
    pub const SEARCH_GENERATION_NOTES: &str = r#"SELECT n.id, n.generation_id, n.employee_id, g.generation, n.body, n.tags, n.author_user_id,
        n.created_at, n.retracted_at, n.retracted_by_user_id
    FROM vein_generation_notes n
    JOIN vein_record_generations g ON g.tenant_id = n.tenant_id AND g.id = n.generation_id
    JOIN employees e ON e.id = n.employee_id AND e.tenant_id = n.tenant_id
    WHERE n.tenant_id = $1 AND e.deleted_at IS NULL AND n.retracted_at IS NULL
        AND ($2::text IS NULL OR n.body ILIKE '%' || $2 || '%')
        AND ($3::text IS NULL OR $3 = ANY(n.tags))
        AND ($4::uuid IS NULL OR n.employee_id = $4)
    ORDER BY n.created_at DESC, n.id
    LIMIT $5"#;

    /// 備考を取り下げる (取り下げていないものだけ)。$1 tenant_id / $2 note_id / $3 retracted_by_user_id。
    pub const RETRACT_GENERATION_NOTE: &str = r#"UPDATE vein_generation_notes
    SET retracted_at = NOW(), retracted_by_user_id = $3
    WHERE tenant_id = $1 AND id = $2 AND retracted_at IS NULL"#;

    /// 乗務員 1 人の世代ごとの備考の件数 (取り下げを除く)。$1 tenant_id / $2 employee_id → generation_id, 件数。
    pub const GENERATION_NOTE_COUNTS: &str = r#"SELECT n.generation_id, COUNT(*)
    FROM vein_generation_notes n
    WHERE n.tenant_id = $1 AND n.employee_id = $2 AND n.retracted_at IS NULL
    GROUP BY n.generation_id"#;
}

/// wasm32 (Workers) でも `Send + Sync` を外さない: routes の axum handler と
/// `Router::with_state` が Send を要求するため。!Send を持つ実装は `SendWrapper` で包む。
#[async_trait::async_trait]
pub trait VeinTemplatesRepository: Send + Sync {
    /// 乗務員のテンプレートを `format` ([`FORMAT_CHARA`] か [`FORMAT_MODULE`]) で登録し直す (1 人 1 件)。
    /// `Ok(None)` = そのテナントに生きている乗務員が居ない (404 に写す)。
    async fn upsert(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        template: &str,
        format: &str,
        registered_device_id: Option<&str>,
    ) -> Result<Option<DateTime<Utc>>, DbError>;

    /// テナントの承認済みの `format` のテンプレート (削除済みの乗務員を除く)。並びは登録順。
    async fn list(&self, tenant_id: Uuid, format: &str) -> Result<Vec<VeinTemplateRow>, DbError>;

    /// 学習後のテンプレートを書き戻す。読んだときの `updated_at` のままのときだけ書き、
    /// 間に登録し直し・別の照合の書き戻しが入っていたら何もしない (`Ok(false)`)。
    async fn update_learned(
        &self,
        tenant_id: Uuid,
        id: Uuid,
        template: &str,
        read_updated_at: DateTime<Utc>,
    ) -> Result<bool, DbError>;

    /// 端末 `device_id` の記録の履歴に、`rows` (kind, 記録) を 1 行ずつ足す (1 transaction。生きている社員でなければ何も足さない)。
    async fn append_device_record_history(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        rows: Vec<(&'static str, String)>,
    ) -> Result<(), DbError>;

    /// 端末 `device_id` の記録の履歴のうち、種類 `kind` の記録を新しい順に最大 `limit` 行 (base64)。
    async fn list_device_record_history(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        kind: &'static str,
        limit: i64,
    ) -> Result<Vec<String>, DbError>;

    /// 認証ログの撮影と状態を足し、同じ transaction で最初の判定 (method ごとに 1 行) も足す。`Ok(false)` = 生きている乗務員が居ない
    /// (何も書かない。404 に写す)。
    async fn insert_auth_shot(
        &self,
        tenant_id: Uuid,
        shot: &NewAuthShot,
        judgments: &[Judgment],
    ) -> Result<bool, DbError>;

    /// 判定し直しの対象 (`since` 以降の保存時刻、古い順に `limit` 件まで)。
    async fn list_auth_shots(
        &self,
        tenant_id: Uuid,
        since: Option<DateTime<Utc>>,
        limit: i64,
    ) -> Result<Vec<StoredShot>, DbError>;

    /// 判定し直した結果 (撮影の id と判定) を 1 つの transaction で足す。
    async fn insert_judgments(
        &self,
        tenant_id: Uuid,
        judgments: &[(Uuid, Judgment)],
    ) -> Result<(), DbError>;

    /// 新しい順の撮影の状態と最新の判定 (`limit` 件まで。撮影そのものは含めない)。
    async fn list_auth_shot_status(
        &self,
        tenant_id: Uuid,
        limit: i64,
    ) -> Result<Vec<AuthShotStatus>, DbError>;

    /// `from` 以上 `to` 未満の照合の記録と登録の結果を古い順に `limit` 件まで (`device_id` が Some ならその端末だけ)。
    /// `device_name` は空で返す (口が端末名を引いて埋める)。
    async fn list_auth_log(
        &self,
        tenant_id: Uuid,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        device_id: Option<String>,
        limit: i64,
    ) -> Result<Vec<AuthLogEntry>, DbError>;

    /// 90 日より古い撮影を、テナントをまたいで消す (定時実行)。消した行数を返す。
    async fn purge_auth_shots(&self) -> Result<i64, DbError>;

    /// 端末が送った照合 1 回を 1 行足す。乗務員の存在は確かめない (外部キー無し)。
    async fn insert_match_event(
        &self,
        tenant_id: Uuid,
        event: &NewMatchEvent,
    ) -> Result<(), DbError>;

    /// 受けた不一致のあと、同じ端末の直近 10 分の不一致で知らせを送るか ([`crate::mismatch_alert`])。
    async fn mismatch_decision(
        &self,
        tenant_id: Uuid,
        source: crate::mismatch_alert::Source,
        device_id: &str,
        anchor: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<crate::mismatch_alert::Decision, DbError>;

    /// 撮影の印 bH / bL の入った記録を保存した後、すぐメールを送るか (宛先) ([`crate::capture_mark_alert`])。
    async fn capture_mark_decision(
        &self,
        tenant_id: Uuid,
    ) -> Result<crate::capture_mark_alert::Decision, DbError>;

    /// 登録の結果のメール ([`crate::enroll_report`]) の材料: `ids` のうち生きている社員の氏名と、日報と同じ宛先。
    async fn enroll_report_context(
        &self,
        tenant_id: Uuid,
        ids: &[Uuid],
    ) -> Result<crate::enroll_report::Context, DbError>;

    /// 登録の結果 (形の検査を通ったもの) を 1 行足す。`device_id` は登録済みの端末 (無ければ None)。
    async fn insert_enroll_report(
        &self,
        tenant_id: Uuid,
        device_id: Option<String>,
        report: &crate::enroll_report::Report,
    ) -> Result<(), DbError>;

    /// 覚えの確かめ 1 回を 1 行足す。
    async fn insert_study_check_event(
        &self,
        tenant_id: Uuid,
        event: &NewStudyCheckEvent,
    ) -> Result<(), DbError>;

    /// 90 日より古い照合・覚えの確かめ・登録の結果・顔認証の行を、テナントをまたいで消す (定時実行)。消した行数を返す。
    async fn purge_match_events(&self) -> Result<i64, DbError>;

    /// 顔認証 1 件を足し、行の id を返す。乗務員の存在は口が先に確かめる (外部キー無し)。
    async fn insert_face_event(
        &self,
        tenant_id: Uuid,
        event: &NewFaceEvent,
    ) -> Result<Uuid, DbError>;

    /// 日報の対象のテナントの一覧 (`tenants`。RLS が無い)。
    async fn report_tenants(&self) -> Result<Vec<Uuid>, DbError>;

    /// 日報の材料を 1 transaction で引く ([`Facts`])。`from` 以上 `to` 未満が前日。宛先が 0 なら記録は引かない。
    async fn report_facts(
        &self,
        tenant_id: Uuid,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Facts, DbError>;

    /// 重複の通知を送ってよいか (2 人が生きている社員か → 日報のグループの宛先 → 24 時間に 1 回の印) を 1 transaction で決める。
    /// 印を付けるのは `Send` を返すときだけ。`enrolling_capture` (A の 1 本入りの記録) があれば、通知の行がある
    /// (`Send` か `Throttled`) ときに最新に差し替える (宛先が無く行を作らないときは残さない)。
    async fn claim_collision_notice(
        &self,
        tenant_id: Uuid,
        enrolling_employee_id: Uuid,
        colliding_employee_id: Uuid,
        device_id: &str,
        enrolling_capture: Option<&str>,
    ) -> Result<CollisionNotice, DbError>;

    /// A (`enrolling_employee_id`) が B (`colliding_employee_id`) と重複したときに撮った 1 本入りの記録 (端末 `device_id` の分を先に)。無ければ `None`。
    async fn enrolling_capture(
        &self,
        tenant_id: Uuid,
        enrolling_employee_id: Uuid,
        colliding_employee_id: Uuid,
        device_id: &str,
    ) -> Result<Option<String>, DbError>;

    /// 端末が記録を書き直した報告を預かる ((テナント, 端末, 乗務員) ごとに最後の 1 行。上書き)。
    /// `Ok(false)` = 生きている社員が居ない (404 に写す)。
    async fn upsert_sync_report(
        &self,
        tenant_id: Uuid,
        report: &NewSyncReport,
    ) -> Result<bool, DbError>;

    /// 乗務員 `employee_id` の報告を端末ごとに (端末の昇順)。
    async fn sync_reports_of_employee(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Vec<SyncReportRow>, DbError>;

    /// 乗務員を端末で一時的に外す (既にあれば上書き)。`Ok(None)` = 生きている社員が居ない (404 に写す)。返すのは (id, excluded_at)
    async fn upsert_device_exclusion(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        excluded_by_user_id: Uuid,
        reason: Option<&str>,
    ) -> Result<Option<(Uuid, DateTime<Utc>)>, DbError>;

    /// テナントの一時的に外している印 (新しい順)。
    async fn list_device_exclusions(
        &self,
        tenant_id: Uuid,
    ) -> Result<Vec<DeviceExclusionItem>, DbError>;

    /// 印を 1 つ取り消す。`Ok(false)` = 無い。
    async fn delete_device_exclusion(&self, tenant_id: Uuid, id: Uuid) -> Result<bool, DbError>;

    /// 端末 `device_id` で外している乗務員 (生きている社員だけ。古い順)。
    async fn excluded_on_device(
        &self,
        tenant_id: Uuid,
        device_id: &str,
    ) -> Result<Vec<Uuid>, DbError>;

    /// 同意の記録を 1 行足す。`Ok(false)` = 生きている社員が居ない (404 に写す)。
    async fn insert_biometric_consent(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        consent_version: &str,
        device_id: Option<&str>,
    ) -> Result<bool, DbError>;

    /// 同意の記録の一覧 (新しい順に `limit` 件まで。`employee_id` があればその社員だけ)。
    async fn list_biometric_consents(
        &self,
        tenant_id: Uuid,
        employee_id: Option<Uuid>,
        limit: i64,
    ) -> Result<Vec<BiometricConsentItem>, DbError>;

    /// 社員を「同意がまだの人」から外す (既に外していれば何もしない)。`Ok(false)` = 生きている社員が居ない (404 に写す)。
    async fn insert_consent_exclusion(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        excluded_by: Uuid,
    ) -> Result<bool, DbError>;

    /// 「同意がまだの人」から外した社員 (新しい順)。
    async fn list_consent_exclusions(
        &self,
        tenant_id: Uuid,
    ) -> Result<Vec<ConsentExclusionItem>, DbError>;

    /// 外した社員を戻す。`Ok(false)` = 外していなかった。
    async fn delete_consent_exclusion(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<bool, DbError>;

    /// その端末で登録し直した乗務員の印を消す (無ければ何もしない)。
    async fn clear_device_exclusion(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
    ) -> Result<(), DbError>;

    /// 承認する (chara の行だけ。module の世代は [`Self::approve_generation`])。`updated_at` が一致し承認待ちのときだけ
    /// 承認して `Ok(true)`、そうでなければ `Ok(false)` (409 に写す)。
    async fn approve(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        approved_by: Uuid,
        updated_at: DateTime<Utc>,
    ) -> Result<bool, DbError>;

    /// 承認待ち (`approved` = false) か承認済み (true) の一覧 (古い順。chara の行と module の世代)。
    async fn list_by_approval(
        &self,
        tenant_id: Uuid,
        approved: bool,
    ) -> Result<Vec<ApprovalItem>, DbError>;

    /// chara の登録の人数 (承認待ちを含み、削除済みの乗務員を除く) と、`employee_id` がその中に既に居るか
    /// (居れば PUT は上書きで人数が増えない)。module は [`Self::module_registration_count`]。
    async fn registration_count(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<(i64, bool), DbError>;

    /// module の登録の人数 (世代を持つ乗務員の数。取り消しだけの人と削除済みの乗務員を除く) と、`employee_id` がその中に既に居るか。
    async fn module_registration_count(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<(i64, bool), DbError>;

    /// 乗務員のテンプレート (と旧い端末ごとの記録・世代) を消す。`Ok(false)` = 登録が無い。
    async fn delete(&self, tenant_id: Uuid, employee_id: Uuid) -> Result<bool, DbError>;

    /// 配る世代の材料 ([`sql::SERVABLE_GENERATIONS`]): 承認済みの最新・端末ごとの承認済みの最新・それより新しい承認待ち。
    /// `employee_id` があればその 1 人だけ。`device_id` があればその端末の分だけ (無ければ全部の端末の分)。乗務員・番号の順。
    async fn servable_generations(
        &self,
        tenant_id: Uuid,
        employee_id: Option<Uuid>,
        device_id: Option<&str>,
    ) -> Result<Vec<GenerationRow>, DbError>;

    /// 承認済みの世代の全部 (見比べる相手。乗務員・番号の順)。
    async fn approved_generations(&self, tenant_id: Uuid) -> Result<Vec<GenerationRow>, DbError>;

    /// 乗務員 1 人の世代の全部 (取り消しも。新しい順)。
    async fn generations_of_employee(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Vec<GenerationRow>, DbError>;

    /// 世代 1 つ (取り消しも)。生きている乗務員の分だけ。
    async fn generation_by_id(
        &self,
        tenant_id: Uuid,
        generation_id: Uuid,
    ) -> Result<Option<GenerationRow>, DbError>;

    /// `since` 以降に作った世代 (どの状態も。作った時刻の古い順に最大 `limit` 件)。
    async fn generations_since(
        &self,
        tenant_id: Uuid,
        since: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<GenerationRow>, DbError>;

    /// 新しい世代を作る (1 transaction)。`origin` が登録で端末があれば、同じ端末の承認待ちの世代は取り消し (置き換わった)、
    /// 登録の履歴 (`vein_enroll_events`) に 1 行足す。`Ok(None)` = そのテナントに生きている乗務員が居ない (404 に写す)。
    async fn create_generation(
        &self,
        tenant_id: Uuid,
        new: &NewGeneration,
    ) -> Result<Option<CreatedGeneration>, DbError>;

    /// 世代を承認する。`approver` が運行管理者なら、承認者の検査 (生きている社員・manager か admin・自分の記録が承認済み) も
    /// 同じ transaction で行う。`Approved` 以外は書き込んでいない。
    async fn approve_generation(
        &self,
        tenant_id: Uuid,
        selector: &GenSelector,
        approver: Approver,
    ) -> Result<ApproveByEmployee, DbError>;

    /// 世代を取り消す。`reason` は `manual` か `rollback`。承認済みの最後の 1 つは `allow_empty` でなければ取り消さない。
    async fn revoke_generation(
        &self,
        tenant_id: Uuid,
        generation_id: Uuid,
        revoked_by: Uuid,
        reason: &'static str,
        allow_empty: bool,
    ) -> Result<RevokeOutcome, DbError>;

    /// 承認待ちの世代の一覧 (古い順。記録の中身は含めない)。
    async fn list_pending_modules(
        &self,
        tenant_id: Uuid,
    ) -> Result<Vec<PendingModuleItem>, DbError>;

    /// 世代に印を付ける (効いている印があれば戻してから、世代の版を進める。1 transaction)。
    /// `Ok(None)` = 世代が無い・取り消してある・乗務員が居ない。
    async fn set_generation_trim(
        &self,
        tenant_id: Uuid,
        generation_id: Uuid,
        removed_indexes: &[i32],
        trimmed_record: &str,
        created_by: Uuid,
    ) -> Result<Option<GenerationTrim>, DbError>;

    /// 印を 1 つ戻す (世代の版を進める)。`Ok(false)` = 無いか、もう戻した。
    async fn revert_generation_trim(
        &self,
        tenant_id: Uuid,
        trim_id: Uuid,
        reverted_by: Uuid,
    ) -> Result<bool, DbError>;

    /// 効いている印の一覧 (新しい順。記録は返さない)。
    async fn list_generation_trims(&self, tenant_id: Uuid) -> Result<Vec<RecordTrimItem>, DbError>;

    /// 備考を足す。`Ok(None)` = 世代が無い・乗務員が居ない。
    async fn add_generation_note(
        &self,
        tenant_id: Uuid,
        generation_id: Uuid,
        body: &str,
        tags: &[String],
        author_user_id: Uuid,
    ) -> Result<Option<GenerationNote>, DbError>;

    /// 世代の備考 (取り下げも。古い順)。
    async fn generation_notes(
        &self,
        tenant_id: Uuid,
        generation_id: Uuid,
    ) -> Result<Vec<GenerationNote>, DbError>;

    /// 備考の検索 (取り下げを除く。新しい順)。
    async fn search_generation_notes(
        &self,
        tenant_id: Uuid,
        search: &NoteSearch,
    ) -> Result<Vec<GenerationNote>, DbError>;

    /// 備考を取り下げる。`Ok(false)` = 無いか、もう取り下げた。
    async fn retract_generation_note(
        &self,
        tenant_id: Uuid,
        note_id: Uuid,
        retracted_by: Uuid,
    ) -> Result<bool, DbError>;

    /// 乗務員 1 人の世代ごとの備考の件数 (取り下げを除く)。
    async fn generation_note_counts(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Vec<NoteCount>, DbError>;
}
