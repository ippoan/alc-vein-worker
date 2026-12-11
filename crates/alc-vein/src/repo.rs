//! `vein_templates` (乗務員 1 人 1 件の指静脈テンプレート、migrations/151) の読み書き。
//!
//! ここに在るのは trait・型・SQL の定数だけで、DB 実装は [`crate::pg`] が持つ (handler のテストが
//! mock に差し替えられるよう `VeinState` は trait object で持つ)。RLS に加えて
//! `WHERE tenant_id` を明示する (staging は superuser 接続で RLS が効かないため)。

use chrono::{DateTime, Utc};
use serde::Serialize;
use uuid::Uuid;

use alc_core_wasm::DbError;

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

/// 承認済みの module の基の記録 1 行と、本を抜いた跡 ([`sql::BASE_RECORD`])。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BaseRecord {
    /// 今の基の記録 (本を抜いていれば、抜いた後の記録)
    pub template: String,
    /// 版 (本を抜くときの競合の検出に使う)
    pub updated_at: DateTime<Utc>,
    /// 本を抜く前の記録 (抜いていなければ `None`)
    pub original_record: Option<String>,
    pub trim: Option<BaseTrimInfo>,
}

/// `GET /vein/module-templates/pending` の 1 件 (記録の中身は返さない)。`updated_at` は承認の版
/// (`POST .../approve-by-employee` の body に同じ値を返す)。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PendingModuleItem {
    pub employee_id: Uuid,
    pub name: String,
    pub updated_at: DateTime<Utc>,
    pub registered_device_id: Option<String>,
    /// 端末ごとの記録の承認待ち (承認済みの記録が在る乗務員が別の端末で登録し、自動承認に届かなかった) なら、その端末。
    /// 乗務員の記録 (vein_templates) の承認待ちなら `None` (応答に出さない)。承認の body に同じ値を返す
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_id: Option<String>,
}

/// 端末ごとの記録を預かるときの承認 (migration 210)。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeviceApproval {
    /// 承認済み (「この端末の指を足す」は承認済みの記録を持つ本人の追加なので、今までどおりすぐ使う)
    Approved,
    /// 承認済みの記録との照合で自動で承認した (登録)
    AutoApproved,
    /// その端末の行だけ承認待ち (登録が承認済みの記録と合わなかった)
    Pending,
}

impl DeviceApproval {
    /// (承認済みか, 自動承認か)
    pub fn flags(self) -> (bool, bool) {
        match self {
            Self::Approved => (true, false),
            Self::AutoApproved => (true, true),
            Self::Pending => (false, false),
        }
    }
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

/// 端末ごとに預かった module の記録 1 行 (`vein_device_records`、alc-migrations 196。Refs ippoan/alc-app#558)。
/// `device_id` はその記録を撮った端末 (`vein_templates.registered_device_id` と同じ id)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceRecordRow {
    pub employee_id: Uuid,
    pub device_id: String,
    pub record: String,
    pub updated_at: DateTime<Utc>,
}

/// 端末ごとの記録 1 行と、その承認の状態 (`GET /vein/devices/approval-check` の点検の相手。Refs ippoan/alc-app-s3#352)。
/// 承認待ちの行も含む (`approved_at` が `None`)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceRecordStateRow {
    pub employee_id: Uuid,
    pub device_id: String,
    pub record: String,
    /// 預かった (登録・登録し直しの) 時刻。承認では変わらない。
    pub updated_at: DateTime<Utc>,
    pub approved_at: Option<DateTime<Utc>>,
    pub auto_approved: bool,
}

impl DeviceRecordStateRow {
    /// 点検の口が返す状態: `pending` (承認待ち) / `auto_approved` (自動承認) / `manual` (それ以外の承認済み =
    /// 運行管理者の承認と、承認済みの本人が足した「この端末の指」)。
    pub fn status(&self) -> &'static str {
        match (self.approved_at, self.auto_approved) {
            (None, _) => "pending",
            (Some(_), true) => "auto_approved",
            (Some(_), false) => "manual",
        }
    }
}

/// `GET /vein/module-templates` の 1 件。`record` は端末のモジュールの記録を base64 のまま (中身は解釈しない)。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ModuleRecordItem {
    pub employee_id: Uuid,
    pub record: String,
    pub updated_at: DateTime<Utc>,
    /// 登録した端末の id (JSON では null か文字列)。常に元の行 (vein_templates) のもの。
    pub registered_device_id: Option<String>,
    /// 常に false (混ぜることは無くなった。古いアプリの型が持っているので残す)。
    pub composed: bool,
    /// 配った出どころ (`own` = 要求した端末で撮った記録 / `other` = 他の端末の記録を引き継いだ)。
    /// 元の行のままのときは JSON に出さない。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<&'static str>,
    /// `source` が `other` のとき、その記録を撮った端末 (引き継ぎ元)。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_device_id: Option<String>,
    /// 記録の種類。`trimmed` = 管理者が本を抜いた記録 ([`RecordTrimRow`]) をそのまま返した (混ぜ直していない)。
    /// それ以外は JSON に出さない (Refs ippoan/alc-app#745)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub record_kind: Option<&'static str>,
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

/// 乗務員 (B) の記録から、端末ごとに本を抜いて組み直した記録 1 行 (`vein_record_trims`、alc-migrations 224。
/// Refs ippoan/alc-app#745)。効いている (`reverted_at` が NULL の) 行だけを読む。その端末へは `trimmed_record` を
/// 混ぜ直さずに配る。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordTrimRow {
    pub id: Uuid,
    pub employee_id: Uuid,
    pub device_id: String,
    /// 抜いた本の位置 (0 始まり。元の記録 = 抜く前にその端末へ配っていた記録の中での順。昇順)
    pub removed_indexes: Vec<i32>,
    /// 残りの本で組み直した記録 (base64)。生体データなので一覧の応答には出さない
    pub trimmed_record: String,
    pub created_at: DateTime<Utc>,
    /// 抜いた管理者のログインの user_id (社員 ID ではない)
    pub created_by_user_id: Option<Uuid>,
}

/// `GET /vein/record-trims` の 1 件 (効いている行。乗務員の氏名つき。記録は返さない)。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RecordTrimItem {
    pub id: Uuid,
    pub employee_id: Uuid,
    pub name: String,
    pub device_id: String,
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

impl From<VeinTemplateRow> for ModuleRecordItem {
    fn from(r: VeinTemplateRow) -> Self {
        Self {
            employee_id: r.employee_id,
            record: r.template,
            updated_at: r.updated_at,
            registered_device_id: r.registered_device_id,
            composed: false,
            source: None,
            source_device_id: None,
            record_kind: None,
        }
    }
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

    /// 承認待ち ($2 = false) か承認済み ($2 = true) の一覧 (削除済みの乗務員を除く、古い順)。テンプレートは返さない。
    /// $1 tenant_id / $2 承認済みか → employee_id, updated_at, base_trimmed_indexes, base_trimmed_at, base_trimmed_by_user_id。
    pub const LIST_BY_APPROVAL: &str = r#"SELECT v.employee_id, v.updated_at,
        v.base_trimmed_indexes, v.base_trimmed_at, v.base_trimmed_by_user_id
    FROM vein_templates v
    JOIN employees e ON e.id = v.employee_id AND e.tenant_id = v.tenant_id
    WHERE v.tenant_id = $1 AND e.deleted_at IS NULL AND (v.approved_at IS NOT NULL) = $2
    ORDER BY v.updated_at, v.id"#;

    /// 承認済みの module の基の記録 1 行 (生きている乗務員。本を抜いていれば、抜いた後の記録と退避した元の記録も)。
    /// $1 tenant_id / $2 employee_id
    /// → template, updated_at, original_record, base_trimmed_indexes, base_trimmed_at, base_trimmed_by_user_id。
    pub const BASE_RECORD: &str = r#"SELECT v.template, v.updated_at, v.original_record,
        v.base_trimmed_indexes, v.base_trimmed_at, v.base_trimmed_by_user_id
    FROM vein_templates v
    JOIN employees e ON e.id = v.employee_id AND e.tenant_id = v.tenant_id
    WHERE v.tenant_id = $1 AND v.employee_id = $2 AND e.deleted_at IS NULL
        AND v.approved_at IS NOT NULL AND v.template_format = 'module'"#;

    /// 基の記録を、本を抜いた後の記録に書き換える (alc-migrations 240)。元の記録は `original_record` へ退避する
    /// (既に抜いていれば最初の元のまま = 二重に抜かない)。`updated_at` を進めるので、端末の同期が書き直す。
    /// $3 = 読んだときの updated_at のままのときだけ (版の固定。他で登録し直された・抜かれたなら 0 行)。承認は変えない。
    /// $1 tenant_id / $2 employee_id / $3 updated_at / $4 抜いた後の記録 / $5 抜いた本の位置 (INT[]) /
    /// $6 抜いた管理者の user_id → updated_at, base_trimmed_at。
    pub const BASE_TRIM: &str = r#"UPDATE vein_templates
    SET original_record = COALESCE(original_record, template), template = $4,
        base_trimmed_indexes = $5, base_trimmed_at = NOW(), base_trimmed_by_user_id = $6, updated_at = NOW()
    WHERE tenant_id = $1 AND employee_id = $2 AND updated_at = $3
        AND approved_at IS NOT NULL AND template_format = 'module'
    RETURNING updated_at, base_trimmed_at"#;

    /// 基の記録を、退避した元の記録に戻す (抜いた跡も消す)。`updated_at` を進める。抜いていなければ 0 行。
    /// $1 tenant_id / $2 employee_id → updated_at。
    pub const BASE_TRIM_REVERT: &str = r#"UPDATE vein_templates
    SET template = original_record, original_record = NULL, base_trimmed_indexes = NULL,
        base_trimmed_at = NULL, base_trimmed_by_user_id = NULL, updated_at = NOW()
    WHERE tenant_id = $1 AND employee_id = $2 AND original_record IS NOT NULL
    RETURNING updated_at"#;

    /// 承認する。$4 = 一覧で見た updated_at のままで、承認待ちのときだけ (版の固定)。
    /// $1 tenant_id / $2 employee_id / $3 approved_by (承認した管理者の user_id) / $4 updated_at。0 行 = 409。
    pub const APPROVE: &str = r#"UPDATE vein_templates SET approved_at = NOW(), approved_by = $3
    WHERE tenant_id = $1 AND employee_id = $2 AND updated_at = $4 AND approved_at IS NULL"#;

    /// 管理者のログインで端末ごとの記録を承認する (migration 210 の行)。`vein_device_records` には利用者の承認者の列が無いので
    /// 承認者は残さない (`approved_by_employee_id` は NULL、`auto_approved` = FALSE → 一覧では `manual`)。
    /// 版の固定は [`APPROVE`] と同じ。$1 tenant_id / $2 employee_id / $3 updated_at / $4 device_id。0 行 = 409。
    pub const APPROVE_DEVICE: &str = r#"UPDATE vein_device_records
    SET approved_at = NOW(), approved_by_employee_id = NULL, auto_approved = FALSE
    WHERE tenant_id = $1 AND employee_id = $2 AND updated_at = $3 AND device_id = $4 AND approved_at IS NULL"#;

    /// テナントの承認待ちの module の記録の一覧 (削除済みの乗務員を除く、古い順)。記録の中身は返さない。
    /// $1 tenant_id → employee_id, name, updated_at, registered_device_id。
    /// 端末ごとの記録の承認待ち (migration 210) も同じ一覧に並べる (5 列目 = その端末。乗務員の記録は NULL)。
    /// $1 tenant_id → employee_id, name, updated_at, registered_device_id, device_id。
    pub const LIST_PENDING_MODULE: &str = r#"SELECT v.employee_id, e.name, v.updated_at, v.registered_device_id, NULL::TEXT
    FROM vein_templates v
    JOIN employees e ON e.id = v.employee_id AND e.tenant_id = v.tenant_id
    WHERE v.tenant_id = $1 AND e.deleted_at IS NULL AND v.approved_at IS NULL AND v.template_format = 'module'
    UNION ALL
    SELECT d.employee_id, e.name, d.updated_at, d.device_id, d.device_id
    FROM vein_device_records d
    JOIN employees e ON e.id = d.employee_id AND e.tenant_id = d.tenant_id
    WHERE d.tenant_id = $1 AND e.deleted_at IS NULL AND d.approved_at IS NULL
    ORDER BY 3, 1"#;

    /// 承認者 $2 の検査。生きている社員が居なければ 0 行。居れば (`role` に manager か admin を含むか,
    /// 自分の module の記録が承認済みか)。$1 tenant_id / $2 approver_employee_id → (BOOL, BOOL)。
    pub const APPROVER_CHECK: &str = r#"SELECT COALESCE(e.role && ARRAY['manager', 'admin']::TEXT[], FALSE),
        EXISTS (SELECT 1 FROM vein_templates v
            WHERE v.tenant_id = e.tenant_id AND v.employee_id = e.id
            AND v.template_format = 'module' AND v.approved_at IS NOT NULL)
    FROM employees e
    WHERE e.tenant_id = $1 AND e.id = $2 AND e.deleted_at IS NULL"#;

    /// 運行管理者 (社員) として承認する。`approved_by` (利用者) は NULL のまま、`approved_by_employee_id` に承認者を書く。
    /// $4 = 一覧で見た updated_at のままで、承認待ちの module の記録のときだけ (版の固定)。
    /// $1 tenant_id / $2 employee_id / $3 approver_employee_id / $4 updated_at。0 行 = 409。
    pub const APPROVE_BY_EMPLOYEE: &str = r#"UPDATE vein_templates
    SET approved_at = NOW(), approved_by = NULL, approved_by_employee_id = $3
    WHERE tenant_id = $1 AND employee_id = $2 AND updated_at = $4 AND approved_at IS NULL AND template_format = 'module'"#;

    /// 運行管理者 (社員) として端末ごとの記録を承認する (migration 210)。$5 = その端末。版の固定は [`APPROVE_BY_EMPLOYEE`] と同じ。
    /// $1 tenant_id / $2 employee_id / $3 approver_employee_id / $4 updated_at / $5 device_id。0 行 = 409。
    pub const APPROVE_DEVICE_BY_EMPLOYEE: &str = r#"UPDATE vein_device_records
    SET approved_at = NOW(), approved_by_employee_id = $3, auto_approved = FALSE
    WHERE tenant_id = $1 AND employee_id = $2 AND updated_at = $4 AND device_id = $5 AND approved_at IS NULL"#;

    /// $3 の形式の登録の人数 (承認待ちを含む、削除済みの乗務員を除く) と、$2 employee_id がその中に既に居るか。
    /// $1 tenant_id / $2 employee_id / $3 template_format → (COUNT, BOOL)。
    pub const REGISTRATION_COUNT: &str = r#"SELECT COUNT(*), COALESCE(BOOL_OR(v.employee_id = $2), FALSE)
    FROM vein_templates v
    JOIN employees e ON e.id = v.employee_id AND e.tenant_id = v.tenant_id
    WHERE v.tenant_id = $1 AND e.deleted_at IS NULL AND v.template_format = $3"#;

    /// 学習後のテンプレートの書き戻し ($4 = 読んだときの updated_at のままのときだけ)。$1 tenant_id / $2 id / $3 template。
    pub const UPDATE_LEARNED: &str = r#"UPDATE vein_templates SET template = $3, updated_at = NOW()
    WHERE tenant_id = $1 AND id = $2 AND updated_at = $4"#;

    /// 端末ごとの記録を預かる (同じ端末なら差し替え)。承認済みの module の行が在る生きている乗務員にだけ足せる
    /// (無ければ 0 行)。vein_templates の承認には触らない。
    /// $1 tenant_id / $2 employee_id / $3 device_id / $4 record (base64) → updated_at。
    pub const UPSERT_DEVICE_RECORD: &str = r#"INSERT INTO vein_device_records
        (tenant_id, employee_id, device_id, record, approved_at, auto_approved, approved_by_employee_id)
    SELECT v.tenant_id, v.employee_id, $3, $4, CASE WHEN $5 THEN NOW() END, $6, NULL::UUID FROM vein_templates v
    JOIN employees e ON e.id = v.employee_id AND e.tenant_id = v.tenant_id
    WHERE v.tenant_id = $1 AND v.employee_id = $2 AND e.deleted_at IS NULL
        AND v.approved_at IS NOT NULL AND v.template_format = 'module'
    ON CONFLICT (tenant_id, employee_id, device_id)
    DO UPDATE SET record = EXCLUDED.record, updated_at = NOW(), approved_at = EXCLUDED.approved_at,
        auto_approved = EXCLUDED.auto_approved, approved_by_employee_id = NULL
    RETURNING updated_at"#;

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

    /// テナントの、承認済みの module の行が在る生きている乗務員の端末ごとの記録 (1 回で全員分)。
    /// $1 tenant_id → employee_id, device_id, record, updated_at。
    pub const LIST_DEVICE_RECORDS: &str = r#"SELECT d.employee_id, d.device_id, d.record, d.updated_at
    FROM vein_device_records d
    JOIN vein_templates v ON v.tenant_id = d.tenant_id AND v.employee_id = d.employee_id
    JOIN employees e ON e.id = d.employee_id AND e.tenant_id = d.tenant_id
    WHERE d.tenant_id = $1 AND e.deleted_at IS NULL AND v.approved_at IS NOT NULL AND v.template_format = 'module'
        AND d.approved_at IS NOT NULL
    ORDER BY d.updated_at, d.id"#;

    /// テナントの、`since` 以降に預かった端末ごとの記録 (生きている乗務員の分。承認待ち・自動承認・それ以外の承認済みの
    /// どれも。預かった時刻の古い順)。承認待ちは `approved_at` が無いので、絞るのも並べるのも `updated_at`。
    /// $1 tenant_id / $2 since (預かったのがこの時刻以降) / $3 件数の上限
    /// → employee_id, device_id, record, updated_at, approved_at, auto_approved。
    pub const LIST_DEVICE_RECORDS_SINCE: &str = r#"SELECT d.employee_id, d.device_id, d.record, d.updated_at, d.approved_at, d.auto_approved
    FROM vein_device_records d
    JOIN employees e ON e.id = d.employee_id AND e.tenant_id = d.tenant_id
    WHERE d.tenant_id = $1 AND e.deleted_at IS NULL AND d.updated_at >= $2
    ORDER BY d.updated_at, d.id
    LIMIT $3"#;

    /// 乗務員の端末ごとの記録を消す ([`DELETE`] と同じ transaction で)。$1 tenant_id / $2 employee_id。
    pub const DELETE_DEVICE_RECORDS: &str =
        "DELETE FROM vein_device_records WHERE tenant_id = $1 AND employee_id = $2";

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
    pub const LIST_AUTH_SHOT_STATUS: &str = r#"SELECT s.id, s.employee_id, s.device_id, s.firmware, s.module_result, s.module_slot,
        s.module_hit, s.module_score, s.module_thresholds, s.pick, s.shot_kind, s.captured_at, s.created_at, s.enroll_encrypted IS NOT NULL,
        j.logic_version, j.method, j.result, j.matched_employee_id, j.candidates::text, j.error, j.elapsed_us, j.created_at,
        t.logic_version, t.method, t.result, t.matched_employee_id, t.candidates::text, t.error, t.elapsed_us, t.created_at,
        s.module_via, s.module_rule, s.module_fv_slot, s.module_fp_slot, s.module_fv_score
    FROM vein_auth_shots s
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

    /// 90 日より古い撮影を消す (テナントをまたぐ。SECURITY DEFINER の関数。判定は CASCADE で消える)。消した行数を返す。
    pub const PURGE_AUTH_SHOTS: &str = "SELECT alc_api.vein_auth_shots_purge()";

    /// 照合 1 回を 1 行足す (端末の `POST /vein/match-events`。乗務員は確かめない。表は alc-migrations 239)。
    /// $1 tenant_id / $2 device_id / $3 firmware / $4 mode / $5 expected_employee_id / $6 result / $7 slot /
    /// $8 slot_employee_id / $9 via / $10 rule / $11 score / $12 threshold / $13 thresholds / $14 fv_slot /
    /// $15 fp_slot / $16 fv_score / $17 learned_slot / $18 gray / $19 ir / $20 frames / $21 xg / $22 ident_ms /
    /// $23 error / $24 captured_at。
    pub const INSERT_MATCH_EVENT: &str = r#"INSERT INTO alc_api.vein_match_events
        (tenant_id, device_id, firmware, mode, expected_employee_id, result, slot, slot_employee_id, via, rule,
         score, threshold, thresholds, fv_slot, fp_slot, fv_score, learned_slot, gray, ir, frames, xg, ident_ms,
         error, captured_at)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22,
            $23, $24)"#;

    /// 覚えの確かめ 1 回を 1 行足す (study-check が判定したたびに)。
    /// $1 tenant_id / $2 device_id / $3 slot / $4 employee_id / $5 keep / $6 learned / $7 passed / $8 owner_failed /
    /// $9 others_matched / $10 kept。
    pub const INSERT_STUDY_CHECK_EVENT: &str = r#"INSERT INTO alc_api.vein_study_check_events
        (tenant_id, device_id, slot, employee_id, keep, learned, passed, owner_failed, others_matched, kept)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)"#;

    /// 90 日より古い照合・覚えの確かめの行を消す (テナントをまたぐ。SECURITY DEFINER の関数)。消した行数 (2 表の合計) を返す。
    pub const PURGE_MATCH_EVENTS: &str = "SELECT alc_api.vein_match_events_purge()";

    /// 乗務員のテンプレートを消す。$1 tenant_id / $2 employee_id。
    pub const DELETE: &str = "DELETE FROM vein_templates WHERE tenant_id = $1 AND employee_id = $2";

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

    /// (乗務員, 端末) の効いている「本を抜いた記録」を元に戻す (`reverted_at` を入れる。無ければ 0 行)。
    /// 新しい行を入れる前 ([`INSERT_RECORD_TRIM`]) と、その端末で登録し直したときに流す。
    /// $1 tenant_id / $2 employee_id / $3 device_id。表は alc-migrations 224
    pub const REVERT_ACTIVE_RECORD_TRIM: &str = r#"UPDATE vein_record_trims SET reverted_at = NOW()
    WHERE tenant_id = $1 AND employee_id = $2 AND device_id = $3 AND reverted_at IS NULL"#;

    /// 本を抜いた記録を入れる (生きている社員だけ。居なければ 0 行)。先に [`REVERT_ACTIVE_RECORD_TRIM`] を流す
    /// (効いている行は組ごとに 1 つ)。$1 tenant_id / $2 employee_id / $3 device_id / $4 removed_indexes (INT[]) /
    /// $5 trimmed_record / $6 created_by_user_id
    /// → id, employee_id, device_id, removed_indexes, trimmed_record, created_at, created_by_user_id。
    pub const INSERT_RECORD_TRIM: &str = r#"INSERT INTO vein_record_trims
        (tenant_id, employee_id, device_id, removed_indexes, trimmed_record, created_by_user_id)
    SELECT e.tenant_id, e.id, $3, $4, $5, $6 FROM employees e
    WHERE e.tenant_id = $1 AND e.id = $2 AND e.deleted_at IS NULL
    RETURNING id, employee_id, device_id, removed_indexes, trimmed_record, created_at, created_by_user_id"#;

    /// 本を抜いた記録を 1 つ元に戻す (効いているときだけ)。$1 tenant_id / $2 id。0 行 = 無いか、もう戻した。
    pub const REVERT_RECORD_TRIM: &str = r#"UPDATE vein_record_trims SET reverted_at = NOW()
    WHERE tenant_id = $1 AND id = $2 AND reverted_at IS NULL"#;

    /// 端末 $2 で効いている「本を抜いた記録」(生きている社員の分。古い順)。
    /// $1 tenant_id / $2 device_id
    /// → id, employee_id, device_id, removed_indexes, trimmed_record, created_at, created_by_user_id。
    pub const RECORD_TRIMS_ON_DEVICE: &str = r#"SELECT t.id, t.employee_id, t.device_id, t.removed_indexes, t.trimmed_record, t.created_at, t.created_by_user_id
    FROM vein_record_trims t
    JOIN employees e ON e.id = t.employee_id AND e.tenant_id = t.tenant_id
    WHERE t.tenant_id = $1 AND t.device_id = $2 AND t.reverted_at IS NULL AND e.deleted_at IS NULL
    ORDER BY t.created_at, t.id"#;

    /// テナント全体の、効いている「本を抜いた記録」(生きている社員の分。古い順)。
    /// $1 tenant_id → [`RECORD_TRIMS_ON_DEVICE`] と同じ列。
    pub const RECORD_TRIMS_OF_TENANT: &str = r#"SELECT t.id, t.employee_id, t.device_id, t.removed_indexes, t.trimmed_record, t.created_at, t.created_by_user_id
    FROM vein_record_trims t
    JOIN employees e ON e.id = t.employee_id AND e.tenant_id = t.tenant_id
    WHERE t.tenant_id = $1 AND t.reverted_at IS NULL AND e.deleted_at IS NULL
    ORDER BY t.created_at, t.id"#;

    /// 乗務員 $2 について、効いている「本を抜いた記録」を端末ごとに (生きている社員の分。古い順)。
    /// $1 tenant_id / $2 employee_id → [`RECORD_TRIMS_ON_DEVICE`] と同じ列。
    pub const RECORD_TRIMS_OF_EMPLOYEE: &str = r#"SELECT t.id, t.employee_id, t.device_id, t.removed_indexes, t.trimmed_record, t.created_at, t.created_by_user_id
    FROM vein_record_trims t
    JOIN employees e ON e.id = t.employee_id AND e.tenant_id = t.tenant_id
    WHERE t.tenant_id = $1 AND t.employee_id = $2 AND t.reverted_at IS NULL AND e.deleted_at IS NULL
    ORDER BY t.created_at, t.id"#;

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

    /// テナントの効いている「本を抜いた記録」の一覧 (生きている社員の分。新しい順。記録は返さない)。
    /// $1 tenant_id → id, employee_id, name, device_id, removed_indexes, created_at, created_by_user_id。
    pub const LIST_RECORD_TRIMS: &str = r#"SELECT t.id, t.employee_id, e.name, t.device_id, t.removed_indexes, t.created_at, t.created_by_user_id
    FROM vein_record_trims t
    JOIN employees e ON e.id = t.employee_id AND e.tenant_id = t.tenant_id
    WHERE t.tenant_id = $1 AND t.reverted_at IS NULL AND e.deleted_at IS NULL
    ORDER BY t.created_at DESC, t.id"#;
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

    /// `approved` = false なら承認待ち、true なら承認済みの一覧 (古い順)。
    async fn list_by_approval(
        &self,
        tenant_id: Uuid,
        approved: bool,
    ) -> Result<Vec<ApprovalItem>, DbError>;

    /// 承認する。`updated_at` が一致し承認待ちのときだけ承認して `Ok(true)`、そうでなければ `Ok(false)` (409 に写す)。
    /// `device_id` があればその端末の記録 (`vein_device_records`) を承認する (`approved_by` は残らない)。
    async fn approve(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        approved_by: Uuid,
        updated_at: DateTime<Utc>,
        device_id: Option<&str>,
    ) -> Result<bool, DbError>;

    /// テナントの承認待ちの module の記録の一覧 (古い順。記録の中身は含めない)。
    async fn list_pending_modules(
        &self,
        tenant_id: Uuid,
    ) -> Result<Vec<PendingModuleItem>, DbError>;

    /// 運行管理者 (社員) として承認する。承認者の検査 (生きている社員・manager か admin・自分の module の記録が承認済み)
    /// と書き込みを 1 つの transaction で行う。`employee_id == approver_employee_id` の拒否は呼び手の仕事。
    async fn approve_by_employee(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        approver_employee_id: Uuid,
        updated_at: DateTime<Utc>,
        device_id: Option<&str>,
    ) -> Result<ApproveByEmployee, DbError>;

    /// `format` の登録の人数 (承認待ちを含み、削除済みの乗務員を除く) と、
    /// `employee_id` がその中に既に居るか (居れば PUT は上書きで人数が増えない)。
    async fn registration_count(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        format: &str,
    ) -> Result<(i64, bool), DbError>;

    /// 学習後のテンプレートを書き戻す。読んだときの `updated_at` のままのときだけ書き、
    /// 間に登録し直し・別の照合の書き戻しが入っていたら何もしない (`Ok(false)`)。
    async fn update_learned(
        &self,
        tenant_id: Uuid,
        id: Uuid,
        template: &str,
        read_updated_at: DateTime<Utc>,
    ) -> Result<bool, DbError>;

    /// 端末 `device_id` で撮った module の記録を預かる (1 乗務員 1 端末 1 行、同じ端末なら差し替え)。
    /// `Ok(None)` = 承認済みの module の行が在る生きている乗務員が居ない (409 に写す)。
    async fn upsert_device_record(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        record: &str,
        approval: DeviceApproval,
    ) -> Result<Option<DateTime<Utc>>, DbError>;

    /// 端末 `device_id` の記録を `record` に入れ替える (承認済みとして預ける)。同じ transaction で、入れ替える前に
    /// 配っていた記録 `previous` を履歴 (`vein_device_record_history`、kind = [`HISTORY_PREVIOUS`]) に 1 行足す。
    /// `Ok(None)` = 承認済みの module の行が在る生きている乗務員が居ない (何も書かない。409 に写す)。
    async fn replace_device_record(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        previous: &str,
        record: &str,
    ) -> Result<Option<DateTime<Utc>>, DbError>;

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

    /// テナントの端末ごとの記録 (承認済みの module の行が在る乗務員の、承認済みの分。古い順)。
    async fn list_device_records(&self, tenant_id: Uuid) -> Result<Vec<DeviceRecordRow>, DbError>;

    /// テナントの、`since` 以降に預かった端末ごとの記録 (承認待ちも含む。預かった時刻の古い順に最大 `limit` 件)。
    async fn list_device_records_since(
        &self,
        tenant_id: Uuid,
        since: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<DeviceRecordStateRow>, DbError>;

    /// 乗務員のテンプレート (と端末ごとの記録) を消す。`Ok(false)` = 登録が無い。
    async fn delete(&self, tenant_id: Uuid, employee_id: Uuid) -> Result<bool, DbError>;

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

    /// 登録の結果のメール ([`crate::enroll_report`]) の材料: `ids` のうち生きている社員の氏名と、日報と同じ宛先。
    async fn enroll_report_context(
        &self,
        tenant_id: Uuid,
        ids: &[Uuid],
    ) -> Result<crate::enroll_report::Context, DbError>;

    /// 覚えの確かめ 1 回を 1 行足す。
    async fn insert_study_check_event(
        &self,
        tenant_id: Uuid,
        event: &NewStudyCheckEvent,
    ) -> Result<(), DbError>;

    /// 90 日より古い照合・覚えの確かめの行を、テナントをまたいで消す (定時実行)。消した行数を返す。
    async fn purge_match_events(&self) -> Result<i64, DbError>;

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

    /// 承認済みの module の基の記録 1 行 (生きている乗務員。無ければ `None`)。
    async fn base_record(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Option<BaseRecord>, DbError>;

    /// 基の記録を、本を抜いた後の記録 `trimmed_record` に書き換える (元の記録は退避。`updated_at` を進める)。
    /// `expected_updated_at` は [`Self::base_record`] で読んだ版。`Ok(None)` = 版が違う (登録し直された・他で抜かれた) か、
    /// 承認済みの module の行が無い。返すのは (新しい updated_at, 抜いた時刻)。
    async fn base_trim(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        expected_updated_at: DateTime<Utc>,
        trimmed_record: &str,
        removed_indexes: &[i32],
        trimmed_by_user_id: Uuid,
    ) -> Result<Option<(DateTime<Utc>, DateTime<Utc>)>, DbError>;

    /// 基の記録を、退避した元の記録に戻す。`Ok(None)` = 抜いていない。返すのは新しい updated_at。
    async fn base_trim_revert(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Option<DateTime<Utc>>, DbError>;

    /// A (`enrolling_employee_id`) が B (`colliding_employee_id`) と重複したときに撮った 1 本入りの記録 (端末 `device_id` の分を先に)。無ければ `None`。
    async fn enrolling_capture(
        &self,
        tenant_id: Uuid,
        enrolling_employee_id: Uuid,
        colliding_employee_id: Uuid,
        device_id: &str,
    ) -> Result<Option<String>, DbError>;

    /// 本を抜いた記録を入れる (効いている行があれば元に戻してから、1 transaction で)。
    /// `Ok(None)` = 生きている社員が居ない (404 に写す)。
    async fn create_record_trim(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        removed_indexes: &[i32],
        trimmed_record: &str,
        created_by_user_id: Uuid,
    ) -> Result<Option<RecordTrimRow>, DbError>;

    /// 本を抜いた記録を 1 つ元に戻す。`Ok(false)` = 無いか、もう戻した。
    async fn revert_record_trim(&self, tenant_id: Uuid, id: Uuid) -> Result<bool, DbError>;

    /// その端末で登録し直した乗務員の、効いている「本を抜いた記録」を元に戻す (無ければ何もしない)。
    async fn revert_active_record_trim(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
    ) -> Result<(), DbError>;

    /// 端末 `device_id` で効いている「本を抜いた記録」(生きている社員だけ。古い順)。
    async fn record_trims_on_device(
        &self,
        tenant_id: Uuid,
        device_id: &str,
    ) -> Result<Vec<RecordTrimRow>, DbError>;

    /// テナントの効いている「本を抜いた記録」の一覧 (新しい順。記録は返さない)。
    async fn list_record_trims(&self, tenant_id: Uuid) -> Result<Vec<RecordTrimItem>, DbError>;

    /// テナント全体の、効いている「本を抜いた記録」(記録つき。生きている社員だけ。古い順)。
    /// 端末へ配る記録を選ぶとき、引き継ぎ元の端末の印も見るために全端末ぶんを 1 回で引く。
    async fn record_trims_of_tenant(&self, tenant_id: Uuid) -> Result<Vec<RecordTrimRow>, DbError>;

    /// 乗務員 `employee_id` について、効いている「本を抜いた記録」を端末ごとに (古い順)。
    async fn record_trims_of_employee(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Vec<RecordTrimRow>, DbError>;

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
}
