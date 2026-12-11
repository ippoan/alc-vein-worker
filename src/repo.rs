//! Worker の `VeinTemplatesRepository`。**実装は `alc_vein::pg`** (SQL は alc-vein の `repo::sql` の定数、
//! テナントの transaction の部品は共通 crate `alc-worker-db`。この Worker に SQL を書かない) で、
//! ここが足すのは DB に使った時間の計測と、失敗のログだけ。接続は [`crate::db::connect`] が張る。
//!
//! ## RLS (trait のメソッド 1 回 = 1 トランザクション)
//!
//! DB の前には transaction mode のプーラー (staging は Container 内の PgBouncer、本番は
//! Supabase のプーラー) が入り、トランザクション単位で上流のコネクションを使い回す。
//! monolith の `set_current_tenant` (migrations/004・062、`set_config(.., false)` = session スコープ)
//! をそのまま打つと、tenant が別リクエスト (別テナント) へ漏れるか、次の文が別の
//! コネクションに載って行ゼロになる。だから必ず `BEGIN` の中で
//! `set_config('app.current_tenant_id', $1, true)` (= `SET LOCAL`、COMMIT/ROLLBACK で消える)
//! を打ち、同じトランザクションの中でクエリを流す (`alc_worker_db::PgClient::tenant_tx` がこの順を固定する)。
//!
//! `set_current_tenant` は `set_config` を包むだけ (検証なし) で、SECURITY DEFINER も
//! custom GUC の設定に権限が要らないので効いていない。第 3 引数を `true` にした
//! `set_config` を直接打つのと、スコープ以外は同じ。
//!
//! search_path も同じ `SELECT` で `SET LOCAL` 相当にする (プーラーが接続文字列の
//! `options=-c search_path=..` を上流へ渡す保証が無く、DB 既定に頼らないため)。
//!
//! 流すのは型付きの名前なしの文だけ (名前付き prepared statement は Hyperdrive 経由で接続が切れる。
//! Refs ippoan/rust-alc-api#723)。
//!
//! メソッドごとにトランザクションを閉じるので、`POST /vein/identify` は
//! 「tx1 で一覧 → トランザクションの外で照合 → tx2 で学習の書き戻し」になり、照合の CPU の間
//! プーラーのコネクションを握らない。

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};

use alc_core_wasm::DbError;
use alc_vein::auth_shots::{AuthShotStatus, Judgment, NewAuthShot, StoredShot};
use alc_vein::pg::PgVeinTemplates;
use alc_vein::repo::{
    ApprovalItem, ApproveByEmployee, BaseRecord, BiometricConsentItem, CollisionNotice,
    ConsentExclusionItem, DeviceApproval, DeviceExclusionItem, DeviceRecordRow,
    DeviceRecordStateRow, NewMatchEvent, NewStudyCheckEvent, NewSyncReport, PendingModuleItem,
    RecordTrimItem, RecordTrimRow, SyncReportRow, VeinTemplateRow, VeinTemplatesRepository,
};
use alc_vein::report::Facts;
use alc_worker_db::PgClient;
use chrono::{DateTime, Utc};
use uuid::Uuid;
use worker::{console_error, Date};

/// 1 リクエストぶんの repo。接続 ([`PgClient`]) は handler の外 (fetch) で張って渡す。
pub struct WorkerVeinTemplatesRepository {
    inner: PgVeinTemplates,
    /// DB に使った時間の合計 (ms)。fetch がリクエスト全体から引いて Server-Timing に載せる
    db_ms: AtomicU64,
}

impl WorkerVeinTemplatesRepository {
    pub fn new(client: PgClient) -> Self {
        Self {
            inner: PgVeinTemplates::new(client),
            db_ms: AtomicU64::new(0),
        }
    }

    pub fn db_ms(&self) -> u64 {
        self.db_ms.load(Ordering::Relaxed)
    }

    /// この接続の `current_user` (`GET /internal/db-role` 用、Refs ippoan/auth-worker#605)。
    /// テナントを取らず、トランザクションも張らない単発の 1 文 (`alc_worker_db::PgClient::current_user`)。
    /// 失敗は `None` (エラーの詳細は呼び出し側にもログにも出さない)。
    pub async fn current_user(&self) -> Option<String> {
        let started = Date::now().as_millis();
        let user = self.inner.current_user().await;
        self.add_db_ms(started);
        user
    }

    /// `inner` の 1 メソッドを待ち、成功したときだけ所要時間を `db_ms` に足す。
    /// routes は 500 の中身を返さないので、失敗の原因はここで Workers のログに残す。
    async fn timed<T>(&self, call: impl Future<Output = Result<T, DbError>>) -> Result<T, DbError> {
        let started = Date::now().as_millis();
        match call.await {
            Ok(out) => {
                self.add_db_ms(started);
                Ok(out)
            }
            Err(err) => {
                console_error!("vein repo: {err:?}");
                Err(err)
            }
        }
    }

    fn add_db_ms(&self, started: u64) {
        let spent = Date::now().as_millis().saturating_sub(started);
        self.db_ms.fetch_add(spent, Ordering::Relaxed);
    }
}

#[async_trait::async_trait]
impl VeinTemplatesRepository for WorkerVeinTemplatesRepository {
    async fn upsert(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        template: &str,
        format: &str,
        registered_device_id: Option<&str>,
    ) -> Result<Option<DateTime<Utc>>, DbError> {
        self.timed(self.inner.upsert(
            tenant_id,
            employee_id,
            template,
            format,
            registered_device_id,
        ))
        .await
    }

    async fn list(&self, tenant_id: Uuid, format: &str) -> Result<Vec<VeinTemplateRow>, DbError> {
        self.timed(self.inner.list(tenant_id, format)).await
    }

    async fn list_by_approval(
        &self,
        tenant_id: Uuid,
        approved: bool,
    ) -> Result<Vec<ApprovalItem>, DbError> {
        self.timed(self.inner.list_by_approval(tenant_id, approved))
            .await
    }

    async fn approve(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        approved_by: Uuid,
        updated_at: DateTime<Utc>,
        device_id: Option<&str>,
    ) -> Result<bool, DbError> {
        self.timed(
            self.inner
                .approve(tenant_id, employee_id, approved_by, updated_at, device_id),
        )
        .await
    }

    async fn list_pending_modules(
        &self,
        tenant_id: Uuid,
    ) -> Result<Vec<PendingModuleItem>, DbError> {
        self.timed(self.inner.list_pending_modules(tenant_id)).await
    }

    async fn approve_by_employee(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        approver_employee_id: Uuid,
        updated_at: DateTime<Utc>,
        device_id: Option<&str>,
    ) -> Result<ApproveByEmployee, DbError> {
        self.timed(self.inner.approve_by_employee(
            tenant_id,
            employee_id,
            approver_employee_id,
            updated_at,
            device_id,
        ))
        .await
    }

    async fn registration_count(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        format: &str,
    ) -> Result<(i64, bool), DbError> {
        self.timed(
            self.inner
                .registration_count(tenant_id, employee_id, format),
        )
        .await
    }

    async fn update_learned(
        &self,
        tenant_id: Uuid,
        id: Uuid,
        template: &str,
        read_updated_at: DateTime<Utc>,
    ) -> Result<bool, DbError> {
        self.timed(
            self.inner
                .update_learned(tenant_id, id, template, read_updated_at),
        )
        .await
    }

    async fn upsert_device_record(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        record: &str,
        approval: DeviceApproval,
    ) -> Result<Option<DateTime<Utc>>, DbError> {
        self.timed(self.inner.upsert_device_record(
            tenant_id,
            employee_id,
            device_id,
            record,
            approval,
        ))
        .await
    }

    async fn replace_device_record(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        previous: &str,
        record: &str,
    ) -> Result<Option<DateTime<Utc>>, DbError> {
        self.timed(self.inner.replace_device_record(
            tenant_id,
            employee_id,
            device_id,
            previous,
            record,
        ))
        .await
    }

    async fn append_device_record_history(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        rows: Vec<(&'static str, String)>,
    ) -> Result<(), DbError> {
        self.timed(
            self.inner
                .append_device_record_history(tenant_id, employee_id, device_id, rows),
        )
        .await
    }

    async fn list_device_record_history(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        kind: &'static str,
        limit: i64,
    ) -> Result<Vec<String>, DbError> {
        self.timed(self.inner.list_device_record_history(
            tenant_id,
            employee_id,
            device_id,
            kind,
            limit,
        ))
        .await
    }

    async fn list_device_records(&self, tenant_id: Uuid) -> Result<Vec<DeviceRecordRow>, DbError> {
        self.timed(self.inner.list_device_records(tenant_id)).await
    }

    async fn list_device_records_since(
        &self,
        tenant_id: Uuid,
        since: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<DeviceRecordStateRow>, DbError> {
        self.timed(
            self.inner
                .list_device_records_since(tenant_id, since, limit),
        )
        .await
    }

    async fn delete(&self, tenant_id: Uuid, employee_id: Uuid) -> Result<bool, DbError> {
        self.timed(self.inner.delete(tenant_id, employee_id)).await
    }

    async fn insert_auth_shot(
        &self,
        tenant_id: Uuid,
        shot: &NewAuthShot,
        judgments: &[Judgment],
    ) -> Result<bool, DbError> {
        self.timed(self.inner.insert_auth_shot(tenant_id, shot, judgments))
            .await
    }

    async fn list_auth_shots(
        &self,
        tenant_id: Uuid,
        since: Option<DateTime<Utc>>,
        limit: i64,
    ) -> Result<Vec<StoredShot>, DbError> {
        self.timed(self.inner.list_auth_shots(tenant_id, since, limit))
            .await
    }

    async fn insert_judgments(
        &self,
        tenant_id: Uuid,
        judgments: &[(Uuid, Judgment)],
    ) -> Result<(), DbError> {
        self.timed(self.inner.insert_judgments(tenant_id, judgments))
            .await
    }

    async fn list_auth_shot_status(
        &self,
        tenant_id: Uuid,
        limit: i64,
    ) -> Result<Vec<AuthShotStatus>, DbError> {
        self.timed(self.inner.list_auth_shot_status(tenant_id, limit))
            .await
    }

    async fn purge_auth_shots(&self) -> Result<i64, DbError> {
        self.timed(self.inner.purge_auth_shots()).await
    }

    async fn insert_match_event(
        &self,
        tenant_id: Uuid,
        event: &NewMatchEvent,
    ) -> Result<(), DbError> {
        self.timed(self.inner.insert_match_event(tenant_id, event))
            .await
    }

    async fn mismatch_decision(
        &self,
        tenant_id: Uuid,
        source: alc_vein::mismatch_alert::Source,
        device_id: &str,
        anchor: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<alc_vein::mismatch_alert::Decision, DbError> {
        self.timed(
            self.inner
                .mismatch_decision(tenant_id, source, device_id, anchor, now),
        )
        .await
    }

    async fn enroll_report_context(
        &self,
        tenant_id: Uuid,
        ids: &[Uuid],
    ) -> Result<alc_vein::enroll_report::Context, DbError> {
        self.timed(self.inner.enroll_report_context(tenant_id, ids))
            .await
    }

    async fn insert_study_check_event(
        &self,
        tenant_id: Uuid,
        event: &NewStudyCheckEvent,
    ) -> Result<(), DbError> {
        self.timed(self.inner.insert_study_check_event(tenant_id, event))
            .await
    }

    async fn purge_match_events(&self) -> Result<i64, DbError> {
        self.timed(self.inner.purge_match_events()).await
    }

    async fn report_tenants(&self) -> Result<Vec<Uuid>, DbError> {
        self.timed(self.inner.report_tenants()).await
    }

    async fn report_facts(
        &self,
        tenant_id: Uuid,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Facts, DbError> {
        self.timed(self.inner.report_facts(tenant_id, from, to))
            .await
    }

    async fn claim_collision_notice(
        &self,
        tenant_id: Uuid,
        enrolling_employee_id: Uuid,
        colliding_employee_id: Uuid,
        device_id: &str,
        enrolling_capture: Option<&str>,
    ) -> Result<CollisionNotice, DbError> {
        self.timed(self.inner.claim_collision_notice(
            tenant_id,
            enrolling_employee_id,
            colliding_employee_id,
            device_id,
            enrolling_capture,
        ))
        .await
    }

    async fn upsert_device_exclusion(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        excluded_by_user_id: Uuid,
        reason: Option<&str>,
    ) -> Result<Option<(Uuid, DateTime<Utc>)>, DbError> {
        self.timed(self.inner.upsert_device_exclusion(
            tenant_id,
            employee_id,
            device_id,
            excluded_by_user_id,
            reason,
        ))
        .await
    }

    async fn list_device_exclusions(
        &self,
        tenant_id: Uuid,
    ) -> Result<Vec<DeviceExclusionItem>, DbError> {
        self.timed(self.inner.list_device_exclusions(tenant_id))
            .await
    }

    async fn list_biometric_consents(
        &self,
        tenant_id: Uuid,
        employee_id: Option<Uuid>,
        limit: i64,
    ) -> Result<Vec<BiometricConsentItem>, DbError> {
        self.timed(
            self.inner
                .list_biometric_consents(tenant_id, employee_id, limit),
        )
        .await
    }

    async fn insert_consent_exclusion(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        excluded_by: Uuid,
    ) -> Result<bool, DbError> {
        self.timed(
            self.inner
                .insert_consent_exclusion(tenant_id, employee_id, excluded_by),
        )
        .await
    }

    async fn list_consent_exclusions(
        &self,
        tenant_id: Uuid,
    ) -> Result<Vec<ConsentExclusionItem>, DbError> {
        self.timed(self.inner.list_consent_exclusions(tenant_id))
            .await
    }

    async fn delete_consent_exclusion(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<bool, DbError> {
        self.timed(self.inner.delete_consent_exclusion(tenant_id, employee_id))
            .await
    }

    async fn delete_device_exclusion(&self, tenant_id: Uuid, id: Uuid) -> Result<bool, DbError> {
        self.timed(self.inner.delete_device_exclusion(tenant_id, id))
            .await
    }

    async fn excluded_on_device(
        &self,
        tenant_id: Uuid,
        device_id: &str,
    ) -> Result<Vec<Uuid>, DbError> {
        self.timed(self.inner.excluded_on_device(tenant_id, device_id))
            .await
    }

    async fn insert_biometric_consent(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        consent_version: &str,
        device_id: Option<&str>,
    ) -> Result<bool, DbError> {
        self.timed(self.inner.insert_biometric_consent(
            tenant_id,
            employee_id,
            consent_version,
            device_id,
        ))
        .await
    }

    async fn clear_device_exclusion(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
    ) -> Result<(), DbError> {
        self.timed(
            self.inner
                .clear_device_exclusion(tenant_id, employee_id, device_id),
        )
        .await
    }

    async fn enrolling_capture(
        &self,
        tenant_id: Uuid,
        enrolling_employee_id: Uuid,
        colliding_employee_id: Uuid,
        device_id: &str,
    ) -> Result<Option<String>, DbError> {
        self.timed(self.inner.enrolling_capture(
            tenant_id,
            enrolling_employee_id,
            colliding_employee_id,
            device_id,
        ))
        .await
    }

    async fn base_record(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Option<BaseRecord>, DbError> {
        self.timed(self.inner.base_record(tenant_id, employee_id))
            .await
    }

    async fn base_trim(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        expected_updated_at: DateTime<Utc>,
        trimmed_record: &str,
        removed_indexes: &[i32],
        trimmed_by_user_id: Uuid,
    ) -> Result<Option<(DateTime<Utc>, DateTime<Utc>)>, DbError> {
        self.timed(self.inner.base_trim(
            tenant_id,
            employee_id,
            expected_updated_at,
            trimmed_record,
            removed_indexes,
            trimmed_by_user_id,
        ))
        .await
    }

    async fn base_trim_revert(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Option<DateTime<Utc>>, DbError> {
        self.timed(self.inner.base_trim_revert(tenant_id, employee_id))
            .await
    }

    async fn create_record_trim(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        removed_indexes: &[i32],
        trimmed_record: &str,
        created_by_user_id: Uuid,
    ) -> Result<Option<RecordTrimRow>, DbError> {
        self.timed(self.inner.create_record_trim(
            tenant_id,
            employee_id,
            device_id,
            removed_indexes,
            trimmed_record,
            created_by_user_id,
        ))
        .await
    }

    async fn revert_record_trim(&self, tenant_id: Uuid, id: Uuid) -> Result<bool, DbError> {
        self.timed(self.inner.revert_record_trim(tenant_id, id))
            .await
    }

    async fn revert_active_record_trim(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
    ) -> Result<(), DbError> {
        self.timed(
            self.inner
                .revert_active_record_trim(tenant_id, employee_id, device_id),
        )
        .await
    }

    async fn record_trims_on_device(
        &self,
        tenant_id: Uuid,
        device_id: &str,
    ) -> Result<Vec<RecordTrimRow>, DbError> {
        self.timed(self.inner.record_trims_on_device(tenant_id, device_id))
            .await
    }

    async fn list_record_trims(&self, tenant_id: Uuid) -> Result<Vec<RecordTrimItem>, DbError> {
        self.timed(self.inner.list_record_trims(tenant_id)).await
    }

    async fn record_trims_of_tenant(&self, tenant_id: Uuid) -> Result<Vec<RecordTrimRow>, DbError> {
        self.timed(self.inner.record_trims_of_tenant(tenant_id))
            .await
    }

    async fn record_trims_of_employee(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Vec<RecordTrimRow>, DbError> {
        self.timed(self.inner.record_trims_of_employee(tenant_id, employee_id))
            .await
    }

    async fn upsert_sync_report(
        &self,
        tenant_id: Uuid,
        report: &NewSyncReport,
    ) -> Result<bool, DbError> {
        self.timed(self.inner.upsert_sync_report(tenant_id, report))
            .await
    }

    async fn sync_reports_of_employee(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Vec<SyncReportRow>, DbError> {
        self.timed(self.inner.sync_reports_of_employee(tenant_id, employee_id))
            .await
    }
}
