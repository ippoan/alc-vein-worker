//! `routes` の口を DB なしで確かめる (repo は fake に差し替える)。
//! SQL の側 (RLS・upsert・updated_at の競合) は crates/alc-vein/tests/sql_db.rs が組み込みの PostgreSQL で見る。

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Extension;
use base64::{engine::general_purpose::STANDARD, Engine};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use tower::ServiceExt;
use uuid::Uuid;

use alc_core_wasm::{AuthUser, DbError, TenantId};

use super::tenant_router;
use super::{MAX_MODULE_RECORDS, MAX_MODULE_RECORD_BYTES};
use crate::auth_shots::{
    self, AuthShotStatus, Judgment, NewAuthShot, StoredJudgment, StoredShot, REJUDGE_LIMIT,
};
use crate::matcher::{self, synth, MAX_TEMPLATES};
use crate::mismatch_alert::{Decision, Hit, Source};
use crate::repo::{
    ApprovalItem, ApproveByEmployee, BaseRecord, BaseTrimInfo, BiometricConsentItem,
    CollisionNotice, ConsentExclusionItem, DeviceApproval, DeviceExclusionItem, DeviceRecordRow,
    DeviceRecordStateRow, NewMatchEvent, NewStudyCheckEvent, NewSyncReport, PendingModuleItem,
    RecordTrimItem, RecordTrimRow, SyncReportRow, VeinTemplateRow, VeinTemplatesRepository,
    FORMAT_MODULE, HISTORY_PREVIOUS,
};
use crate::VeinState;

/// fake の repo。`employees` に居る乗務員だけ登録でき、`fail` で全メソッドが DB エラー、
/// `conflict` で書き戻しが競合 (0 行) になる。登録は承認待ち (`pending`) で入り、`list` は承認済みだけを返す。
#[derive(Default)]
struct FakeRepo {
    employees: Mutex<Vec<(Uuid, String)>>,
    rows: Mutex<Vec<VeinTemplateRow>>,
    /// 承認待ちの乗務員 (`rows` のうち `list` に出さないもの)。
    pending: Mutex<Vec<Uuid>>,
    /// `rows` のうち形式が module の乗務員 (それ以外は chara)。
    modules: Mutex<Vec<Uuid>>,
    /// 承認した管理者の user_id (承認した順)。
    approved_by: Mutex<Vec<Uuid>>,
    /// role に manager か admin を持つ乗務員。
    managers: Mutex<Vec<Uuid>>,
    /// 運行管理者として承認された (対象, 承認者)。
    approved_by_employee: Mutex<Vec<(Uuid, Uuid)>>,
    /// 端末ごとの記録 (`vein_device_records`)。
    device_records: Mutex<Vec<DeviceRecordRow>>,
    /// 端末ごとの記録の承認 ((乗務員, 端末) → 承認の種類。無ければ承認済み)。
    device_approvals: Mutex<Vec<((Uuid, String), DeviceApproval)>>,
    fail: AtomicBool,
    /// upsert だけを DB エラーにする (人数の数えは通す)。
    fail_upsert: AtomicBool,
    conflict: AtomicBool,
    /// list_device_records だけを DB エラーにする。
    fail_device_list: AtomicBool,
    /// upsert_device_record (と replace_device_record) だけを DB エラーにする。
    fail_device_upsert: AtomicBool,
    /// 端末の記録の履歴 (乗務員, 端末, kind, 記録)。足した順
    history: Mutex<Vec<(Uuid, String, &'static str, String)>>,
    /// update_learned の呼び出し (id, 読んだ updated_at)。
    learned_calls: Mutex<Vec<(Uuid, DateTime<Utc>)>>,
    /// 保存した認証ログの撮影 (保存時刻つき。古い順)。
    shots: Mutex<Vec<(NewAuthShot, DateTime<Utc>)>>,
    /// 保存した判定 (撮影の id, 判定)。
    judgments: Mutex<Vec<(Uuid, Judgment)>>,
    /// 認証ログのメソッドのうち、DB エラーにするもの (メソッド名)。
    fail_shot_methods: Mutex<Vec<&'static str>>,
    /// 撮影の鍵が取れていない。
    no_key: AtomicBool,
    /// 日報のテスト送信の送り手
    mailer: Mutex<Option<crate::report::SharedMailer>>,
    /// 端末名の引き手 (無ければ代わりの名)
    labels: Mutex<Option<crate::report::SharedDeviceLabels>>,
    /// 保存した照合の記録 (端末ごとの `POST /vein/match-events`)
    match_events: Mutex<Vec<(Uuid, NewMatchEvent)>>,
    /// 保存した覚えの確かめの記録
    study_events: Mutex<Vec<(Uuid, NewStudyCheckEvent)>>,
    /// 日報の対象のテナント
    report_tenants: Mutex<Vec<Uuid>>,
    /// 日報の材料 (テナントごと。無ければ空の材料 = 宛先なし)
    report_facts: Mutex<Vec<(Uuid, crate::report::Facts)>>,
    /// 日報の引きを DB エラーにする (`tenants` / `facts`)
    fail_report: Mutex<Vec<&'static str>>,
    /// 「指静脈の日報」のグループの使える宛先 (重複の通知の宛先)
    recipients: Mutex<Vec<String>>,
    /// 重複の通知の印 (登録しようとした人, 一致した相手, 端末)。fake では 24 時間が過ぎない
    collision_notices: Mutex<Vec<(Uuid, Uuid, String)>>,
    /// 端末ごとに一時的に外す印
    exclusions: Mutex<Vec<DeviceExclusionItem>>,
    /// 重複の通知・外す印・本を抜いた記録のメソッドのうち、DB エラーにするもの (メソッド名)
    fail_exclusion_methods: Mutex<Vec<&'static str>>,
    /// 本を抜いた記録 (効いている行だけ。元に戻したら消す)
    trims: Mutex<Vec<RecordTrimRow>>,
    /// 基の記録の本を抜いた跡 (乗務員, 退避した元の記録, 跡)。登録し直したら消える
    base_trims: Mutex<Vec<(Uuid, String, BaseTrimInfo)>>,
    /// 端末が預けた書き直しの報告 (乗務員, 報告)。(端末, 乗務員) ごとに 1 行
    sync_reports: Mutex<Vec<(Uuid, SyncReportRow)>>,
    /// 重複の通知の行に残した A の 1 本 ((A, B, 端末), 記録)
    captures: Mutex<Vec<(CaptureKey, String)>>,
    /// 同意の記録 (乗務員, 文面の版, 端末)。足した順
    consents: Mutex<Vec<(Uuid, String, Option<String>)>>,
    /// 「同意がまだの人」から外した社員 (乗務員, 外した管理者)。外した順
    consent_exclusions: Mutex<Vec<(Uuid, Uuid)>>,
}

/// 重複の通知の行の鍵 (登録しようとした人, 一致した相手, 端末)
type CaptureKey = (Uuid, Uuid, String);

impl FakeRepo {
    fn device_approval(&self, d: &DeviceRecordRow) -> DeviceApproval {
        self.device_approvals
            .lock()
            .unwrap()
            .iter()
            .find(|((e, dev), _)| *e == d.employee_id && *dev == d.device_id)
            .map(|(_, a)| *a)
            .unwrap_or(DeviceApproval::Approved)
    }

    fn set_device_approval(&self, employee_id: Uuid, device_id: &str, approval: DeviceApproval) {
        let mut approvals = self.device_approvals.lock().unwrap();
        approvals.retain(|((e, dev), _)| !(*e == employee_id && dev == device_id));
        approvals.push(((employee_id, device_id.to_string()), approval));
    }

    fn name_of(&self, employee_id: Uuid) -> String {
        self.employees
            .lock()
            .unwrap()
            .iter()
            .find(|(id, _)| *id == employee_id)
            .map(|(_, n)| n.clone())
            .unwrap_or_default()
    }

    fn check(&self) -> Result<(), DbError> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(DbError::Other("pool timed out".into()));
        }
        Ok(())
    }

    fn check_report(&self, what: &'static str) -> Result<(), DbError> {
        self.check()?;
        if self.fail_report.lock().unwrap().contains(&what) {
            return Err(DbError::Other("pool timed out".into()));
        }
        Ok(())
    }

    fn check_exclusion(&self, method: &'static str) -> Result<(), DbError> {
        if self
            .fail_exclusion_methods
            .lock()
            .unwrap()
            .contains(&method)
        {
            return Err(DbError::Other("pool timed out".into()));
        }
        Ok(())
    }

    fn check_shots(&self, method: &'static str) -> Result<(), DbError> {
        self.check()?;
        if self.fail_shot_methods.lock().unwrap().contains(&method) {
            return Err(DbError::Other("pool timed out".into()));
        }
        Ok(())
    }

    fn add_employee(&self, name: &str) -> Uuid {
        let id = Uuid::new_v4();
        self.employees.lock().unwrap().push((id, name.to_string()));
        id
    }

    fn template_of(&self, employee_id: Uuid) -> String {
        let rows = self.rows.lock().unwrap();
        rows.iter()
            .find(|r| r.employee_id == employee_id)
            .unwrap()
            .template
            .clone()
    }
}

#[async_trait]
impl VeinTemplatesRepository for FakeRepo {
    async fn upsert(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
        template: &str,
        format: &str,
        registered_device_id: Option<&str>,
    ) -> Result<Option<DateTime<Utc>>, DbError> {
        self.check()?;
        if self.fail_upsert.load(Ordering::SeqCst) {
            return Err(DbError::Other("pool timed out".into()));
        }
        let employees = self.employees.lock().unwrap();
        let Some((_, name)) = employees.iter().find(|(id, _)| *id == employee_id) else {
            return Ok(None);
        };
        let now = Utc::now();
        // 登録し直すと、基の記録の本を抜いた跡と退避した元の記録は消える
        self.base_trims
            .lock()
            .unwrap()
            .retain(|(e, _, _)| *e != employee_id);
        let mut rows = self.rows.lock().unwrap();
        rows.retain(|r| r.employee_id != employee_id);
        rows.push(VeinTemplateRow {
            id: Uuid::new_v4(),
            employee_id,
            name: name.clone(),
            template: template.to_string(),
            updated_at: now,
            registered_device_id: registered_device_id.map(str::to_owned),
        });
        // 形式も上書きする
        let mut modules = self.modules.lock().unwrap();
        modules.retain(|e| *e != employee_id);
        if format == FORMAT_MODULE {
            modules.push(employee_id);
        }
        // 登録は上書きも承認待ち
        let mut pending = self.pending.lock().unwrap();
        pending.retain(|e| *e != employee_id);
        pending.push(employee_id);
        Ok(Some(now))
    }

    async fn list(&self, _tenant_id: Uuid, format: &str) -> Result<Vec<VeinTemplateRow>, DbError> {
        self.check()?;
        let pending = self.pending.lock().unwrap();
        let modules = self.modules.lock().unwrap();
        let rows = self.rows.lock().unwrap();
        Ok(rows
            .iter()
            .filter(|r| {
                !pending.contains(&r.employee_id)
                    && modules.contains(&r.employee_id) == (format == FORMAT_MODULE)
            })
            .cloned()
            .collect())
    }

    async fn list_by_approval(
        &self,
        _tenant_id: Uuid,
        approved: bool,
    ) -> Result<Vec<ApprovalItem>, DbError> {
        self.check()?;
        let pending = self.pending.lock().unwrap();
        let rows = self.rows.lock().unwrap();
        Ok(rows
            .iter()
            .filter(|r| pending.contains(&r.employee_id) != approved)
            .map(|r| ApprovalItem {
                employee_id: r.employee_id,
                updated_at: r.updated_at,
                base_trim: self
                    .base_trims
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|(e, _, _)| *e == r.employee_id)
                    .map(|(_, _, t)| t.clone()),
            })
            .collect())
    }

    async fn approve(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
        approved_by: Uuid,
        updated_at: DateTime<Utc>,
        device_id: Option<&str>,
    ) -> Result<bool, DbError> {
        self.check()?;
        if let Some(device_id) = device_id {
            let waiting = self.device_records.lock().unwrap().iter().any(|d| {
                d.employee_id == employee_id
                    && d.device_id == device_id
                    && d.updated_at == updated_at
                    && self.device_approval(d) == DeviceApproval::Pending
            });
            if !waiting {
                return Ok(false);
            }
            self.set_device_approval(employee_id, device_id, DeviceApproval::Approved);
            self.approved_by.lock().unwrap().push(approved_by);
            return Ok(true);
        }
        let mut pending = self.pending.lock().unwrap();
        let rows = self.rows.lock().unwrap();
        let version_matches = rows
            .iter()
            .any(|r| r.employee_id == employee_id && r.updated_at == updated_at);
        if !version_matches || !pending.contains(&employee_id) {
            return Ok(false);
        }
        pending.retain(|e| *e != employee_id);
        self.approved_by.lock().unwrap().push(approved_by);
        Ok(true)
    }

    async fn list_pending_modules(
        &self,
        _tenant_id: Uuid,
    ) -> Result<Vec<PendingModuleItem>, DbError> {
        self.check()?;
        let pending = self.pending.lock().unwrap();
        let modules = self.modules.lock().unwrap();
        let rows = self.rows.lock().unwrap();
        Ok(rows
            .iter()
            .filter(|r| pending.contains(&r.employee_id) && modules.contains(&r.employee_id))
            .map(|r| PendingModuleItem {
                employee_id: r.employee_id,
                name: r.name.clone(),
                updated_at: r.updated_at,
                registered_device_id: r.registered_device_id.clone(),
                device_id: None,
            })
            .chain(
                self.device_records
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|d| self.device_approval(d) == DeviceApproval::Pending)
                    .map(|d| PendingModuleItem {
                        employee_id: d.employee_id,
                        name: self.name_of(d.employee_id),
                        updated_at: d.updated_at,
                        registered_device_id: Some(d.device_id.clone()),
                        device_id: Some(d.device_id.clone()),
                    }),
            )
            .collect())
    }

    async fn approve_by_employee(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
        approver_employee_id: Uuid,
        updated_at: DateTime<Utc>,
        device_id: Option<&str>,
    ) -> Result<ApproveByEmployee, DbError> {
        self.check()?;
        if !self
            .managers
            .lock()
            .unwrap()
            .contains(&approver_employee_id)
        {
            return Ok(ApproveByEmployee::ApproverNotManager);
        }
        let mut pending = self.pending.lock().unwrap();
        let modules = self.modules.lock().unwrap();
        let rows = self.rows.lock().unwrap();
        let enrolled = rows.iter().any(|r| r.employee_id == approver_employee_id)
            && modules.contains(&approver_employee_id)
            && !pending.contains(&approver_employee_id);
        if !enrolled {
            return Ok(ApproveByEmployee::ApproverNotEnrolled);
        }
        if let Some(device_id) = device_id {
            let devices = self.device_records.lock().unwrap();
            let waiting = devices.iter().any(|d| {
                d.employee_id == employee_id
                    && d.device_id == device_id
                    && d.updated_at == updated_at
                    && self.device_approval(d) == DeviceApproval::Pending
            });
            if !waiting {
                return Ok(ApproveByEmployee::Conflict);
            }
            self.set_device_approval(employee_id, device_id, DeviceApproval::Approved);
            self.approved_by_employee
                .lock()
                .unwrap()
                .push((employee_id, approver_employee_id));
            return Ok(ApproveByEmployee::Approved);
        }
        let version_matches = rows
            .iter()
            .any(|r| r.employee_id == employee_id && r.updated_at == updated_at);
        if !version_matches || !pending.contains(&employee_id) {
            return Ok(ApproveByEmployee::Conflict);
        }
        pending.retain(|e| *e != employee_id);
        self.approved_by_employee
            .lock()
            .unwrap()
            .push((employee_id, approver_employee_id));
        Ok(ApproveByEmployee::Approved)
    }

    async fn registration_count(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
        format: &str,
    ) -> Result<(i64, bool), DbError> {
        self.check()?;
        let modules = self.modules.lock().unwrap();
        let rows = self.rows.lock().unwrap();
        let of_format: Vec<_> = rows
            .iter()
            .filter(|r| modules.contains(&r.employee_id) == (format == FORMAT_MODULE))
            .collect();
        let enrolled = of_format.iter().any(|r| r.employee_id == employee_id);
        Ok((of_format.len() as i64, enrolled))
    }

    async fn update_learned(
        &self,
        _tenant_id: Uuid,
        id: Uuid,
        template: &str,
        read_updated_at: DateTime<Utc>,
    ) -> Result<bool, DbError> {
        self.learned_calls
            .lock()
            .unwrap()
            .push((id, read_updated_at));
        if self.conflict.load(Ordering::SeqCst) {
            return Ok(false);
        }
        let mut rows = self.rows.lock().unwrap();
        let row = rows
            .iter_mut()
            .find(|r| r.id == id && r.updated_at == read_updated_at)
            .unwrap();
        row.template = template.to_string();
        row.updated_at = Utc::now();
        Ok(true)
    }

    async fn upsert_device_record(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        record: &str,
        approval: DeviceApproval,
    ) -> Result<Option<DateTime<Utc>>, DbError> {
        self.check()?;
        if self.fail_device_upsert.load(Ordering::SeqCst) {
            return Err(DbError::Other("pool timed out".into()));
        }
        let approved_module = self.modules.lock().unwrap().contains(&employee_id)
            && !self.pending.lock().unwrap().contains(&employee_id)
            && self
                .rows
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.employee_id == employee_id);
        if !approved_module {
            return Ok(None);
        }
        let now = Utc::now();
        let mut devices = self.device_records.lock().unwrap();
        devices.retain(|d| !(d.employee_id == employee_id && d.device_id == device_id));
        devices.push(DeviceRecordRow {
            employee_id,
            device_id: device_id.to_string(),
            record: record.to_string(),
            updated_at: now,
        });
        self.set_device_approval(employee_id, device_id, approval);
        Ok(Some(now))
    }

    async fn replace_device_record(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        previous: &str,
        record: &str,
    ) -> Result<Option<DateTime<Utc>>, DbError> {
        let updated_at = self
            .upsert_device_record(
                tenant_id,
                employee_id,
                device_id,
                record,
                DeviceApproval::Approved,
            )
            .await?;
        if updated_at.is_some() {
            self.history.lock().unwrap().push((
                employee_id,
                device_id.to_string(),
                HISTORY_PREVIOUS,
                previous.to_string(),
            ));
        }
        Ok(updated_at)
    }

    async fn append_device_record_history(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        rows: Vec<(&'static str, String)>,
    ) -> Result<(), DbError> {
        self.check()?;
        self.check_exclusion("append_device_record_history")?;
        let mut history = self.history.lock().unwrap();
        for (kind, record) in rows {
            history.push((employee_id, device_id.to_string(), kind, record));
        }
        Ok(())
    }

    async fn list_device_record_history(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        kind: &'static str,
        limit: i64,
    ) -> Result<Vec<String>, DbError> {
        self.check()?;
        self.check_exclusion("list_device_record_history")?;
        let history = self.history.lock().unwrap();
        Ok(history
            .iter()
            .rev()
            .filter(|h| h.0 == employee_id && h.1 == device_id && h.2 == kind)
            .take(usize::try_from(limit).unwrap())
            .map(|h| h.3.clone())
            .collect())
    }

    async fn list_device_records(&self, _tenant_id: Uuid) -> Result<Vec<DeviceRecordRow>, DbError> {
        self.check()?;
        if self.fail_device_list.load(Ordering::SeqCst) {
            return Err(DbError::Other("pool timed out".into()));
        }
        Ok(self
            .device_records
            .lock()
            .unwrap()
            .iter()
            .filter(|d| self.device_approval(d) != DeviceApproval::Pending)
            .cloned()
            .collect())
    }

    async fn list_device_records_since(
        &self,
        _tenant_id: Uuid,
        since: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<DeviceRecordStateRow>, DbError> {
        self.check()?;
        let mut rows: Vec<DeviceRecordStateRow> = self
            .device_records
            .lock()
            .unwrap()
            .iter()
            .filter(|d| d.updated_at >= since)
            .map(|d| {
                let (approved, auto_approved) = self.device_approval(d).flags();
                DeviceRecordStateRow {
                    employee_id: d.employee_id,
                    device_id: d.device_id.clone(),
                    record: d.record.clone(),
                    updated_at: d.updated_at,
                    approved_at: approved.then_some(d.updated_at),
                    auto_approved,
                }
            })
            .collect();
        rows.sort_by_key(|r| r.updated_at);
        rows.truncate(limit as usize);
        Ok(rows)
    }

    async fn insert_auth_shot(
        &self,
        _tenant_id: Uuid,
        shot: &NewAuthShot,
        judgments: &[Judgment],
    ) -> Result<bool, DbError> {
        self.check_shots("insert_auth_shot")?;
        if !self
            .employees
            .lock()
            .unwrap()
            .iter()
            .any(|(id, _)| *id == shot.employee_id)
        {
            return Ok(false);
        }
        let mut shots = self.shots.lock().unwrap();
        let at = ts(shots.len() as i64);
        shots.push((shot.clone(), at));
        self.judgments
            .lock()
            .unwrap()
            .extend(judgments.iter().map(|j| (shot.id, j.clone())));
        Ok(true)
    }

    async fn list_auth_shots(
        &self,
        _tenant_id: Uuid,
        since: Option<DateTime<Utc>>,
        limit: i64,
    ) -> Result<Vec<StoredShot>, DbError> {
        self.check_shots("list_auth_shots")?;
        Ok(self
            .shots
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, at)| since.is_none_or(|s| *at >= s))
            .take(limit as usize)
            .map(|(s, at)| StoredShot {
                id: s.id,
                employee_id: s.employee_id,
                device_id: s.device_id.clone(),
                shot_encrypted: s.shot_encrypted.clone(),
                enroll_encrypted: s.enroll_encrypted.clone(),
                pick: s.pick.clone(),
                created_at: *at,
            })
            .collect())
    }

    async fn insert_judgments(
        &self,
        _tenant_id: Uuid,
        judgments: &[(Uuid, Judgment)],
    ) -> Result<(), DbError> {
        self.check_shots("insert_judgments")?;
        self.judgments.lock().unwrap().extend_from_slice(judgments);
        Ok(())
    }

    async fn list_auth_shot_status(
        &self,
        _tenant_id: Uuid,
        limit: i64,
    ) -> Result<Vec<AuthShotStatus>, DbError> {
        self.check_shots("list_auth_shot_status")?;
        let judgments = self.judgments.lock().unwrap();
        Ok(self
            .shots
            .lock()
            .unwrap()
            .iter()
            .rev()
            .take(limit as usize)
            .map(|(s, at)| AuthShotStatus {
                has_enroll_snapshot: s.enroll_encrypted.is_some(),
                judgment: latest(&judgments, s.id, "self", *at),
                judgment_top10: latest(&judgments, s.id, "top10", *at),
                id: s.id,
                employee_id: s.employee_id,
                device_id: s.device_id.clone(),
                firmware: s.firmware.clone(),
                module_result: s.module_result.clone(),
                module_slot: s.module_slot,
                module_hit: s.module_hit.clone(),
                module_score: s.module_score,
                module_thresholds: s.module_thresholds.clone(),
                module_via: s.module_via.clone(),
                module_rule: s.module_rule.clone(),
                module_fv_slot: s.module_fv_slot,
                module_fp_slot: s.module_fp_slot,
                module_fv_score: s.module_fv_score,
                pick: s.pick.clone(),
                shot_kind: s.shot_kind.to_string(),
                captured_at: s.captured_at,
                created_at: *at,
            })
            .collect())
    }

    async fn purge_auth_shots(&self) -> Result<i64, DbError> {
        self.check_shots("purge_auth_shots")?;
        Ok(0)
    }

    async fn insert_match_event(
        &self,
        tenant_id: Uuid,
        event: &NewMatchEvent,
    ) -> Result<(), DbError> {
        self.check_shots("insert_match_event")?;
        self.match_events
            .lock()
            .unwrap()
            .push((tenant_id, event.clone()));
        Ok(())
    }

    async fn mismatch_decision(
        &self,
        tenant_id: Uuid,
        source: Source,
        device_id: &str,
        anchor: DateTime<Utc>,
        _now: DateTime<Utc>,
    ) -> Result<Decision, DbError> {
        self.check_shots("mismatch_decision")?;
        // 本物は SQL (tests/sql_db.rs)。fake は保存した記録から同じ窓で数える (fake に 24 時間は過ぎない)
        let from = anchor - chrono::Duration::minutes(10);
        let events = self.match_events.lock().unwrap();
        let mut found: Vec<(DateTime<Utc>, Option<Uuid>)> = match source {
            Source::MatchEvents => events
                .iter()
                .filter(|(t, e)| {
                    *t == tenant_id && e.device_id == device_id && e.result == "NOMATCH"
                })
                .map(|(_, e)| (e.captured_at, e.expected_employee_id))
                .collect(),
            Source::AuthShots => self
                .shots
                .lock()
                .unwrap()
                .iter()
                .filter(|(s, _)| s.device_id == device_id && s.module_result == "NOMATCH")
                .map(|(s, _)| (s.captured_at, Some(s.employee_id)))
                .collect(),
        };
        found.retain(|(at, _)| *at >= from && *at <= anchor);
        found.sort();
        let sends_events = events.iter().any(|(_, e)| e.device_id == device_id);
        let emails = self.recipients.lock().unwrap().clone();
        if found.len() < 2 || (source == Source::AuthShots && sends_events) || emails.is_empty() {
            return Ok(Decision::Quiet);
        }
        let hits = found
            .into_iter()
            .map(|(at, id)| Hit {
                at,
                name: id.map(|id| self.name_of(id)).filter(|n| !n.is_empty()),
            })
            .collect();
        Ok(Decision::Send { hits, emails })
    }

    async fn enroll_report_context(
        &self,
        _tenant_id: Uuid,
        ids: &[Uuid],
    ) -> Result<crate::enroll_report::Context, DbError> {
        self.check_shots("enroll_report_context")?;
        let names = self
            .employees
            .lock()
            .unwrap()
            .iter()
            .filter(|(id, _)| ids.contains(id))
            .cloned()
            .collect();
        Ok(crate::enroll_report::Context {
            names,
            emails: self.recipients.lock().unwrap().clone(),
        })
    }

    async fn insert_study_check_event(
        &self,
        tenant_id: Uuid,
        event: &NewStudyCheckEvent,
    ) -> Result<(), DbError> {
        self.check_shots("insert_study_check_event")?;
        self.study_events
            .lock()
            .unwrap()
            .push((tenant_id, event.clone()));
        Ok(())
    }

    async fn purge_match_events(&self) -> Result<i64, DbError> {
        self.check_shots("purge_match_events")?;
        Ok(0)
    }

    async fn report_tenants(&self) -> Result<Vec<Uuid>, DbError> {
        self.check_report("tenants")?;
        Ok(self.report_tenants.lock().unwrap().clone())
    }

    async fn report_facts(
        &self,
        tenant_id: Uuid,
        _from: DateTime<Utc>,
        _to: DateTime<Utc>,
    ) -> Result<crate::report::Facts, DbError> {
        // 失敗させるのは材料の名前 (テナント一覧は別)
        self.check_report("facts")?;
        let facts = self.report_facts.lock().unwrap();
        Ok(facts
            .iter()
            .find(|(t, _)| *t == tenant_id)
            .map(|(_, f)| f.clone())
            .unwrap_or_default())
    }

    async fn claim_collision_notice(
        &self,
        _tenant_id: Uuid,
        enrolling_employee_id: Uuid,
        colliding_employee_id: Uuid,
        device_id: &str,
        enrolling_capture: Option<&str>,
    ) -> Result<CollisionNotice, DbError> {
        self.check_exclusion("claim_collision_notice")?;
        let (a, b) = (
            self.name_of(enrolling_employee_id),
            self.name_of(colliding_employee_id),
        );
        if a.is_empty() || b.is_empty() {
            return Ok(CollisionNotice::UnknownEmployee);
        }
        let emails = self.recipients.lock().unwrap().clone();
        if emails.is_empty() {
            return Ok(CollisionNotice::NoRecipients);
        }
        let key = (
            enrolling_employee_id,
            colliding_employee_id,
            device_id.to_owned(),
        );
        let mut notices = self.collision_notices.lock().unwrap();
        let throttled = notices.contains(&key);
        if !throttled {
            notices.push(key.clone());
        }
        // 通知の行がある (送る・間引き) ときは、撮った 1 本を最新に差し替える
        if let Some(capture) = enrolling_capture {
            let mut captures = self.captures.lock().unwrap();
            captures.retain(|(k, _)| *k != key);
            captures.push((key, capture.to_owned()));
        }
        if throttled {
            return Ok(CollisionNotice::Throttled);
        }
        Ok(CollisionNotice::Send {
            enrolling_name: a,
            colliding_name: b,
            emails,
        })
    }

    async fn upsert_device_exclusion(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        excluded_by_user_id: Uuid,
        reason: Option<&str>,
    ) -> Result<Option<(Uuid, DateTime<Utc>)>, DbError> {
        self.check_exclusion("upsert_device_exclusion")?;
        let name = self.name_of(employee_id);
        if name.is_empty() {
            return Ok(None);
        }
        let mut exclusions = self.exclusions.lock().unwrap();
        let id = exclusions
            .iter()
            .find(|x| x.employee_id == employee_id && x.device_id == device_id)
            .map_or_else(Uuid::new_v4, |x| x.id);
        exclusions.retain(|x| x.id != id);
        let excluded_at = Utc::now();
        exclusions.push(DeviceExclusionItem {
            id,
            employee_id,
            name,
            device_id: device_id.to_owned(),
            excluded_at,
            excluded_by_user_id: Some(excluded_by_user_id),
            reason: reason.map(str::to_owned),
        });
        Ok(Some((id, excluded_at)))
    }

    async fn list_device_exclusions(
        &self,
        _tenant_id: Uuid,
    ) -> Result<Vec<DeviceExclusionItem>, DbError> {
        self.check_exclusion("list_device_exclusions")?;
        Ok(self.exclusions.lock().unwrap().clone())
    }

    async fn delete_device_exclusion(&self, _tenant_id: Uuid, id: Uuid) -> Result<bool, DbError> {
        self.check_exclusion("delete_device_exclusion")?;
        let mut exclusions = self.exclusions.lock().unwrap();
        let before = exclusions.len();
        exclusions.retain(|x| x.id != id);
        Ok(exclusions.len() < before)
    }

    async fn excluded_on_device(
        &self,
        _tenant_id: Uuid,
        device_id: &str,
    ) -> Result<Vec<Uuid>, DbError> {
        self.check_exclusion("excluded_on_device")?;
        Ok(self
            .exclusions
            .lock()
            .unwrap()
            .iter()
            .filter(|x| x.device_id == device_id)
            .map(|x| x.employee_id)
            .collect())
    }

    async fn insert_biometric_consent(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
        consent_version: &str,
        device_id: Option<&str>,
    ) -> Result<bool, DbError> {
        self.check()?;
        self.check_exclusion("insert_biometric_consent")?;
        if !self
            .employees
            .lock()
            .unwrap()
            .iter()
            .any(|(id, _)| *id == employee_id)
        {
            return Ok(false);
        }
        self.consents.lock().unwrap().push((
            employee_id,
            consent_version.to_string(),
            device_id.map(str::to_owned),
        ));
        Ok(true)
    }

    async fn list_biometric_consents(
        &self,
        _tenant_id: Uuid,
        employee_id: Option<Uuid>,
        limit: i64,
    ) -> Result<Vec<BiometricConsentItem>, DbError> {
        self.check_exclusion("list_biometric_consents")?;
        let consents = self.consents.lock().unwrap();
        // 足した順に持っているので、逆に並べて新しい順にする
        Ok(consents
            .iter()
            .enumerate()
            .rev()
            .filter(|(_, (e, _, _))| employee_id.is_none_or(|id| id == *e))
            .take(limit as usize)
            .map(|(i, (e, version, device))| BiometricConsentItem {
                id: Uuid::from_u128(i as u128 + 1),
                employee_id: *e,
                code: None,
                name: self.name_of(*e),
                consent_version: version.clone(),
                agreed_at: DateTime::<Utc>::from_timestamp(i as i64, 0).unwrap(),
                device_id: device.clone(),
            })
            .collect())
    }

    async fn insert_consent_exclusion(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
        excluded_by: Uuid,
    ) -> Result<bool, DbError> {
        self.check_exclusion("insert_consent_exclusion")?;
        if !self
            .employees
            .lock()
            .unwrap()
            .iter()
            .any(|(id, _)| *id == employee_id)
        {
            return Ok(false);
        }
        let mut exclusions = self.consent_exclusions.lock().unwrap();
        if !exclusions.iter().any(|(e, _)| *e == employee_id) {
            exclusions.push((employee_id, excluded_by));
        }
        Ok(true)
    }

    async fn list_consent_exclusions(
        &self,
        _tenant_id: Uuid,
    ) -> Result<Vec<ConsentExclusionItem>, DbError> {
        self.check_exclusion("list_consent_exclusions")?;
        // 外した順に持っているので、逆に並べて新しい順にする
        Ok(self
            .consent_exclusions
            .lock()
            .unwrap()
            .iter()
            .enumerate()
            .rev()
            .map(|(i, (e, _))| ConsentExclusionItem {
                employee_id: *e,
                excluded_at: DateTime::<Utc>::from_timestamp(i as i64, 0).unwrap(),
            })
            .collect())
    }

    async fn delete_consent_exclusion(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<bool, DbError> {
        self.check_exclusion("delete_consent_exclusion")?;
        let mut exclusions = self.consent_exclusions.lock().unwrap();
        let before = exclusions.len();
        exclusions.retain(|(e, _)| *e != employee_id);
        Ok(exclusions.len() != before)
    }

    async fn clear_device_exclusion(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
    ) -> Result<(), DbError> {
        self.check_exclusion("clear_device_exclusion")?;
        self.exclusions
            .lock()
            .unwrap()
            .retain(|x| !(x.employee_id == employee_id && x.device_id == device_id));
        Ok(())
    }

    async fn enrolling_capture(
        &self,
        _tenant_id: Uuid,
        enrolling_employee_id: Uuid,
        colliding_employee_id: Uuid,
        device_id: &str,
    ) -> Result<Option<String>, DbError> {
        self.check_exclusion("enrolling_capture")?;
        let captures = self.captures.lock().unwrap();
        let mut found: Vec<&(CaptureKey, String)> = captures
            .iter()
            .filter(|((a, b, _), _)| *a == enrolling_employee_id && *b == colliding_employee_id)
            .collect();
        // その端末の行を先に
        found.sort_by_key(|((_, _, d), _)| d != device_id);
        Ok(found.first().map(|(_, c)| c.clone()))
    }

    async fn base_record(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Option<BaseRecord>, DbError> {
        self.check_exclusion("base_record")?;
        let approved_module = !self.pending.lock().unwrap().contains(&employee_id)
            && self.modules.lock().unwrap().contains(&employee_id);
        let rows = self.rows.lock().unwrap();
        let row = rows.iter().find(|r| r.employee_id == employee_id);
        let trims = self.base_trims.lock().unwrap();
        let trim = trims.iter().find(|(e, _, _)| *e == employee_id);
        Ok(row.filter(|_| approved_module).map(|r| BaseRecord {
            template: r.template.clone(),
            updated_at: r.updated_at,
            original_record: trim.map(|(_, o, _)| o.clone()),
            trim: trim.map(|(_, _, t)| t.clone()),
        }))
    }

    async fn base_trim(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
        expected_updated_at: DateTime<Utc>,
        trimmed_record: &str,
        removed_indexes: &[i32],
        trimmed_by_user_id: Uuid,
    ) -> Result<Option<(DateTime<Utc>, DateTime<Utc>)>, DbError> {
        self.check_exclusion("base_trim")?;
        if self.conflict.load(Ordering::SeqCst) {
            return Ok(None);
        }
        let mut rows = self.rows.lock().unwrap();
        let Some(row) = rows
            .iter_mut()
            .find(|r| r.employee_id == employee_id && r.updated_at == expected_updated_at)
        else {
            return Ok(None);
        };
        let now = Utc::now();
        let mut trims = self.base_trims.lock().unwrap();
        // 退避するのは最初の元の記録だけ (二重に抜いても、元は上書きしない)
        let original = trims
            .iter()
            .find(|(e, _, _)| *e == employee_id)
            .map_or_else(|| row.template.clone(), |(_, o, _)| o.clone());
        trims.retain(|(e, _, _)| *e != employee_id);
        trims.push((
            employee_id,
            original,
            BaseTrimInfo {
                removed_indexes: removed_indexes.to_vec(),
                trimmed_at: now,
                trimmed_by_user_id: Some(trimmed_by_user_id),
            },
        ));
        row.template = trimmed_record.to_owned();
        row.updated_at = now;
        Ok(Some((now, now)))
    }

    async fn base_trim_revert(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Option<DateTime<Utc>>, DbError> {
        self.check_exclusion("base_trim_revert")?;
        let mut trims = self.base_trims.lock().unwrap();
        let Some(at) = trims.iter().position(|(e, _, _)| *e == employee_id) else {
            return Ok(None);
        };
        let (_, original, _) = trims.remove(at);
        let now = Utc::now();
        let mut rows = self.rows.lock().unwrap();
        let row = rows
            .iter_mut()
            .find(|r| r.employee_id == employee_id)
            .unwrap();
        row.template = original;
        row.updated_at = now;
        Ok(Some(now))
    }

    async fn create_record_trim(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        removed_indexes: &[i32],
        trimmed_record: &str,
        created_by_user_id: Uuid,
    ) -> Result<Option<RecordTrimRow>, DbError> {
        self.check_exclusion("create_record_trim")?;
        if self.name_of(employee_id).is_empty() {
            return Ok(None);
        }
        let row = RecordTrimRow {
            id: Uuid::new_v4(),
            employee_id,
            device_id: device_id.to_owned(),
            removed_indexes: removed_indexes.to_vec(),
            trimmed_record: trimmed_record.to_owned(),
            created_at: Utc::now(),
            created_by_user_id: Some(created_by_user_id),
        };
        let mut trims = self.trims.lock().unwrap();
        trims.retain(|t| !(t.employee_id == employee_id && t.device_id == device_id));
        trims.push(row.clone());
        Ok(Some(row))
    }

    async fn revert_record_trim(&self, _tenant_id: Uuid, id: Uuid) -> Result<bool, DbError> {
        self.check_exclusion("revert_record_trim")?;
        let mut trims = self.trims.lock().unwrap();
        let before = trims.len();
        trims.retain(|t| t.id != id);
        Ok(trims.len() < before)
    }

    async fn revert_active_record_trim(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
    ) -> Result<(), DbError> {
        self.check_exclusion("revert_active_record_trim")?;
        self.trims
            .lock()
            .unwrap()
            .retain(|t| !(t.employee_id == employee_id && t.device_id == device_id));
        Ok(())
    }

    async fn record_trims_on_device(
        &self,
        _tenant_id: Uuid,
        device_id: &str,
    ) -> Result<Vec<RecordTrimRow>, DbError> {
        self.check_exclusion("record_trims_on_device")?;
        Ok(self
            .trims
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.device_id == device_id)
            .cloned()
            .collect())
    }

    async fn record_trims_of_tenant(
        &self,
        _tenant_id: Uuid,
    ) -> Result<Vec<RecordTrimRow>, DbError> {
        self.check_exclusion("record_trims_of_tenant")?;
        Ok(self.trims.lock().unwrap().clone())
    }

    async fn record_trims_of_employee(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Vec<RecordTrimRow>, DbError> {
        self.check_exclusion("record_trims_of_employee")?;
        Ok(self
            .trims
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.employee_id == employee_id)
            .cloned()
            .collect())
    }

    async fn upsert_sync_report(
        &self,
        _tenant_id: Uuid,
        report: &NewSyncReport,
    ) -> Result<bool, DbError> {
        self.check_exclusion("upsert_sync_report")?;
        if self.name_of(report.employee_id).is_empty() {
            return Ok(false);
        }
        let mut rows = self.sync_reports.lock().unwrap();
        rows.retain(|(e, r)| !(*e == report.employee_id && r.device_id == report.device_id));
        rows.push((
            report.employee_id,
            SyncReportRow {
                device_id: report.device_id.clone(),
                slot: report.slot,
                record_hash: report.record_hash.clone(),
                record_updated_at: report.record_updated_at,
                written_at: report.written_at,
                reported_at: ts(9000),
            },
        ));
        Ok(true)
    }

    async fn sync_reports_of_employee(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Vec<SyncReportRow>, DbError> {
        self.check_exclusion("sync_reports_of_employee")?;
        let mut rows: Vec<SyncReportRow> = self
            .sync_reports
            .lock()
            .unwrap()
            .iter()
            .filter(|(e, _)| *e == employee_id)
            .map(|(_, r)| r.clone())
            .collect();
        rows.sort_by(|a, b| a.device_id.cmp(&b.device_id));
        Ok(rows)
    }

    async fn list_record_trims(&self, _tenant_id: Uuid) -> Result<Vec<RecordTrimItem>, DbError> {
        self.check_exclusion("list_record_trims")?;
        Ok(self
            .trims
            .lock()
            .unwrap()
            .iter()
            .rev()
            .map(|t| RecordTrimItem {
                id: t.id,
                employee_id: t.employee_id,
                name: self.name_of(t.employee_id),
                device_id: t.device_id.clone(),
                removed_indexes: t.removed_indexes.clone(),
                created_at: t.created_at,
                created_by_user_id: t.created_by_user_id,
            })
            .collect())
    }

    async fn delete(&self, _tenant_id: Uuid, employee_id: Uuid) -> Result<bool, DbError> {
        self.check()?;
        self.device_records
            .lock()
            .unwrap()
            .retain(|d| d.employee_id != employee_id);
        let mut rows = self.rows.lock().unwrap();
        let before = rows.len();
        rows.retain(|r| r.employee_id != employee_id);
        Ok(rows.len() < before)
    }
}

/// 撮影 `shot_id` の `method` の最新の判定 (fake の保存時刻つき)。
fn latest(
    judgments: &[(Uuid, Judgment)],
    shot_id: Uuid,
    method: &str,
    at: DateTime<Utc>,
) -> Option<StoredJudgment> {
    judgments
        .iter()
        .rfind(|(id, j)| *id == shot_id && j.method == method)
        .map(|(_, j)| StoredJudgment {
            judgment: j.clone(),
            created_at: at,
        })
}

/// 撮影の暗号化に使うテストの鍵 (本物の鍵ではない)。
const TEST_KEY: &str = "test-encryption-key";

/// 承認する管理者の user_id (`call_as(Some("admin"), ..)` が付ける)。
const ADMIN_ID: Uuid = Uuid::from_u128(0xAD);

/// 端末の鍵 (`AuthUser` を持たない) として叩く。
async fn call(repo: &Arc<FakeRepo>, method: &str, uri: &str, body: Value) -> (StatusCode, Value) {
    call_as(repo, None, method, uri, body).await
}

/// `role` が `Some` なら、tenant_header が `X-User-*` から復元する `AuthUser` を付けて叩く。
async fn call_as(
    repo: &Arc<FakeRepo>,
    role: Option<&str>,
    method: &str,
    uri: &str,
    body: Value,
) -> (StatusCode, Value) {
    call_full(repo, role, &[], method, uri, body).await
}

/// `call_as` に、追加のリクエストヘッダ (`X-Device-Id` など) を付けられるようにしたもの。
async fn call_full(
    repo: &Arc<FakeRepo>,
    role: Option<&str>,
    extra_headers: &[(&str, &[u8])],
    method: &str,
    uri: &str,
    body: Value,
) -> (StatusCode, Value) {
    let state = VeinState {
        templates: repo.clone(),
        auth_shot_key: (!repo.no_key.load(Ordering::SeqCst)).then(|| TEST_KEY.to_string()),
        mailer: repo.mailer.lock().unwrap().clone(),
        labels: repo.labels.lock().unwrap().clone(),
    };
    let mut app = tenant_router()
        .with_state(state)
        .layer(Extension(TenantId(Uuid::nil())));
    if let Some(role) = role {
        app = app.layer(Extension(AuthUser {
            user_id: ADMIN_ID,
            email: "admin@example.com".to_string(),
            name: String::new(),
            tenant_id: Uuid::nil(),
            tenant_slug: None,
            role: role.to_string(),
        }));
    }
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    for (k, v) in extra_headers {
        req = req.header(*k, *v);
    }
    let req = req.body(Body::from(body.to_string())).unwrap();
    let res = app.oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

fn hex(seed: u64) -> String {
    synth::hex(&synth::chara(seed))
}

/// 乗務員を作って種 `seed` の指を登録する (承認待ちのまま)。`updated_at` も返す。
async fn enroll_pending(repo: &Arc<FakeRepo>, name: &str, seed: u64) -> (Uuid, Value) {
    let id = repo.add_employee(name);
    let body = json!({ "consent_version": CONSENT, "charas": [hex(seed), hex(seed)] });
    let (status, v) = call(repo, "PUT", &format!("/vein/templates/{id}"), body).await;
    assert_eq!(status, StatusCode::OK);
    (id, v["updated_at"].clone())
}

/// 管理者として承認する。
async fn approve(repo: &Arc<FakeRepo>, id: Uuid, updated_at: &Value) -> StatusCode {
    let uri = format!("/vein/templates/{id}/approve");
    let body = json!({ "updated_at": updated_at });
    call_as(repo, Some("admin"), "POST", &uri, body).await.0
}

/// 乗務員を作って種 `seed` の指を登録し、管理者が承認する (照合に載る)。
async fn enroll(repo: &Arc<FakeRepo>, name: &str, seed: u64) -> Uuid {
    let (id, updated_at) = enroll_pending(repo, name, seed).await;
    assert_eq!(approve(repo, id, &updated_at).await, StatusCode::NO_CONTENT);
    id
}

#[tokio::test]
async fn put_enrolls_a_template_that_reads_back() {
    let repo = Arc::new(FakeRepo::default());
    let id = repo.add_employee("山田");
    let body = json!({ "consent_version": CONSENT, "charas": [hex(1), hex(1)] });
    let (status, v) = call(&repo, "PUT", &format!("/vein/templates/{id}"), body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["employee_id"], id.to_string());
    assert!(v["updated_at"].is_string());
    let mut lib = vein_match_search::Library::new(2).unwrap();
    assert_eq!(lib.import_temp_b64(1, &repo.template_of(id)), 0);
}

#[tokio::test]
async fn put_rejects_unsupported_charas_with_422() {
    let repo = Arc::new(FakeRepo::default());
    let id = repo.add_employee("山田");
    let uri = format!("/vein/templates/{id}");
    for (chara, code) in [
        ("9911AABB", "unsupported_chara_format"),
        ("", "unsupported_chara_format"),
        ("BDBD0", "invalid_chara_hex"),
    ] {
        let (status, v) = call(
            &repo,
            "PUT",
            &uri,
            json!({ "consent_version": CONSENT, "charas": [hex(1), chara] }),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{chara:?}");
        assert_eq!(v["error"], code);
    }
    let (status, v) = call(
        &repo,
        "PUT",
        &uri,
        json!({ "consent_version": CONSENT, "charas": [] }),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["error"], "invalid_chara_count");
    assert!(repo.rows.lock().unwrap().is_empty());
}

#[tokio::test]
async fn put_unknown_employee_is_404_and_db_error_is_500() {
    let repo = Arc::new(FakeRepo::default());
    let body = json!({ "consent_version": CONSENT, "charas": [hex(1)] });
    let uri = format!("/vein/templates/{}", Uuid::new_v4());
    let (status, v) = call(&repo, "PUT", &uri, body.clone()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(v["error"], "employee_not_found");
    // 同意の記録は社員の居ることを先に確かめるので、upsert の失敗は居る社員で見る
    let known = format!("/vein/templates/{}", repo.add_employee("山田"));
    repo.fail_upsert.store(true, Ordering::SeqCst);
    let (status, _) = call(&repo, "PUT", &known, body.clone()).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    repo.fail.store(true, Ordering::SeqCst);
    let (status, _) = call(&repo, "PUT", &uri, body).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn identify_with_no_templates_returns_null() {
    let repo = Arc::new(FakeRepo::default());
    let (status, v) = call(&repo, "POST", "/vein/identify", json!({ "chara": hex(1) })).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v, json!({ "employee_id": null }));
}

#[tokio::test]
async fn identify_hits_returns_name_and_writes_back_learned_template() {
    let repo = Arc::new(FakeRepo::default());
    let id = enroll(&repo, "山田", 1).await;
    let before = repo.rows.lock().unwrap()[0].clone();
    let (status, v) = call(&repo, "POST", "/vein/identify", json!({ "chara": hex(1) })).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v, json!({ "employee_id": id, "name": "山田" }));
    // 読んだ updated_at を条件に書き戻し、テンプレートが学習後のものに変わる
    assert_eq!(
        *repo.learned_calls.lock().unwrap(),
        vec![(before.id, before.updated_at)]
    );
    assert_ne!(repo.template_of(id), before.template);
}

#[tokio::test]
async fn identify_picks_the_right_one_of_two_and_misses_unknown() {
    let repo = Arc::new(FakeRepo::default());
    enroll(&repo, "山田", 1).await;
    let suzuki = enroll(&repo, "鈴木", 2).await;
    let (_, v) = call(&repo, "POST", "/vein/identify", json!({ "chara": hex(2) })).await;
    assert_eq!(v, json!({ "employee_id": suzuki, "name": "鈴木" }));
    let (status, v) = call(&repo, "POST", "/vein/identify", json!({ "chara": hex(3) })).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v, json!({ "employee_id": null }));
}

#[tokio::test]
async fn identify_discards_learned_template_on_conflict() {
    let repo = Arc::new(FakeRepo::default());
    let id = enroll(&repo, "山田", 1).await;
    let before = repo.template_of(id);
    repo.conflict.store(true, Ordering::SeqCst);
    let (status, v) = call(&repo, "POST", "/vein/identify", json!({ "chara": hex(1) })).await;
    // 照合の結果は返し、学習後のテンプレートは捨てる
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["employee_id"], id.to_string());
    assert_eq!(repo.learned_calls.lock().unwrap().len(), 1);
    assert_eq!(repo.template_of(id), before);
}

#[tokio::test]
async fn identify_skips_unreadable_rows() {
    let repo = Arc::new(FakeRepo::default());
    let broken = enroll(&repo, "壊れ", 5).await;
    repo.rows.lock().unwrap()[0].template = "not-a-template".to_string();
    let id = enroll(&repo, "山田", 1).await;
    let (_, v) = call(&repo, "POST", "/vein/identify", json!({ "chara": hex(1) })).await;
    assert_eq!(v["employee_id"], id.to_string());
    assert_ne!(v["employee_id"], broken.to_string());
}

#[tokio::test]
async fn identify_rejects_bad_chara_and_over_500_and_db_error() {
    let repo = Arc::new(FakeRepo::default());
    let (status, v) = call(&repo, "POST", "/vein/identify", json!({ "chara": "ABCD" })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["error"], "unsupported_chara_format");
    assert!(v["message"].as_str().unwrap().contains("未対応の形式"));

    let id = enroll(&repo, "山田", 1).await;
    let row = repo.rows.lock().unwrap()[0].clone();
    *repo.rows.lock().unwrap() = vec![row; MAX_TEMPLATES + 1];
    let (status, v) = call(&repo, "POST", "/vein/identify", json!({ "chara": hex(1) })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["error"], "too_many_templates");
    assert!(v["message"].as_str().unwrap().contains("501"));
    assert!(!id.is_nil());

    repo.fail.store(true, Ordering::SeqCst);
    let (status, _) = call(&repo, "POST", "/vein/identify", json!({ "chara": hex(1) })).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn get_lists_templates_with_logic_version() {
    let repo = Arc::new(FakeRepo::default());
    let id = enroll(&repo, "山田", 1).await;
    let (status, v) = call(&repo, "GET", "/vein/templates", Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["logic_version"], vein_match_search::VERSION);
    assert_eq!(v["templates"][0]["employee_id"], id.to_string());
    assert_eq!(v["templates"][0]["template"], repo.template_of(id));
    assert!(v["templates"][0]["updated_at"].is_string());
    assert!(v["templates"][0].get("name").is_none());
    repo.fail.store(true, Ordering::SeqCst);
    let (status, _) = call(&repo, "GET", "/vein/templates", Value::Null).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn delete_removes_then_404_and_db_error_is_500() {
    let repo = Arc::new(FakeRepo::default());
    let id = enroll(&repo, "山田", 1).await;
    let uri = format!("/vein/templates/{id}");
    let admin = Some("admin");
    let (status, _) = call_as(&repo, admin, "DELETE", &uri, Value::Null).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, v) = call_as(&repo, admin, "DELETE", &uri, Value::Null).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(v["error"], "vein_template_not_found");
    repo.fail.store(true, Ordering::SeqCst);
    let (status, _) = call_as(&repo, admin, "DELETE", &uri, Value::Null).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn delete_is_admin_only() {
    let repo = Arc::new(FakeRepo::default());
    let id = enroll(&repo, "山田", 1).await;
    let uri = format!("/vein/templates/{id}");
    // AuthUser が無い (端末の鍵) / admin 以外の role は 403 で、消えない
    for role in [None, Some("user"), Some("Admin"), Some("")] {
        let (status, v) = call_as(&repo, role, "DELETE", &uri, Value::Null).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{role:?}");
        assert_eq!(v["error"], "forbidden");
    }
    let (_, v) = call(&repo, "POST", "/vein/identify", json!({ "chara": hex(1) })).await;
    assert_eq!(v, json!({ "employee_id": id, "name": "山田" }));
}

/// 登録済みを `n` 人ぶん (テンプレートの中身は PUT の判定に関係しないので空) 並べる。
fn fill_rows(repo: &FakeRepo, n: usize) {
    let mut rows = repo.rows.lock().unwrap();
    for _ in 0..n {
        rows.push(VeinTemplateRow {
            id: Uuid::new_v4(),
            employee_id: Uuid::new_v4(),
            name: "既存".to_string(),
            template: String::new(),
            updated_at: Utc::now(),
            registered_device_id: None,
        });
    }
}

#[tokio::test]
async fn put_new_employee_at_500_is_rejected_but_overwrite_passes() {
    let repo = Arc::new(FakeRepo::default());
    let body = json!({ "consent_version": CONSENT, "charas": [hex(1)] });

    // 499 人 + 新規 → 500 人目は通る
    fill_rows(&repo, MAX_TEMPLATES - 1);
    let id500 = repo.add_employee("500 人目");
    let (status, _) = call(
        &repo,
        "PUT",
        &format!("/vein/templates/{id500}"),
        body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(repo.rows.lock().unwrap().len(), MAX_TEMPLATES);

    // 500 人 + 新規 → 422 (全員の照合を止めないよう、ここで断る)
    let id501 = repo.add_employee("501 人目");
    let (status, v) = call(
        &repo,
        "PUT",
        &format!("/vein/templates/{id501}"),
        body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["error"], "too_many_templates");
    assert!(v["message"].as_str().unwrap().contains("500"));
    assert_eq!(repo.rows.lock().unwrap().len(), MAX_TEMPLATES);

    // 500 人 + 既存の上書き → 人数が増えないので通る
    let (status, _) = call(&repo, "PUT", &format!("/vein/templates/{id500}"), body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(repo.rows.lock().unwrap().len(), MAX_TEMPLATES);
}

#[tokio::test]
async fn put_is_pending_until_an_admin_approves() {
    let repo = Arc::new(FakeRepo::default());
    let (id, updated_at) = enroll_pending(&repo, "山田", 1).await;

    // 承認待ちは照合にも GET にも出ない
    let (_, v) = call(&repo, "POST", "/vein/identify", json!({ "chara": hex(1) })).await;
    assert_eq!(v, json!({ "employee_id": null }));
    let (_, v) = call(&repo, "GET", "/vein/templates", Value::Null).await;
    assert_eq!(v["templates"], json!([]));

    // 管理者の一覧には出る (テンプレートは返さない)
    let (status, v) = call_as(
        &repo,
        Some("admin"),
        "GET",
        "/vein/templates/pending",
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v, json!([{ "employee_id": id, "updated_at": updated_at }]));

    // 承認すると照合にも GET にも出て、一覧から消え、承認した管理者が残る
    assert_eq!(
        approve(&repo, id, &updated_at).await,
        StatusCode::NO_CONTENT
    );
    let (_, v) = call(&repo, "POST", "/vein/identify", json!({ "chara": hex(1) })).await;
    assert_eq!(v, json!({ "employee_id": id, "name": "山田" }));
    let (_, v) = call(&repo, "GET", "/vein/templates", Value::Null).await;
    assert_eq!(v["templates"][0]["employee_id"], id.to_string());
    let (_, v) = call_as(
        &repo,
        Some("admin"),
        "GET",
        "/vein/templates/pending",
        Value::Null,
    )
    .await;
    assert_eq!(v, json!([]));
    assert_eq!(*repo.approved_by.lock().unwrap(), vec![ADMIN_ID]);
}

#[tokio::test]
async fn re_registering_returns_to_pending() {
    let repo = Arc::new(FakeRepo::default());
    let id = enroll(&repo, "山田", 1).await;
    // 承認済みの乗務員の上書きも承認待ちに戻り、照合から外れる
    let body = json!({ "consent_version": CONSENT, "charas": [hex(2), hex(2)] });
    let (status, v) = call(&repo, "PUT", &format!("/vein/templates/{id}"), body).await;
    assert_eq!(status, StatusCode::OK);
    let (_, found) = call(&repo, "POST", "/vein/identify", json!({ "chara": hex(2) })).await;
    assert_eq!(found, json!({ "employee_id": null }));
    let (_, pending) = call_as(
        &repo,
        Some("admin"),
        "GET",
        "/vein/templates/pending",
        Value::Null,
    )
    .await;
    assert_eq!(
        pending,
        json!([{ "employee_id": id, "updated_at": v["updated_at"] }])
    );
}

#[tokio::test]
async fn approve_conflicts_on_stale_version_or_already_approved() {
    let repo = Arc::new(FakeRepo::default());
    let (id, first) = enroll_pending(&repo, "山田", 1).await;

    // 登録し直された後に、古い updated_at で承認しようとすると 409 (別の指を承認しない)
    let body = json!({ "consent_version": CONSENT, "charas": [hex(2), hex(2)] });
    let (_, v) = call(&repo, "PUT", &format!("/vein/templates/{id}"), body).await;
    assert_eq!(approve(&repo, id, &first).await, StatusCode::CONFLICT);
    assert_eq!(
        approve(&repo, id, &v["updated_at"]).await,
        StatusCode::NO_CONTENT
    );

    // 承認済みの再承認と、登録の無い乗務員は 409
    assert_eq!(
        approve(&repo, id, &v["updated_at"]).await,
        StatusCode::CONFLICT
    );
    let none = Uuid::new_v4();
    assert_eq!(
        approve(&repo, none, &v["updated_at"]).await,
        StatusCode::CONFLICT
    );
    let uri = format!("/vein/templates/{id}/approve");
    let (_, e) = call_as(
        &repo,
        Some("admin"),
        "POST",
        &uri,
        json!({ "updated_at": v["updated_at"] }),
    )
    .await;
    assert_eq!(e["error"], "approve_conflict");
}

#[tokio::test]
async fn pending_and_approve_are_admin_only() {
    let repo = Arc::new(FakeRepo::default());
    let (id, updated_at) = enroll_pending(&repo, "山田", 1).await;
    let approve_uri = format!("/vein/templates/{id}/approve");
    let body = json!({ "updated_at": updated_at });
    // AuthUser が無い (端末の鍵) / admin 以外の role は 403
    for role in [None, Some("user"), Some("Admin"), Some("")] {
        let (status, v) = call_as(&repo, role, "GET", "/vein/templates/pending", Value::Null).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{role:?}");
        assert_eq!(v["error"], "forbidden");
        let (status, _) = call_as(&repo, role, "POST", &approve_uri, body.clone()).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{role:?}");
    }
    // 403 では承認されない
    let (_, v) = call(&repo, "GET", "/vein/templates", Value::Null).await;
    assert_eq!(v["templates"], json!([]));
    assert!(repo.approved_by.lock().unwrap().is_empty());
}

/// 管理者として `GET /vein/templates/{which}` (pending / approved) を叩く。
async fn list_as_admin(repo: &Arc<FakeRepo>, which: &str) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{which}");
    call_as(repo, Some("admin"), "GET", &uri, Value::Null).await
}

#[tokio::test]
async fn approved_lists_only_approved_without_templates() {
    let repo = Arc::new(FakeRepo::default());
    let (pending_id, pending_at) = enroll_pending(&repo, "山田", 1).await;
    let (approved_id, approved_at) = enroll_pending(&repo, "鈴木", 2).await;
    assert_eq!(
        approve(&repo, approved_id, &approved_at).await,
        StatusCode::NO_CONTENT
    );

    // 承認済みだけが、employee_id と updated_at の 2 つだけで出る (テンプレートは返さない)
    let (status, v) = list_as_admin(&repo, "approved").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        v,
        json!([{ "employee_id": approved_id, "updated_at": approved_at }])
    );
    // pending は今までどおり承認待ちだけ
    let (status, v) = list_as_admin(&repo, "pending").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        v,
        json!([{ "employee_id": pending_id, "updated_at": pending_at }])
    );

    // 承認済みを消すと一覧から消える
    let uri = format!("/vein/templates/{approved_id}");
    let (status, _) = call_as(&repo, Some("admin"), "DELETE", &uri, Value::Null).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(list_as_admin(&repo, "approved").await.1, json!([]));
}

#[tokio::test]
async fn approved_is_admin_only_and_db_error_is_500() {
    let repo = Arc::new(FakeRepo::default());
    let id = enroll(&repo, "山田", 1).await;
    for role in [None, Some("user"), Some("Admin"), Some("")] {
        let (status, v) =
            call_as(&repo, role, "GET", "/vein/templates/approved", Value::Null).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{role:?}");
        assert_eq!(v["error"], "forbidden");
    }
    assert_eq!(
        list_as_admin(&repo, "approved").await.1[0]["employee_id"],
        id.to_string()
    );
    repo.fail.store(true, Ordering::SeqCst);
    let (status, _) = list_as_admin(&repo, "approved").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn pending_and_approve_db_error_is_500() {
    let repo = Arc::new(FakeRepo::default());
    let (id, updated_at) = enroll_pending(&repo, "山田", 1).await;
    repo.fail.store(true, Ordering::SeqCst);
    let (status, _) = call_as(
        &repo,
        Some("admin"),
        "GET",
        "/vein/templates/pending",
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        approve(&repo, id, &updated_at).await,
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

/// 長さ `n` バイトの記録 (中身は何でもよい) の base64。
fn record(n: usize) -> String {
    STANDARD.encode(vec![0xA5u8; n])
}

/// `PUT /vein/templates/{id}/module` を端末の鍵で叩く。
async fn put_module(repo: &Arc<FakeRepo>, id: Uuid, record: &str) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{id}/module");
    call(
        repo,
        "PUT",
        &uri,
        json!({ "record": record, "consent_version": CONSENT }),
    )
    .await
}

#[tokio::test]
async fn put_module_stores_the_record_as_is_and_is_pending() {
    let repo = Arc::new(FakeRepo::default());
    let id = repo.add_employee("山田");
    let rec = record(MAX_MODULE_RECORD_BYTES);
    let (status, v) = put_module(&repo, id, &rec).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["employee_id"], id.to_string());
    assert!(v["updated_at"].is_string());
    // base64 のまま・module の行として入り、承認待ち (一覧に出ない)
    assert_eq!(repo.template_of(id), rec);
    assert_eq!(*repo.modules.lock().unwrap(), vec![id]);
    let (_, v) = call(&repo, "GET", "/vein/module-templates", Value::Null).await;
    assert_eq!(v["templates"], json!([]));
}

/// `X-Device-Id` を付けて `PUT /vein/templates/{id}/module` を叩く。
async fn put_module_from(repo: &Arc<FakeRepo>, id: Uuid, device: &[u8]) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{id}/module");
    let body = json!({ "record": record(4), "consent_version": CONSENT });
    call_full(repo, None, &[("x-device-id", device)], "PUT", &uri, body).await
}

fn stored_device(repo: &FakeRepo, id: Uuid) -> Option<String> {
    let rows = repo.rows.lock().unwrap();
    rows.iter()
        .find(|r| r.employee_id == id)
        .unwrap()
        .registered_device_id
        .clone()
}

#[tokio::test]
async fn put_module_saves_x_device_id_and_get_returns_it() {
    let repo = Arc::new(FakeRepo::default());
    let id = repo.add_employee("山田");
    let other = repo.add_employee("鈴木");
    let max = "a".repeat(64);
    // ヘッダ無し = NULL。ヘッダ有りは保存され、登録し直すと上書き (ヘッダ無しなら NULL に戻る)
    assert_eq!(put_module(&repo, id, &record(4)).await.0, StatusCode::OK);
    assert_eq!(stored_device(&repo, id), None);
    for device in ["alarm:0123456789abcdef", "dev-1_X", "a", max.as_str()] {
        let (status, _) = put_module_from(&repo, id, device.as_bytes()).await;
        assert_eq!(status, StatusCode::OK, "{device}");
        assert_eq!(stored_device(&repo, id).as_deref(), Some(device));
    }
    assert_eq!(put_module(&repo, id, &record(4)).await.0, StatusCode::OK);
    assert_eq!(stored_device(&repo, id), None);
    // chara の PUT は端末を持たない
    let (status, _) = call(
        &repo,
        "PUT",
        &format!("/vein/templates/{other}"),
        json!({ "consent_version": CONSENT, "charas": [hex(1)] }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(stored_device(&repo, other), None);

    // 承認済みの一覧は registered_device_id を null か文字列で返す
    assert_eq!(
        put_module_from(&repo, id, b"alarm:0123456789abcdef")
            .await
            .0,
        StatusCode::OK
    );
    repo.pending.lock().unwrap().clear();
    let (_, v) = call(&repo, "GET", "/vein/module-templates", Value::Null).await;
    assert_eq!(
        v["templates"][0]["registered_device_id"],
        "alarm:0123456789abcdef"
    );
    assert_eq!(put_module(&repo, id, &record(4)).await.0, StatusCode::OK);
    repo.pending.lock().unwrap().clear();
    let (_, v) = call(&repo, "GET", "/vein/module-templates", Value::Null).await;
    assert!(v["templates"][0]["registered_device_id"].is_null());
}

#[tokio::test]
async fn put_module_rejects_invalid_x_device_id() {
    let repo = Arc::new(FakeRepo::default());
    let id = repo.add_employee("山田");
    let too_long = "a".repeat(65);
    let bad: [&[u8]; 6] = [
        b"",
        too_long.as_bytes(),
        b"a b",
        b"a/b",
        "端末".as_bytes(),
        &[0xff, 0xfe],
    ];
    for device in bad {
        let (status, v) = put_module_from(&repo, id, device).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{device:?}");
        assert_eq!(v["error"], "invalid_device_id");
    }
    assert!(repo.rows.lock().unwrap().is_empty());
}

#[tokio::test]
async fn put_module_rejects_bad_base64_empty_and_too_long() {
    let repo = Arc::new(FakeRepo::default());
    let id = repo.add_employee("山田");
    for rec in ["not base64!", ""] {
        let (status, v) = put_module(&repo, id, rec).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{rec:?}");
        assert_eq!(v["error"], "invalid_module_record");
    }
    let (status, v) = put_module(&repo, id, &record(MAX_MODULE_RECORD_BYTES + 1)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["error"], "module_record_too_long");
    assert!(repo.rows.lock().unwrap().is_empty());
}

#[tokio::test]
async fn put_module_unknown_employee_is_404_and_db_error_is_500() {
    let repo = Arc::new(FakeRepo::default());
    let id = Uuid::new_v4();
    let (status, v) = put_module(&repo, id, &record(8)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(v["error"], "employee_not_found");
    // 同意の記録は社員の居ることを先に確かめるので、upsert の失敗は居る社員で見る
    let known = repo.add_employee("山田");
    repo.fail_upsert.store(true, Ordering::SeqCst);
    assert_eq!(
        put_module(&repo, known, &record(8)).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    repo.fail.store(true, Ordering::SeqCst);
    assert_eq!(
        put_module(&repo, id, &record(8)).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

/// 登録の要求に載せる同意の文面の版 (テスト用)
const CONSENT: &str = "2026-12-03";

#[tokio::test]
async fn registration_without_consent_is_422_and_stores_nothing() {
    let repo = Arc::new(FakeRepo::default());
    let id = repo.add_employee("山田");
    let module = format!("/vein/templates/{id}/module");
    let chara = format!("/vein/templates/{id}");
    for consent in [None, Some(""), Some("   ")] {
        let mut m = json!({ "record": record(8) });
        let mut c = json!({ "charas": [hex(1)] });
        if let Some(v) = consent {
            m["consent_version"] = json!(v);
            c["consent_version"] = json!(v);
        }
        for (uri, body) in [(&module, m), (&chara, c)] {
            let (status, v) = call(&repo, "PUT", uri, body).await;
            assert_eq!(
                status,
                StatusCode::UNPROCESSABLE_ENTITY,
                "{uri} {consent:?}"
            );
            assert_eq!(v["error"], "consent_required");
        }
    }
    // 長すぎる版も断る (alc-migrations 226 の CHECK と同じ 32 文字まで)
    let long = "あ".repeat(33);
    let (status, v) = call(
        &repo,
        "PUT",
        &module,
        json!({ "record": record(8), "consent_version": long }),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["error"], "invalid_consent_version");
    assert!(repo.rows.lock().unwrap().is_empty());
    assert!(repo.consents.lock().unwrap().is_empty());
}

#[tokio::test]
async fn each_registration_records_the_consent_with_its_version_and_device() {
    let repo = Arc::new(FakeRepo::default());
    let id = repo.add_employee("山田");
    let max = "あ".repeat(32);
    let (status, _) = call_full(
        &repo,
        None,
        &[("x-device-id", b"kiosk-1")],
        "PUT",
        &format!("/vein/templates/{id}/module"),
        json!({ "record": record(8), "consent_version": format!(" {max} ") }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let body = json!({ "consent_version": CONSENT, "charas": [hex(1)] });
    let (status, _) = call(&repo, "PUT", &format!("/vein/templates/{id}"), body).await;
    assert_eq!(status, StatusCode::OK);
    // 登録のたびに 1 行 (前後の空白は落とす)。端末の鍵でない要求は端末なし
    assert_eq!(
        *repo.consents.lock().unwrap(),
        vec![
            (id, max, Some("kiosk-1".to_string())),
            (id, CONSENT.to_string(), None),
        ]
    );
}

#[tokio::test]
async fn consents_list_is_admin_only_newest_first_and_filters_and_clamps() {
    let repo = Arc::new(FakeRepo::default());
    let yamada = repo.add_employee("山田");
    let suzuki = repo.add_employee("鈴木");
    for (who, n) in [(yamada, 4), (suzuki, 8), (yamada, 16)] {
        assert_eq!(put_module(&repo, who, &record(n)).await.0, StatusCode::OK);
    }
    // 管理者でなければ読めない
    for role in [None, Some("viewer")] {
        let (status, _) = call_as(&repo, role, "GET", "/vein/consents", Value::Null).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{role:?}");
    }
    let (status, v) = call_as(&repo, Some("admin"), "GET", "/vein/consents", Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    let rows = v["consents"].as_array().unwrap();
    let who: Vec<_> = rows.iter().map(|r| r["name"].as_str().unwrap()).collect();
    assert_eq!(who, ["山田", "鈴木", "山田"]);
    assert_eq!(rows[0]["consent_version"], CONSENT);
    assert_eq!(rows[0]["code"], Value::Null);
    assert!(rows[0]["agreed_at"].is_string());
    // その社員だけ・件数 (0 以下は 1 件に丸める)
    let uri = format!("/vein/consents?employee_id={suzuki}");
    let (_, v) = call_as(&repo, Some("admin"), "GET", &uri, Value::Null).await;
    assert_eq!(v["consents"].as_array().unwrap().len(), 1);
    for (q, n) in [("limit=2", 2), ("limit=0", 1), ("limit=99999", 3)] {
        let (_, v) = call_as(
            &repo,
            Some("admin"),
            "GET",
            &format!("/vein/consents?{q}"),
            Value::Null,
        )
        .await;
        assert_eq!(v["consents"].as_array().unwrap().len(), n, "{q}");
    }
    repo.fail_exclusion_methods
        .lock()
        .unwrap()
        .push("list_biometric_consents");
    let (status, _) = call_as(&repo, Some("admin"), "GET", "/vein/consents", Value::Null).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn consent_exclusions_are_admin_only_and_exclude_list_and_restore() {
    let repo = Arc::new(FakeRepo::default());
    let yamada = repo.add_employee("山田");
    let suzuki = repo.add_employee("鈴木");
    let put_uri = |id: Uuid| format!("/vein/consent-exclusions/{id}");
    // 管理者でなければ読めない・外せない・戻せない
    for role in [None, Some("viewer")] {
        for (method, uri) in [
            ("GET", "/vein/consent-exclusions".to_string()),
            ("PUT", put_uri(yamada)),
            ("DELETE", put_uri(yamada)),
        ] {
            let (status, _) = call_as(&repo, role, method, &uri, Value::Null).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{role:?} {method}");
        }
    }
    // 外す (2 回目は何もしない)。外した管理者を残す
    for who in [yamada, suzuki, yamada] {
        let (status, _) = call_as(&repo, Some("admin"), "PUT", &put_uri(who), Value::Null).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }
    assert_eq!(
        *repo.consent_exclusions.lock().unwrap(),
        vec![(yamada, ADMIN_ID), (suzuki, ADMIN_ID)]
    );
    // 居ない社員は 404
    let (status, v) = call_as(
        &repo,
        Some("admin"),
        "PUT",
        &put_uri(Uuid::new_v4()),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(v["error"], "employee_not_found");
    // 一覧 (新しい順)
    let (status, v) = call_as(
        &repo,
        Some("admin"),
        "GET",
        "/vein/consent-exclusions",
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let rows = v["exclusions"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["employee_id"], suzuki.to_string());
    assert_eq!(rows[1]["employee_id"], yamada.to_string());
    assert!(rows[0]["excluded_at"].is_string());
    // 戻す (2 回目は 404)
    let (status, _) = call_as(
        &repo,
        Some("admin"),
        "DELETE",
        &put_uri(yamada),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, v) = call_as(
        &repo,
        Some("admin"),
        "DELETE",
        &put_uri(yamada),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(v["error"], "consent_exclusion_not_found");
    assert_eq!(
        *repo.consent_exclusions.lock().unwrap(),
        vec![(suzuki, ADMIN_ID)]
    );
    // DB エラーは 500
    for (method, uri, failing) in [
        (
            "GET",
            "/vein/consent-exclusions".to_string(),
            "list_consent_exclusions",
        ),
        ("PUT", put_uri(suzuki), "insert_consent_exclusion"),
        ("DELETE", put_uri(suzuki), "delete_consent_exclusion"),
    ] {
        repo.fail_exclusion_methods.lock().unwrap().push(failing);
        let (status, _) = call_as(&repo, Some("admin"), method, &uri, Value::Null).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{method}");
    }
}

#[tokio::test]
async fn consent_db_error_is_500_and_does_not_register() {
    let repo = Arc::new(FakeRepo::default());
    let id = repo.add_employee("山田");
    repo.fail_exclusion_methods
        .lock()
        .unwrap()
        .push("insert_biometric_consent");
    assert_eq!(
        put_module(&repo, id, &record(8)).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert!(repo.rows.lock().unwrap().is_empty());
}

#[tokio::test]
async fn put_module_new_employee_at_500_is_409_but_overwrite_and_chara_rows_pass() {
    let repo = Arc::new(FakeRepo::default());
    // chara の行は module の人数に数えない
    fill_rows(&repo, MAX_TEMPLATES);
    let mut last = Uuid::nil();
    for i in 0..MAX_MODULE_RECORDS {
        last = repo.add_employee(&format!("m{i}"));
        assert_eq!(put_module(&repo, last, &record(8)).await.0, StatusCode::OK);
    }
    let over = repo.add_employee("501 人目");
    let (status, v) = put_module(&repo, over, &record(8)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(v["error"], "too_many_module_records");
    assert!(v["message"].as_str().unwrap().contains("500"));
    // 既に module の行がある乗務員の上書きは通る
    assert_eq!(put_module(&repo, last, &record(9)).await.0, StatusCode::OK);
}

#[tokio::test]
async fn module_rows_stay_out_of_identify_and_the_chara_list() {
    let repo = Arc::new(FakeRepo::default());
    let chara_id = enroll(&repo, "山田", 1).await;
    let id = repo.add_employee("鈴木");
    let (_, put) = put_module(&repo, id, &record(64)).await;
    assert_eq!(
        approve(&repo, id, &put["updated_at"]).await,
        StatusCode::NO_CONTENT
    );

    // 承認済みの module 行は module の一覧にだけ出る (形式を問わない承認・一覧は両方を扱う)
    let (status, v) = call(&repo, "GET", "/vein/module-templates", Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        v,
        json!({ "templates": [{
            "employee_id": id,
            "record": record(64),
            "updated_at": put["updated_at"],
            "registered_device_id": null,
            "composed": false,
        }] })
    );
    let (_, v) = call(&repo, "GET", "/vein/templates", Value::Null).await;
    assert_eq!(v["templates"].as_array().unwrap().len(), 1);
    assert_eq!(v["templates"][0]["employee_id"], chara_id.to_string());
    let (_, v) = call(&repo, "POST", "/vein/identify", json!({ "chara": hex(1) })).await;
    assert_eq!(v["employee_id"], chara_id.to_string());
    assert_eq!(repo.learned_calls.lock().unwrap().len(), 1);

    // chara で登録し直すと chara に戻り、module の一覧から外れる
    let body = json!({ "consent_version": CONSENT, "charas": [hex(2), hex(2)] });
    assert_eq!(
        call(&repo, "PUT", &format!("/vein/templates/{id}"), body)
            .await
            .0,
        StatusCode::OK
    );
    assert!(repo.modules.lock().unwrap().is_empty());
}

#[tokio::test]
async fn list_module_templates_db_error_is_500() {
    let repo = Arc::new(FakeRepo::default());
    repo.fail.store(true, Ordering::SeqCst);
    let (status, _) = call(&repo, "GET", "/vein/module-templates", Value::Null).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

/// module の記録を登録して `updated_at` を返す (承認待ちのまま)。
async fn pending_module(repo: &Arc<FakeRepo>, id: Uuid) -> Value {
    let (status, v) = put_module(repo, id, &record(8)).await;
    assert_eq!(status, StatusCode::OK);
    v["updated_at"].clone()
}

/// 運行管理者 (社員) の承認を端末の token (`AuthUser` 無し) で叩く。
async fn approve_by_employee(
    repo: &Arc<FakeRepo>,
    id: Uuid,
    approver: Uuid,
    updated_at: &Value,
) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{id}/approve-by-employee");
    let body = json!({ "approver_employee_id": approver, "updated_at": updated_at });
    call(repo, "POST", &uri, body).await
}

/// 承認済みの module の記録を持つ運行管理者を作る。
async fn approved_manager(repo: &Arc<FakeRepo>, name: &str) -> Uuid {
    let id = repo.add_employee(name);
    let updated_at = pending_module(repo, id).await;
    assert_eq!(approve(repo, id, &updated_at).await, StatusCode::NO_CONTENT);
    repo.managers.lock().unwrap().push(id);
    id
}

#[tokio::test]
async fn pending_modules_lists_only_pending_module_rows_without_records() {
    let repo = Arc::new(FakeRepo::default());
    let target = repo.add_employee("山田");
    let updated_at = pending_module(&repo, target).await;
    // chara の承認待ち・承認済みの module は載らない
    enroll_pending(&repo, "鈴木", 1).await;
    approved_manager(&repo, "佐藤").await;
    let (status, v) = call(&repo, "GET", "/vein/module-templates/pending", Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        v,
        json!({ "templates": [{
            "employee_id": target,
            "name": "山田",
            "updated_at": updated_at,
            "registered_device_id": null,
        }] })
    );
}

#[tokio::test]
async fn pending_modules_db_error_is_500() {
    let repo = Arc::new(FakeRepo::default());
    repo.fail.store(true, Ordering::SeqCst);
    let (status, _) = call(&repo, "GET", "/vein/module-templates/pending", Value::Null).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn approve_by_employee_approves_and_records_the_approver() {
    let repo = Arc::new(FakeRepo::default());
    let manager = approved_manager(&repo, "管理者").await;
    let target = repo.add_employee("山田");
    let updated_at = pending_module(&repo, target).await;
    let (status, _) = approve_by_employee(&repo, target, manager, &updated_at).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(
        *repo.approved_by_employee.lock().unwrap(),
        vec![(target, manager)]
    );
    // 承認済みなので module の一覧に載り、もう一度は 409
    let (_, v) = call(&repo, "GET", "/vein/module-templates", Value::Null).await;
    assert_eq!(v["templates"].as_array().unwrap().len(), 2);
    let (status, v) = approve_by_employee(&repo, target, manager, &updated_at).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(v["error"], "approve_conflict");
}

#[tokio::test]
async fn approve_by_employee_conflicts_on_stale_version() {
    let repo = Arc::new(FakeRepo::default());
    let manager = approved_manager(&repo, "管理者").await;
    let target = repo.add_employee("山田");
    let stale = pending_module(&repo, target).await;
    let _fresh = pending_module(&repo, target).await;
    let (status, v) = approve_by_employee(&repo, target, manager, &stale).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(v["error"], "approve_conflict");
    assert!(repo.approved_by_employee.lock().unwrap().is_empty());
}

#[tokio::test]
async fn approve_by_employee_rejects_non_manager_unenrolled_and_self() {
    let repo = Arc::new(FakeRepo::default());
    let target = repo.add_employee("山田");
    let updated_at = pending_module(&repo, target).await;
    // 運行管理者でない (承認済みの記録は持つ)
    let driver = repo.add_employee("乗務員");
    let driver_at = pending_module(&repo, driver).await;
    assert_eq!(
        approve(&repo, driver, &driver_at).await,
        StatusCode::NO_CONTENT
    );
    let (status, v) = approve_by_employee(&repo, target, driver, &updated_at).await;
    assert_eq!(
        (status, v["error"].as_str()),
        (StatusCode::FORBIDDEN, Some("approver_not_manager"))
    );
    // 運行管理者だが、自分の記録が承認待ち / 無い
    let waiting = repo.add_employee("待ち");
    pending_module(&repo, waiting).await;
    let none = repo.add_employee("未登録");
    for approver in [waiting, none] {
        repo.managers.lock().unwrap().push(approver);
        let (status, v) = approve_by_employee(&repo, target, approver, &updated_at).await;
        assert_eq!(
            (status, v["error"].as_str()),
            (StatusCode::FORBIDDEN, Some("approver_not_enrolled"))
        );
    }
    // 自己承認
    let manager = approved_manager(&repo, "管理者").await;
    let own = json!("2026-01-01T00:00:00Z");
    let (status, v) = approve_by_employee(&repo, manager, manager, &own).await;
    assert_eq!(
        (status, v["error"].as_str()),
        (StatusCode::FORBIDDEN, Some("self_approval"))
    );
    assert!(repo.approved_by_employee.lock().unwrap().is_empty());
}

#[tokio::test]
async fn approve_by_employee_db_error_is_500() {
    let repo = Arc::new(FakeRepo::default());
    repo.fail.store(true, Ordering::SeqCst);
    let (status, _) = approve_by_employee(
        &repo,
        Uuid::new_v4(),
        Uuid::new_v4(),
        &json!("2026-01-01T00:00:00Z"),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

// --- 端末ごとの記録 (Refs ippoan/alc-app#558) ---

/// 同じ種の特徴量 `n` 件から組んだ mode 1 のテンプレート (base64)。
fn template_of_seed(seed: u64, n: usize) -> String {
    matcher::enroll_template(&vec![synth::chara(seed); n]).unwrap()
}

/// base64 のテンプレートの件数。
fn count_of(b64: &str) -> u8 {
    let t = STANDARD.decode(b64).unwrap();
    vein_match_search::parse_template(&t).unwrap().0.count
}

/// 承認済みの module の行を作る (`device` はその行の登録した端末)。
fn approved_module(repo: &FakeRepo, name: &str, record: &str, device: Option<&str>) -> Uuid {
    let id = repo.add_employee(name);
    repo.rows.lock().unwrap().push(VeinTemplateRow {
        id: Uuid::new_v4(),
        employee_id: id,
        name: name.to_string(),
        template: record.to_string(),
        updated_at: ts(100),
        registered_device_id: device.map(str::to_owned),
    });
    repo.modules.lock().unwrap().push(id);
    id
}

/// 基準の時刻から `n` 秒後。
fn ts(n: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_700_000_000 + n, 0).unwrap()
}

fn add_device_record(repo: &FakeRepo, id: Uuid, device: &str, record: &str, at: i64) {
    repo.device_records.lock().unwrap().push(DeviceRecordRow {
        employee_id: id,
        device_id: device.to_string(),
        record: record.to_string(),
        updated_at: ts(at),
    });
}

async fn put_device(
    repo: &Arc<FakeRepo>,
    id: Uuid,
    device: Option<&[u8]>,
    record: &str,
) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{id}/module/devices");
    let headers: Vec<(&str, &[u8])> = device.map(|d| ("x-device-id", d)).into_iter().collect();
    call_full(
        repo,
        None,
        &headers,
        "PUT",
        &uri,
        json!({ "record": record }),
    )
    .await
}

/// `X-Device-Id` つきで `GET /vein/module-templates`。
async fn get_modules_as(repo: &Arc<FakeRepo>, device: &[u8]) -> (StatusCode, Value) {
    let h: [(&str, &[u8]); 1] = [("x-device-id", device)];
    call_full(repo, None, &h, "GET", "/vein/module-templates", Value::Null).await
}

#[tokio::test]
async fn put_device_record_requires_device_id_and_a_valid_record() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(&repo, "山田", &record(4), Some("kiosk-1"));
    let rec = record(4);
    let (status, v) = put_device(&repo, id, None, &rec).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["error"], "device_id_required");
    let (status, v) = put_device(&repo, id, Some(b"a b"), &rec).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["error"], "invalid_device_id");
    for (bad, code) in [
        ("!!!".to_string(), "invalid_module_record"),
        (String::new(), "invalid_module_record"),
        (
            record(MAX_MODULE_RECORD_BYTES + 1),
            "module_record_too_long",
        ),
    ] {
        let (status, v) = put_device(&repo, id, Some(b"kiosk-2"), &bad).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(v["error"], code);
    }
    assert!(repo.device_records.lock().unwrap().is_empty());
}

#[tokio::test]
async fn put_device_record_needs_an_approved_module_row() {
    let repo = Arc::new(FakeRepo::default());
    let rec = record(4);
    // 登録が無い・chara の行・承認待ちの module の行はどれも 409
    let nobody = Uuid::new_v4();
    let (status, v) = put_device(&repo, nobody, Some(b"kiosk-2"), &rec).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(v["error"], "no_approved_module_record");
    let chara = enroll(&repo, "鈴木", 1).await;
    assert_eq!(
        put_device(&repo, chara, Some(b"kiosk-2"), &rec).await.0,
        StatusCode::CONFLICT
    );
    let pending = repo.add_employee("佐藤");
    assert_eq!(put_module(&repo, pending, &rec).await.0, StatusCode::OK);
    assert_eq!(
        put_device(&repo, pending, Some(b"kiosk-2"), &rec).await.0,
        StatusCode::CONFLICT
    );
    assert!(repo.device_records.lock().unwrap().is_empty());
}

#[tokio::test]
async fn put_device_record_upserts_per_device_without_touching_approval() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(&repo, "山田", &record(4), Some("kiosk-1"));
    let (status, v) = put_device(&repo, id, Some(b"kiosk-2"), "AAEC").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["employee_id"], id.to_string());
    assert!(v["updated_at"].is_string());
    // 同じ端末は差し替え、別の端末は別の行
    assert_eq!(
        put_device(&repo, id, Some(b"kiosk-2"), "AAED").await.0,
        StatusCode::OK
    );
    assert_eq!(
        put_device(&repo, id, Some(b"kiosk-3"), "AAEC").await.0,
        StatusCode::OK
    );
    let devices = repo.device_records.lock().unwrap().clone();
    assert_eq!(devices.len(), 2);
    assert_eq!(
        devices
            .iter()
            .find(|d| d.device_id == "kiosk-2")
            .unwrap()
            .record,
        "AAED"
    );
    // 元の行は承認済みのまま・record もそのまま
    assert!(!repo.pending.lock().unwrap().contains(&id));
    assert_eq!(repo.template_of(id), record(4));
}

#[tokio::test]
async fn put_device_record_db_error_is_500() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(&repo, "山田", &record(4), None);
    repo.fail.store(true, Ordering::SeqCst);
    let (status, _) = put_device(&repo, id, Some(b"kiosk-2"), &record(4)).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn module_list_without_device_id_or_device_records_is_unchanged() {
    let repo = Arc::new(FakeRepo::default());
    let base = template_of_seed(1, 3);
    let id = approved_module(&repo, "山田", &base, Some("kiosk-1"));
    let before = json!({ "templates": [{
        "employee_id": id, "record": base, "updated_at": ts(100),
        "registered_device_id": "kiosk-1", "composed": false,
    }] });
    // ヘッダ無し (管理者のログイン) はそのまま。端末ごとの記録が無い乗務員もそのまま
    let (_, v) = call(&repo, "GET", "/vein/module-templates", Value::Null).await;
    assert_eq!(v, before);
    // 端末の一括同期には、外している人の一覧 (ここでは空) が足される
    let mut for_device = before.clone();
    for_device["excluded_employee_ids"] = json!([]);
    for_device["trimmed_employee_ids"] = json!([]);
    // 元の行をそれを撮った端末へ返すときは自分の記録 (`source: own`)、他の端末へは元の行のまま (`source` 無し)
    let mut for_kiosk_1 = for_device.clone();
    for_kiosk_1["templates"][0]["source"] = json!("own");
    assert_eq!(get_modules_as(&repo, b"kiosk-1").await.1, for_kiosk_1);
    assert_eq!(get_modules_as(&repo, b"kiosk-2").await.1, for_device);
    // ヘッダ無しは端末ごとの記録が在っても混ぜない
    add_device_record(&repo, id, "kiosk-2", &template_of_seed(2, 3), 200);
    let (_, v) = call(&repo, "GET", "/vein/module-templates", Value::Null).await;
    assert_eq!(v, before);
}

#[tokio::test]
async fn module_list_rejects_invalid_device_id_and_db_errors() {
    let repo = Arc::new(FakeRepo::default());
    let (status, v) = get_modules_as(&repo, b"a b").await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["error"], "invalid_device_id");
    repo.fail_device_list.store(true, Ordering::SeqCst);
    assert_eq!(
        get_modules_as(&repo, b"kiosk-1").await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

#[tokio::test]
async fn delete_also_removes_the_device_records_of_that_employee() {
    let repo = Arc::new(FakeRepo::default());
    let a = approved_module(&repo, "山田", &record(4), Some("kiosk-1"));
    let b = approved_module(&repo, "鈴木", &record(4), Some("kiosk-1"));
    add_device_record(&repo, a, "kiosk-2", &record(4), 200);
    add_device_record(&repo, b, "kiosk-2", &record(4), 200);
    let (status, _) = call_as(
        &repo,
        Some("admin"),
        "DELETE",
        &format!("/vein/templates/{a}"),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let devices = repo.device_records.lock().unwrap().clone();
    assert_eq!(devices.len(), 1);
    assert_eq!(devices[0].employee_id, b);
}

/// `X-Device-Id` つきで `GET /vein/module-templates?<query>`。
async fn get_modules_query(
    repo: &Arc<FakeRepo>,
    device: &[u8],
    query: &str,
) -> (StatusCode, Value) {
    let h: [(&str, &[u8]); 1] = [("x-device-id", device)];
    let uri = format!("/vein/module-templates?{query}");
    call_full(repo, None, &h, "GET", &uri, Value::Null).await
}

#[tokio::test]
async fn module_list_serves_the_requesters_own_record_as_it_is_and_never_mixes() {
    let repo = Arc::new(FakeRepo::default());
    // 元の行 = kiosk-1 の 3 件。kiosk-2 (古い) と kiosk-3 (新しい) の端末ごとの記録 (3 件 = 6 件に満たない)
    let base = template_of_seed(1, 3);
    let id = approved_module(&repo, "山田", &base, Some("kiosk-1"));
    add_device_record(&repo, id, "kiosk-2", &template_of_seed(2, 3), 200);
    add_device_record(&repo, id, "kiosk-3", &template_of_seed(3, 3), 300);
    // 別の乗務員 (端末ごとの記録が無い) は元の行のまま
    let alone = approved_module(&repo, "鈴木", &template_of_seed(9, 3), Some("kiosk-2"));

    // kiosk-1 向け: 元の行がその端末のもの = 自分。他の端末のほうが新しくても、6 件に満たなくても混ぜない
    let (status, v) = get_modules_as(&repo, b"kiosk-1").await;
    assert_eq!(status, StatusCode::OK);
    let item = &v["templates"][0];
    assert_eq!(item["employee_id"], id.to_string());
    assert_eq!(item["composed"], false);
    assert_eq!(item["source"], "own");
    assert!(item.get("source_device_id").is_none());
    assert_eq!(item["registered_device_id"], "kiosk-1");
    assert_eq!(item["updated_at"], json!(ts(100)));
    assert_eq!(item["record"], base);
    assert_eq!(v["templates"][1]["employee_id"], alone.to_string());
    assert_eq!(v["templates"][1]["composed"], false);
    assert_eq!(v["templates"][1]["record"], template_of_seed(9, 3));

    // kiosk-2 向け: kiosk-2 の端末ごとの記録 (3 件) がそのまま。kiosk-3 のほうが新しくても混ぜない
    let (_, v) = get_modules_as(&repo, b"kiosk-2").await;
    let item = &v["templates"][0];
    assert_eq!(item["composed"], false);
    assert_eq!(item["source"], "own");
    assert_eq!(item["updated_at"], json!(ts(200)));
    assert_eq!(item["record"], template_of_seed(2, 3));
    assert_eq!(count_of(item["record"].as_str().unwrap()), 3);
    // 別の乗務員は kiosk-2 が登録した元の行 = 自分
    assert_eq!(v["templates"][1]["source"], "own");

    // kiosk-3 向け: kiosk-3 の端末ごとの記録
    let (_, v) = get_modules_as(&repo, b"kiosk-3").await;
    let item = &v["templates"][0];
    assert_eq!(item["source"], "own");
    assert_eq!(item["updated_at"], json!(ts(300)));
    assert_eq!(item["record"], template_of_seed(3, 3));
}

#[tokio::test]
async fn module_list_with_several_own_records_takes_the_newest_of_them() {
    let repo = Arc::new(FakeRepo::default());
    let base = template_of_seed(1, 6);
    let id = approved_module(&repo, "山田", &base, Some("kiosk-1"));
    add_device_record(&repo, id, "kiosk-2", &template_of_seed(2, 6), 200);
    add_device_record(&repo, id, "kiosk-2", &template_of_seed(4, 6), 250);
    add_device_record(&repo, id, "kiosk-3", &template_of_seed(3, 6), 300);
    let (_, v) = get_modules_as(&repo, b"kiosk-2").await;
    let item = &v["templates"][0];
    assert_eq!(item["record"], template_of_seed(4, 6));
    assert_eq!(item["updated_at"], json!(ts(250)));
    assert_eq!(item["source"], "own");
}

#[tokio::test]
async fn module_list_without_an_own_record_inherits_the_newer_other_or_keeps_the_base() {
    let repo = Arc::new(FakeRepo::default());
    let base = template_of_seed(1, 6);
    // 他の端末のほうが新しい = 引き継ぎ (一番新しい kiosk-3 から)
    let a = approved_module(&repo, "山田", &base, Some("kiosk-1"));
    add_device_record(&repo, a, "kiosk-2", &template_of_seed(2, 6), 200);
    add_device_record(&repo, a, "kiosk-3", &template_of_seed(3, 6), 300);
    // 元の行と同時刻 = 元の行 (登録した端末が分からなくても同じ)
    let b = approved_module(&repo, "鈴木", &base, None);
    add_device_record(&repo, b, "kiosk-2", &template_of_seed(2, 6), 100);
    // 他の端末のほうが古い = 元の行
    let c = approved_module(&repo, "高橋", &base, Some("kiosk-1"));
    add_device_record(&repo, c, "kiosk-2", &template_of_seed(2, 6), 50);
    // 端末ごとの記録が無い = 元の行
    approved_module(&repo, "佐藤", &base, Some("kiosk-1"));

    let (_, v) = get_modules_as(&repo, b"kiosk-9").await;
    let items = v["templates"].as_array().unwrap();
    assert_eq!(items[0]["record"], template_of_seed(3, 6));
    assert_eq!(items[0]["updated_at"], json!(ts(300)));
    assert_eq!(items[0]["source"], "other");
    assert_eq!(items[0]["source_device_id"], "kiosk-3");
    for item in items {
        assert_eq!(item["composed"], false);
    }
    for item in &items[1..] {
        assert_eq!(item["record"], base);
        assert_eq!(item["updated_at"], json!(ts(100)));
        assert!(item.get("source").is_none());
        assert!(item.get("source_device_id").is_none());
    }
}

#[tokio::test]
async fn module_list_ignores_pick_from_old_apps() {
    let repo = Arc::new(FakeRepo::default());
    let base = template_of_seed(1, 6);
    let id = approved_module(&repo, "山田", &base, Some("kiosk-1"));
    add_device_record(&repo, id, "kiosk-2", &template_of_seed(2, 6), 200);
    add_device_record(&repo, id, "kiosk-3", &template_of_seed(3, 6), 300);
    for device in [&b"kiosk-1"[..], b"kiosk-2", b"kiosk-9"] {
        let (status, plain) = get_modules_as(&repo, device).await;
        assert_eq!(status, StatusCode::OK);
        for pick in ["pick=own", "pick=mixed", "pick="] {
            let (status, v) = get_modules_query(&repo, device, pick).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(v, plain);
        }
    }
}

#[tokio::test]
async fn module_list_filters_by_employee() {
    let repo = Arc::new(FakeRepo::default());
    let base = template_of_seed(1, 6);
    approved_module(&repo, "山田", &base, Some("kiosk-1"));
    let b = approved_module(&repo, "鈴木", &template_of_seed(2, 6), Some("kiosk-1"));

    let (status, v) = get_modules_query(&repo, b"kiosk-1", &format!("employee_id={b}")).await;
    assert_eq!(status, StatusCode::OK);
    let items = v["templates"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["employee_id"], b.to_string());
    // 居ない人は空の一覧。ヘッダ無しでも絞れる (source は出さない)
    let (_, v) = get_modules_query(
        &repo,
        b"kiosk-1",
        &format!("employee_id={}", Uuid::new_v4()),
    )
    .await;
    assert_eq!(v["templates"], json!([]));
    let uri = format!("/vein/module-templates?employee_id={b}");
    let (_, v) = call(&repo, "GET", &uri, Value::Null).await;
    assert_eq!(v["templates"].as_array().unwrap().len(), 1);
    assert!(v["templates"][0].get("source").is_none());
}

/// `X-Device-Id` つきで `POST …/module/devices/rotate`。
async fn rotate(
    repo: &Arc<FakeRepo>,
    id: Uuid,
    device: Option<&[u8]>,
    body: Value,
) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{id}/module/devices/rotate");
    let headers: Vec<(&str, &[u8])> = device.map(|d| ("x-device-id", d)).into_iter().collect();
    call_full(repo, None, &headers, "POST", &uri, body).await
}

/// base64 のテンプレートの各件の特徴量。
fn charas_of(b64: &str) -> Vec<Vec<u8>> {
    let t = STANDARD.decode(b64).unwrap();
    vein_match_search::template_to_charas(&t)
        .unwrap()
        .iter()
        .map(|c| c.to_vec())
        .collect()
}

/// 1 件ずつ違う特徴量を並べたテンプレート (`seeds` の順)。
fn template_of_seeds(seeds: &[u64]) -> String {
    let charas: Vec<_> = seeds.iter().map(|s| synth::chara(*s)).collect();
    matcher::enroll_template(&charas).unwrap()
}

#[tokio::test]
async fn rotate_requires_device_id_valid_input_and_an_approved_row() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(
        &repo,
        "山田",
        &template_of_seeds(&[1, 2, 3, 4]),
        Some("kiosk-1"),
    );
    let fresh = template_of_seeds(&[9]);
    let (status, v) = rotate(&repo, id, None, json!({ "record": fresh })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["error"], "device_id_required");
    for bad in ["!!!".to_string(), String::new(), record(8)] {
        let (status, v) = rotate(&repo, id, Some(b"kiosk-9"), json!({ "record": bad })).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(v["error"], "invalid_module_record");
    }
    // 承認済みの module の行が無い (登録が無い・承認待ち) は 409
    let (status, v) = rotate(
        &repo,
        Uuid::new_v4(),
        Some(b"kiosk-9"),
        json!({ "record": fresh }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(v["error"], "no_approved_module_record");
    let pending = repo.add_employee("佐藤");
    assert_eq!(put_module(&repo, pending, &fresh).await.0, StatusCode::OK);
    assert_eq!(
        rotate(&repo, pending, Some(b"kiosk-9"), json!({ "record": fresh }))
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert!(repo.device_records.lock().unwrap().is_empty());
}

#[tokio::test]
async fn rotate_puts_the_fresh_one_first_and_drops_the_oldest_once_full() {
    let repo = Arc::new(FakeRepo::default());
    // 他の端末 (kiosk-1) で登録した 4 件。kiosk-9 には自分の記録が無い
    let base = template_of_seeds(&[1, 2, 3, 4]);
    let id = approved_module(&repo, "山田", &base, Some("kiosk-1"));
    let mut served = base.clone();

    // 1 回目: 撮った 1 件 + 配っている元の行の 4 件 = 5 件 (まだ落とさない)
    let (status, v) = rotate(
        &repo,
        id,
        Some(b"kiosk-9"),
        json!({ "record": template_of_seeds(&[11, 99]) }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["employee_id"], id.to_string());
    let first = v["record"].as_str().unwrap().to_string();
    let c = |s: u64| charas_of(&template_of_seeds(&[s])).remove(0);
    // 撮った記録は先頭の 1 件だけを使う
    assert_eq!(charas_of(&first), vec![c(11), c(1), c(2), c(3), c(4)]);
    // その端末の記録として預かり、その端末へはそれを返す
    let (_, listed) = get_modules_as(&repo, b"kiosk-9").await;
    assert_eq!(listed["templates"][0]["record"], first);
    assert_eq!(listed["templates"][0]["source"], "own");
    assert_eq!(listed["templates"][0]["updated_at"], v["updated_at"]);
    // 入れ替える前に配っていた記録 (元の行) を履歴に残す
    assert_eq!(
        repo.history.lock().unwrap().last().unwrap(),
        &(id, "kiosk-9".to_string(), "previous", served.clone())
    );
    served = first;

    // 2 回目で 6 件、3 回目からは一番古い (末尾の) 1 件が落ちる
    for (seed, expect) in [
        (12, vec![12, 11, 1, 2, 3, 4]),
        (13, vec![13, 12, 11, 1, 2, 3]),
    ] {
        let (status, v) = rotate(
            &repo,
            id,
            Some(b"kiosk-9"),
            json!({ "record": template_of_seeds(&[seed]) }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let want: Vec<_> = expect.into_iter().map(c).collect();
        assert_eq!(charas_of(v["record"].as_str().unwrap()), want);
        // 前の回に預けた記録が、入れ替える前の記録として残る
        assert_eq!(
            repo.history.lock().unwrap().last().unwrap(),
            &(id, "kiosk-9".to_string(), "previous", served.clone())
        );
        served = v["record"].as_str().unwrap().to_string();
    }
    // 履歴は回ごとに 1 行ずつ足すだけ (消さない)
    assert_eq!(repo.history.lock().unwrap().len(), 3);
    // 元の行と他の端末の記録には触らない
    assert_eq!(repo.template_of(id), base);
    assert_eq!(repo.device_records.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn rotate_starts_from_the_inherited_record_and_the_rotated_record_is_served_as_it_is() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(
        &repo,
        "山田",
        &template_of_seeds(&[1, 2, 3]),
        Some("kiosk-1"),
    );
    add_device_record(&repo, id, "kiosk-2", &template_of_seeds(&[4, 5, 6]), 200);
    let c = |s: u64| charas_of(&template_of_seeds(&[s])).remove(0);

    // kiosk-9 に配っているのは引き継ぎの記録 (元の行より新しい kiosk-2 の 3 件。混ぜない)
    let (status, v) = rotate(
        &repo,
        id,
        Some(b"kiosk-9"),
        json!({ "record": template_of_seeds(&[11]) }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let rotated = v["record"].as_str().unwrap().to_string();
    assert_eq!(charas_of(&rotated), vec![c(11), c(4), c(5), c(6)]);

    // 自分の記録になった (件数が 6 件に満たなくてもそのまま返す)
    let (_, listed) = get_modules_as(&repo, b"kiosk-9").await;
    let item = &listed["templates"][0];
    assert_eq!(item["record"], rotated);
    assert_eq!(item["composed"], false);
    assert_eq!(item["source"], "own");
    assert_eq!(item["updated_at"], v["updated_at"]);
    assert_eq!(item["registered_device_id"], "kiosk-1");
    // 他の端末向けは変わらない: kiosk-1 は自分の元の行のまま (混ぜない)、kiosk-2 は自分の記録
    let (_, listed) = get_modules_as(&repo, b"kiosk-1").await;
    let item = &listed["templates"][0];
    assert_eq!(item["composed"], false);
    assert_eq!(item["source"], "own");
    assert_eq!(
        charas_of(item["record"].as_str().unwrap()),
        vec![c(1), c(2), c(3)]
    );
    let (_, listed) = get_modules_as(&repo, b"kiosk-2").await;
    assert_eq!(
        charas_of(listed["templates"][0]["record"].as_str().unwrap()),
        vec![c(4), c(5), c(6)]
    ); // 記録を持たない端末へは、入れ替えた記録 (一番新しい) を引き継ぎとして返す
    let (_, listed) = get_modules_as(&repo, b"kiosk-8").await;
    let item = &listed["templates"][0];
    assert_eq!(item["record"], rotated);
    assert_eq!(item["source"], "other");
    assert_eq!(item["source_device_id"], "kiosk-9");
    assert_eq!(item["composed"], false);
}

/// 覚え込みの記録を添えて rotate (撮った 1 本は使われない)。
async fn rotate_with_study(repo: &Arc<FakeRepo>, id: Uuid, study: &str) -> (StatusCode, Value) {
    let body = json!({ "record": template_of_seeds(&[11]), "study_record": study });
    rotate(repo, id, Some(b"kiosk-9"), body).await
}

#[tokio::test]
async fn rotate_with_study_replaces_the_weakest_entry_with_an_own_one() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(
        &repo,
        "山田",
        &template_of_seeds(&[8, 8, 8]),
        Some("kiosk-1"),
    );
    // kiosk-9 に配っている記録 (6 本揃った自分の記録はそのまま配る)。5 本目までが同じ指、6 本目だけ合わない
    let served = template_of_seeds(&[1, 1, 1, 1, 1, 9]);
    add_device_record(&repo, id, "kiosk-9", &served, 200);
    approved_module(
        &repo,
        "鈴木",
        &template_of_seeds(&[8, 8, 7]),
        Some("kiosk-1"),
    );
    // 覚え: 本人 (1)・他の人だけ (7)・本人にも他の人にも合う (8)・ずれた位置の本人 (1)・空
    let study = crate::refine::synthetic_study(&[1], &[Some(1), Some(7), Some(8), Some(1), None]);

    let (status, v) = rotate_with_study(&repo, id, &study).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        v["refine"],
        json!({ "learned": 5, "accepted": 2, "replaced": [5], "before_pairs": 20, "after_pairs": 30 })
    );
    let replaced = v["record"].as_str().unwrap().to_string();
    assert_eq!(charas_of(&replaced), charas_of(&template_of_seeds(&[1; 6])));
    let kinds = |repo: &FakeRepo| -> Vec<&'static str> {
        repo.history.lock().unwrap().iter().map(|h| h.2).collect()
    };
    assert_eq!(
        kinds(&repo),
        vec!["study", "accepted", "accepted", "previous"]
    );
    {
        let history = repo.history.lock().unwrap();
        assert_eq!(
            (&history[0].1, &history[0].3),
            (&"kiosk-9".to_string(), &study)
        );
        assert_eq!(
            charas_of(&history[1].3),
            charas_of(&template_of_seeds(&[1]))
        );
        assert_eq!(history[3].3, served);
    }
    let (_, listed) = get_modules_as(&repo, b"kiosk-9").await;
    assert_eq!(listed["templates"][0]["record"], replaced);
    assert_eq!(listed["templates"][0]["updated_at"], v["updated_at"]);

    // もう良くならなければ入れ替えず、配っている記録をそのまま返す (覚えと選んだ件は残す)
    let (status, v) = rotate_with_study(&repo, id, &study).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["refine"]["replaced"], json!([]));
    assert_eq!(
        (&v["refine"]["before_pairs"], &v["refine"]["after_pairs"]),
        (&json!(30), &json!(30))
    );
    assert_eq!(v["record"], replaced);
    assert_eq!(v["updated_at"], listed["templates"][0]["updated_at"]);
    assert_eq!(kinds(&repo).len(), 7);
    assert_eq!(kinds(&repo)[4..], ["study", "accepted", "accepted"]);
    // 撮った 1 本だけの rotate は今までどおり (覚えの応答は付かない)
    let (status, v) = rotate(
        &repo,
        id,
        Some(b"kiosk-9"),
        json!({ "record": template_of_seeds(&[11]) }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v.get("refine"), None);
}

#[tokio::test]
async fn rotate_with_study_checks_the_record_and_db_errors_are_500() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(&repo, "山田", &template_of_seeds(&[1, 1, 1, 1, 1, 9]), None);
    let study = crate::refine::synthetic_study(&[1], &[Some(1)]);
    // base64 でない・大きすぎる・覚え込みの記録として読めない
    assert_eq!(
        error_of(rotate_with_study(&repo, id, "***").await),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!("invalid_module_record")
        )
    );
    let huge = STANDARD.encode(vec![1u8; super::MAX_STUDY_RECORD_BYTES + 1]);
    assert_eq!(
        error_of(rotate_with_study(&repo, id, &huge).await),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!("module_record_too_long")
        )
    );
    assert_eq!(
        error_of(rotate_with_study(&repo, id, "AAEC").await),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!("invalid_study_record")
        )
    );
    assert!(repo.history.lock().unwrap().is_empty());
    // 履歴に残せなければ 500 (入れ替えもしない)
    repo.fail_exclusion_methods
        .lock()
        .unwrap()
        .push("append_device_record_history");
    assert_eq!(
        rotate_with_study(&repo, id, &study).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert!(repo.device_records.lock().unwrap().is_empty());
    repo.fail_exclusion_methods.lock().unwrap().clear();
    // 入れ替えられなければ 500
    repo.fail_device_upsert.store(true, Ordering::SeqCst);
    assert_eq!(
        rotate_with_study(&repo, id, &study).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    repo.fail_device_upsert.store(false, Ordering::SeqCst);
    let (status, v) = rotate_with_study(&repo, id, &study).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["refine"]["replaced"], json!([5]));
}

#[tokio::test]
async fn rotate_with_study_may_omit_the_record_but_not_both() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(
        &repo,
        "山田",
        &template_of_seeds(&[8, 8, 8]),
        Some("kiosk-1"),
    );
    let served = template_of_seeds(&[1, 1, 1, 1, 1, 9]);
    add_device_record(&repo, id, "kiosk-9", &served, 200);
    let study = crate::refine::synthetic_study(&[1], &[Some(1), Some(1)]);
    // record も study_record も無い → 400 (入れ替えもしない)
    assert_eq!(
        error_of(rotate(&repo, id, Some(b"kiosk-9"), json!({})).await),
        (StatusCode::BAD_REQUEST, json!("record_required"))
    );
    assert!(repo.history.lock().unwrap().is_empty());
    // record を省いて study_record だけ → 覚えから選ぶ経路だけ (撮った 1 本で入れ替える経路は通らない)
    let (status, v) = rotate(
        &repo,
        id,
        Some(b"kiosk-9"),
        json!({ "study_record": study }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["refine"]["learned"], 2);
    assert_eq!(v["refine"]["replaced"], json!([5]));
    assert_eq!(
        charas_of(v["record"].as_str().unwrap()),
        charas_of(&template_of_seeds(&[1; 6]))
    );
}

/// 覚えの各件を照らすだけの口 (`study-check`)。
async fn study_check(
    repo: &Arc<FakeRepo>,
    id: Uuid,
    device: Option<&[u8]>,
    study: &str,
) -> (StatusCode, Value) {
    study_check_body(repo, id, device, json!({ "study_record": study })).await
}

/// `study-check` に本文をそのまま送る。
async fn study_check_body(
    repo: &Arc<FakeRepo>,
    id: Uuid,
    device: Option<&[u8]>,
    body: Value,
) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{id}/module/devices/study-check");
    let headers: Vec<(&str, &[u8])> = device.map(|d| ("x-device-id", d)).into_iter().collect();
    call_full(repo, None, &headers, "POST", &uri, body).await
}

/// `keep: true` で `study-check`。
async fn study_keep(
    repo: &Arc<FakeRepo>,
    id: Uuid,
    device: &[u8],
    study: &str,
) -> (StatusCode, Value) {
    let body = json!({ "study_record": study, "keep": true });
    study_check_body(repo, id, Some(device), body).await
}

/// 履歴の (端末, kind, 記録の特徴量)。
fn history_charas(repo: &FakeRepo) -> Vec<(String, &'static str, Vec<Vec<u8>>)> {
    repo.history
        .lock()
        .unwrap()
        .iter()
        .map(|h| (h.1.clone(), h.2, charas_of(&h.3)))
        .collect()
}

/// 覚えの読める件ごとの (要約, 本人の記録 `own` の本との s2 の最大)。応答の `digest`・`owner_score` の期待値。
fn digests_and_scores(study: &str, own: &[&str]) -> Vec<(String, Option<u32>)> {
    crate::refine::judge_entries(study, own, &[])
        .unwrap()
        .entries
        .into_iter()
        .map(|(j, bytes)| {
            assert_eq!(j.digest, crate::refine::digest(&bytes));
            (j.digest, j.owner_score)
        })
        .collect()
}

/// 種 `seed` の 1 本の特徴量。
fn chara_of_seed(seed: u64) -> Vec<u8> {
    charas_of(&template_of_seeds(&[seed])).remove(0)
}

#[tokio::test]
async fn study_check_keep_adds_passed_entries_per_device_and_returns_the_study() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(
        &repo,
        "山田",
        &template_of_seeds(&[8, 8, 8]),
        Some("kiosk-1"),
    );
    let served = template_of_seeds(&[1, 1, 1, 1, 1, 9]);
    add_device_record(&repo, id, "kiosk-9", &served, 200);
    approved_module(
        &repo,
        "鈴木",
        &template_of_seeds(&[8, 8, 7]),
        Some("kiosk-1"),
    );
    // 覚え: 本人 (1)・他の人だけ (7)・本人にも他の人にも合う (8)・ずれた位置の本人 (1)・空
    let study = crate::refine::synthetic_study(&[1], &[Some(1), Some(7), Some(8), Some(1), None]);
    // keep: false は今と同じ (書かない・記録を返さない)
    let (status, plain) = study_check(&repo, id, Some(b"kiosk-9"), &study).await;
    assert_eq!(status, StatusCode::OK, "{plain}");
    let body = json!({ "study_record": study, "keep": false, "pick": "nope" });
    assert_eq!(
        study_check_body(&repo, id, Some(b"kiosk-9"), body).await,
        (StatusCode::OK, plain.clone())
    );
    assert!(repo.history.lock().unwrap().is_empty());

    let (status, v) = study_keep(&repo, id, b"kiosk-9", &study).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (&v["learned"], &v["entries"]),
        (&plain["learned"], &plain["entries"])
    );
    // 越えたのは 0 と 3 (同じ件) → 足すのは 1 行
    assert_eq!(v["kept"], 1);
    let kept = v["kept_study"].as_str().unwrap();
    // 書き戻す形は mode 0 (層なし)
    let (hdr, _) = vein_match_search::parse_template(&STANDARD.decode(kept).unwrap()).unwrap();
    assert_eq!(hdr.mode, 0);
    assert_eq!(crate::refine::kept_charas(kept), vec![chara_of_seed(1)]);
    // 登録部は kiosk-9 に配っている記録のまま
    assert_eq!(charas_of(kept), charas_of(&served));
    assert_eq!(
        history_charas(&repo),
        vec![("kiosk-9".to_string(), "accepted", vec![chara_of_seed(1)])]
    );
    // 同じ件をもう一度送っても足さない。共通の記録・端末の記録は変えない
    let (status, again) = study_keep(&repo, id, b"kiosk-9", &study).await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(again["kept_study"], v["kept_study"]);
    assert_eq!(repo.history.lock().unwrap().len(), 1);
    assert_eq!(repo.device_records.lock().unwrap()[0].record, served);
    assert_eq!(repo.device_records.lock().unwrap().len(), 1);

    // 別の端末の覚えは別に足す (kiosk-3 には配っている記録 = 元の行と kiosk-9 を混ぜたもの)
    let (status, v3) = study_keep(&repo, id, b"kiosk-3", &study).await;
    assert_eq!(status, StatusCode::OK, "{v3}");
    assert_eq!(v3["kept"], 1);
    let (_, listed) = get_modules_as(&repo, b"kiosk-3").await;
    let served3 = listed["templates"][0]["record"].as_str().unwrap();
    assert_eq!(
        charas_of(v3["kept_study"].as_str().unwrap()),
        charas_of(served3)
    );
    assert_eq!(repo.history.lock().unwrap().len(), 2);
    assert_eq!(repo.history.lock().unwrap()[1].1, "kiosk-3");

    // 越えた件が無ければ null・0 で、何も足さない
    let none = crate::refine::synthetic_study(&[1], &[Some(7), Some(8)]);
    let (status, v) = study_keep(&repo, Uuid::new_v4(), b"kiosk-9", &none).await;
    assert_eq!(status, StatusCode::CONFLICT, "{v}");
    let other_device = study_keep(&repo, id, b"kiosk-5", &none).await;
    assert_eq!(other_device.0, StatusCode::OK);
    assert_eq!(
        (&other_device.1["kept_study"], &other_device.1["kept"]),
        (&Value::Null, &json!(0))
    );
    assert_eq!(repo.history.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn study_check_keep_drops_the_oldest_past_six() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(
        &repo,
        "山田",
        &template_of_seeds(&[1, 2, 3, 4, 5, 6]),
        Some("kiosk-1"),
    );
    add_device_record(&repo, id, "kiosk-2", &template_of_seeds(&[7]), 100);
    let first = crate::refine::synthetic_study(&[1], &(1..=6).map(Some).collect::<Vec<_>>());
    let (status, v) = study_keep(&repo, id, b"kiosk-9", &first).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["kept"], 6);
    let want: Vec<Vec<u8>> = (1..=6).map(chara_of_seed).collect();
    assert_eq!(
        crate::refine::kept_charas(v["kept_study"].as_str().unwrap()),
        want
    );
    // 7 件目で一番古い件 (1) を外す。履歴は消さない
    let seventh = crate::refine::synthetic_study(&[1], &[Some(7)]);
    let (status, v) = study_keep(&repo, id, b"kiosk-9", &seventh).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["kept"], 6);
    let want: Vec<Vec<u8>> = (2..=7).map(chara_of_seed).collect();
    assert_eq!(
        crate::refine::kept_charas(v["kept_study"].as_str().unwrap()),
        want
    );
    assert_eq!(repo.history.lock().unwrap().len(), 7);
}

#[tokio::test]
async fn study_check_keep_checks_the_input_and_errors() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(&repo, "山田", &template_of_seeds(&[1, 1, 1]), None);
    let study = crate::refine::synthetic_study(&[1], &[Some(1)]);
    // 古いアプリの pick は読んで捨てる (どの値でも 422 にしない)
    let body = json!({ "study_record": study, "keep": true, "pick": "own" });
    let (status, v) = study_check_body(&repo, id, Some(b"kiosk-9"), body).await;
    assert_eq!((status, &v["kept"]), (StatusCode::OK, &json!(1)), "{v}");
    repo.history.lock().unwrap().clear();
    // DB エラーは 500 (読めなければ足さない)
    for method in [
        "record_trims_of_tenant",
        "list_device_record_history",
        "append_device_record_history",
    ] {
        repo.fail_exclusion_methods.lock().unwrap().push(method);
        assert_eq!(
            study_keep(&repo, id, b"kiosk-9", &study).await.0,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{method}"
        );
        repo.fail_exclusion_methods.lock().unwrap().clear();
        assert!(repo.history.lock().unwrap().is_empty());
    }
    // 配っている記録が読めなければ 422
    let broken = approved_module(&repo, "佐藤", "AAEC", None);
    assert_eq!(
        error_of(study_keep(&repo, broken, b"kiosk-9", &study).await),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!("invalid_module_record")
        )
    );
}

#[tokio::test]
async fn study_check_reports_who_each_learned_entry_matches_without_writing() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(
        &repo,
        "山田",
        &template_of_seeds(&[8, 8, 8]),
        Some("kiosk-1"),
    );
    let served = template_of_seeds(&[1, 1, 1, 1, 1, 9]);
    add_device_record(&repo, id, "kiosk-9", &served, 200);
    let other = approved_module(
        &repo,
        "鈴木",
        &template_of_seeds(&[8, 8, 7]),
        Some("kiosk-1"),
    );
    // 覚え: 本人 (1)・他の人だけ (7)・本人にも他の人にも合う (8)・ずれた位置の本人 (1)・空
    let study = crate::refine::synthetic_study(&[1], &[Some(1), Some(7), Some(8), Some(1), None]);

    let (status, v) = study_check(&repo, id, Some(b"kiosk-9"), &study).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    // 要約と点数は、本人の記録 (共通の記録と kiosk-9 の記録) に当てた値
    let base = template_of_seeds(&[8, 8, 8]);
    let ds = digests_and_scores(&study, &[&base, &served]);
    assert!(ds.iter().all(|(_, score)| score.is_some()), "{ds:?}");
    // 0 と 3 は同じ件 (ずれた位置に置いただけ) なので要約も同じ
    assert_eq!(ds[0], ds[3]);
    assert_ne!(ds[0].0, ds[1].0);
    assert_eq!(
        v,
        json!({
            "learned": 5,
            "entries": [
                { "index": 0, "owner_pass": true, "others": [], "digest": ds[0].0, "owner_score": ds[0].1 },
                { "index": 1, "owner_pass": false, "others": [other], "digest": ds[1].0, "owner_score": ds[1].1 },
                { "index": 2, "owner_pass": true, "others": [other], "digest": ds[2].0, "owner_score": ds[2].1 },
                { "index": 3, "owner_pass": true, "others": [], "digest": ds[3].0, "owner_score": ds[3].1 },
            ],
        })
    );
    // 書き換えない (履歴にも端末の記録にも書かない)
    assert!(repo.history.lock().unwrap().is_empty());
    {
        let devices = repo.device_records.lock().unwrap();
        assert_eq!(devices.len(), 1);
        assert_eq!(devices[0].record, served);
    }

    // 覚えの無い記録 (8156 バイトのまま) は 0 件
    let plain = crate::refine::synthetic_study(&[1], &[]);
    let (status, v) = study_check(&repo, id, Some(b"kiosk-9"), &plain).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v, json!({ "learned": 0, "entries": [] }));
}

#[tokio::test]
async fn study_check_checks_the_input_and_errors() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(&repo, "山田", &template_of_seeds(&[1, 1, 1]), None);
    let study = crate::refine::synthetic_study(&[1], &[Some(1)]);
    // X-Device-Id 無し
    assert_eq!(
        error_of(study_check(&repo, id, None, &study).await),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!("device_id_required")
        )
    );
    // base64 でない・覚え込みの記録として読めない
    assert_eq!(
        error_of(study_check(&repo, id, Some(b"kiosk-9"), "***").await),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!("invalid_module_record")
        )
    );
    assert_eq!(
        error_of(study_check(&repo, id, Some(b"kiosk-9"), "AAEC").await),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!("invalid_study_record")
        )
    );
    // 承認済みの module の行が無ければ rotate と同じ 409
    assert_eq!(
        error_of(study_check(&repo, Uuid::new_v4(), Some(b"kiosk-9"), &study).await),
        (StatusCode::CONFLICT, json!("no_approved_module_record"))
    );
    // 他の人が居なければ誰とも合わない
    let (status, v) = study_check(&repo, id, Some(b"kiosk-9"), &study).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let ds = digests_and_scores(&study, &[&template_of_seeds(&[1, 1, 1])]);
    assert_eq!(
        v["entries"],
        json!([{ "index": 0, "owner_pass": true, "others": [], "digest": ds[0].0, "owner_score": ds[0].1 }])
    );
    // 本人の記録が読めなければ、合格せず点数は null (要約は出す)
    let lone = Arc::new(FakeRepo::default());
    let unreadable = approved_module(&lone, "佐藤", "AAEC", None);
    let (status, v) = study_check(&lone, unreadable, Some(b"kiosk-9"), &study).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        v["entries"],
        json!([{ "index": 0, "owner_pass": false, "others": [], "digest": ds[0].0, "owner_score": null }])
    );
    // DB エラーは 500
    repo.fail.store(true, Ordering::SeqCst);
    assert_eq!(
        study_check(&repo, id, Some(b"kiosk-9"), &study).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    repo.fail.store(false, Ordering::SeqCst);
    repo.fail_device_list.store(true, Ordering::SeqCst);
    assert_eq!(
        study_check(&repo, id, Some(b"kiosk-9"), &study).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    repo.fail_device_list.store(false, Ordering::SeqCst);
    // 他の人の記録が読めず見比べられなければ 500 (「誰とも合わない」と取り違えない)
    approved_module(&repo, "鈴木", "AAEC", None);
    assert_eq!(
        error_of(study_check(&repo, id, Some(b"kiosk-9"), &study).await),
        (StatusCode::INTERNAL_SERVER_ERROR, json!("others_unchecked"))
    );
}

#[tokio::test]
async fn rotate_db_errors_are_500() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(&repo, "山田", &template_of_seeds(&[1, 2, 3]), None);
    let body = json!({ "record": template_of_seeds(&[11]) });
    repo.fail_device_list.store(true, Ordering::SeqCst);
    assert_eq!(
        rotate(&repo, id, Some(b"kiosk-9"), body.clone()).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    repo.fail_device_list.store(false, Ordering::SeqCst);
    repo.fail_device_upsert.store(true, Ordering::SeqCst);
    assert_eq!(
        rotate(&repo, id, Some(b"kiosk-9"), body.clone()).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    // 入れ替えられなかったら履歴も足さない
    assert!(repo.history.lock().unwrap().is_empty());
    repo.fail_device_upsert.store(false, Ordering::SeqCst);
    repo.fail.store(true, Ordering::SeqCst);
    assert_eq!(
        rotate(&repo, id, Some(b"kiosk-9"), body).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

// ---- 認証ログ (POST /vein/auth-shots・rejudge・GET) ----

const DEV: (&str, &[u8]) = ("x-user-developer", b"1");
const KIOSK: (&str, &[u8]) = ("x-device-id", b"kiosk-1");

/// 種 `seed` の 1 本撮りの記録 (生のテンプレートの base64)。
fn record_shot(seed: u64) -> String {
    template_of_seeds(&[seed])
}

/// 種 `seed` の 0xbdbd の特徴量 (base64)。
fn chara_shot(seed: u64) -> String {
    STANDARD.encode(synth::chara(seed))
}

/// 種 `seed` の特徴量の平面を、千分率 `per_mille` で画素ごとに反転したもの (base64)。
/// 130 だと種 7 の記録に `chara_verify` は規則 A で通すが、粗い比較の点数が上限を超える
/// (足した条件で落ちる撮影の代わり。実機の撮影は public のこの repo に置けない)。
fn noisy_chara_shot(seed: u64, per_mille: u64) -> String {
    STANDARD.encode(noisy_chara(seed, per_mille))
}

/// [`noisy_chara_shot`] の特徴量そのもの (記録に組むとき用)。
fn noisy_chara(seed: u64, per_mille: u64) -> Vec<u8> {
    let mut rec = synth::chara(seed);
    let mut s = 0x9e37_79b9_7f4a_7c15u64 | 1;
    for i in 0..usize::from(vein_match::WIDTH) * usize::from(vein_match::HEIGHT) {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        if s % 1000 < per_mille {
            rec[0x10 + i / 8] ^= 1 << (7 - i % 8);
        }
    }
    rec[2] = rec[4..].iter().fold(0u8, |a, &v| a.wrapping_add(v));
    rec
}

fn shot_body(employee_id: Uuid, shot: &str) -> Value {
    json!({
        "employee_id": employee_id,
        "shot": shot,
        "module": { "result": "IDENTIFIED", "slot": 12, "hit": "self", "score": 87, "thresholds": [62, 79, 81] },
        "firmware": "fw-1.2",
        "captured_at": "2026-11-04T01:02:03Z",
    })
}

async fn post_shot(repo: &Arc<FakeRepo>, body: Value) -> (StatusCode, Value) {
    call_full(repo, None, &[KIOSK], "POST", "/vein/auth-shots", body).await
}

async fn as_developer(
    repo: &Arc<FakeRepo>,
    method: &str,
    uri: &str,
    body: Value,
) -> (StatusCode, Value) {
    call_full(repo, Some("admin"), &[DEV], method, uri, body).await
}

/// 種 7 の記録 (3 件) を承認済みで持つ乗務員。
fn enrolled_7(repo: &FakeRepo) -> Uuid {
    approved_module(
        repo,
        "山田",
        &template_of_seeds(&[7, 7, 7]),
        Some("kiosk-1"),
    )
}

#[tokio::test]
async fn auth_shot_is_judged_against_the_served_record_and_stored_encrypted() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);

    // 生のテンプレートの撮影 (record)・同じ人 → match
    let shot = record_shot(7);
    let (status, v) = post_shot(&repo, shot_body(id, &shot)).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let j = &v["judgment"];
    assert_eq!(j["method"], "self");
    assert_eq!(j["result"], "match");
    assert_eq!(j["matched_employee_id"], id.to_string());
    assert_eq!(j["error"], Value::Null);
    assert_eq!(j["candidates"][0]["employee_id"], id.to_string());
    assert_eq!(j["candidates"][0]["matched"], true);
    assert_eq!(j["candidates"][0]["scores"].as_array().unwrap().len(), 3);
    // 通した規則が残る (同じ撮影なので A。CHANGE ではないので change は書かない)
    assert_eq!(j["candidates"][0]["rule"], "A", "{j}");
    assert_eq!(j["candidates"][0].get("change"), None);
    // 同じ撮影なので、記録の件の 1 本目とずれ 0・重なり全部で重なる
    assert_eq!(
        j["candidates"][0]["shift"],
        json!({ "entry": 6, "dx": 0, "dy": 0, "overlap": 1000, "overlap0": 1000 }),
        "{j}"
    );
    assert_eq!(j["logic_version"], auth_shots::logic_version());
    assert!(j["logic_version"]
        .as_str()
        .unwrap()
        .contains("chara_verify 55/55/75"));
    assert_eq!(v["id"], repo.shots.lock().unwrap()[0].0.id.to_string());

    // 0xbdbd の特徴量の撮影 (chara)・同じ人 → match、別の人 → nomatch
    let (status, v) = post_shot(&repo, shot_body(id, &chara_shot(7))).await;
    assert_eq!(
        (status, &v["judgment"]["result"]),
        (StatusCode::OK, &json!("match"))
    );
    let (status, v) = post_shot(&repo, shot_body(id, &chara_shot(99))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["judgment"]["result"], "nomatch");
    assert_eq!(v["judgment"]["matched_employee_id"], Value::Null);
    assert_eq!(v["judgment"]["candidates"][0]["matched"], false);
    assert_eq!(v["judgment"]["candidates"][0].get("rule"), None);

    // 保存したのは状態と暗号文 (平文の撮影ではない)。鍵で戻せる
    let shots = repo.shots.lock().unwrap();
    assert_eq!(shots.len(), 3);
    let (first, _) = &shots[0];
    assert_eq!(
        (first.shot_kind, first.device_id.as_str(), first.employee_id),
        ("record", "kiosk-1", id)
    );
    assert_eq!(first.firmware.as_deref(), Some("fw-1.2"));
    assert_eq!(
        (
            first.module_result.as_str(),
            first.module_slot,
            first.module_hit.as_str(),
            first.module_score
        ),
        ("IDENTIFIED", Some(12), "self", Some(87))
    );
    assert_eq!(first.module_thresholds, Some(vec![62, 79, 81]));
    assert_eq!(first.captured_at.to_rfc3339(), "2026-11-04T01:02:03+00:00");
    assert_ne!(first.shot_encrypted, shot);
    assert_eq!(
        alc_worker_crypto::secret::decrypt_secret(&first.shot_encrypted, TEST_KEY).unwrap(),
        shot
    );
    assert_eq!(shots[1].0.shot_kind, "chara");
    // 撮影 1 件に判定 2 行 (self と top10)
    assert_eq!(repo.judgments.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn auth_shot_pick_own_and_optional_fields() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    let mut body = shot_body(id, &chara_shot(7));
    body["pick"] = json!("own");
    body["module"] = json!({ "result": "NOMATCH", "slot": null, "hit": "none", "score": null, "thresholds": null });
    body["firmware"] = Value::Null;
    let (status, v) = post_shot(&repo, body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["judgment"]["result"], "match");
    {
        let shots = repo.shots.lock().unwrap();
        assert_eq!(shots[0].0.pick.as_deref(), Some("own"));
        assert_eq!(
            (
                shots[0].0.module_slot,
                shots[0].0.module_score,
                &shots[0].0.module_thresholds,
                &shots[0].0.firmware
            ),
            (None, None, &None, &None)
        );
    }
    // 古いアプリの pick は読んで捨てる (どの値でも 422 にせず、列には送られたまま書く)
    body["pick"] = json!("mix");
    let (status, v) = post_shot(&repo, body).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(repo.shots.lock().unwrap()[1].0.pick.as_deref(), Some("mix"));
}

#[tokio::test]
async fn auth_shot_rejects_bad_input_with_422_and_stores_nothing() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    let ok = shot_body(id, &chara_shot(7));

    // X-Device-Id 無し
    let (status, v) = call(&repo, "POST", "/vein/auth-shots", ok.clone()).await;
    assert_eq!(
        (status, v["error"].as_str()),
        (StatusCode::UNPROCESSABLE_ENTITY, Some("device_id_required"))
    );
    // X-Device-Id の形が違う
    let bad_device: (&str, &[u8]) = ("x-device-id", b"a b");
    let (status, v) = call_full(
        &repo,
        None,
        &[bad_device],
        "POST",
        "/vein/auth-shots",
        ok.clone(),
    )
    .await;
    assert_eq!(
        (status, v["error"].as_str()),
        (StatusCode::UNPROCESSABLE_ENTITY, Some("invalid_device_id"))
    );

    // module / firmware が CHECK の値でない
    let patch = |path: &str, value: Value| {
        let mut b = ok.clone();
        match path {
            "result" => b["module"]["result"] = value,
            "hit" => b["module"]["hit"] = value,
            "thresholds" => b["module"]["thresholds"] = value,
            _ => b["firmware"] = value,
        }
        b
    };
    for body in [
        patch("result", json!("MAYBE")),
        patch("hit", json!("mine")),
        patch("thresholds", json!([1, 2, 3, 4, 5, 6, 7, 8, 9])),
        patch("firmware", json!("x".repeat(65))),
    ] {
        let (status, v) = post_shot(&repo, body).await;
        assert_eq!(
            (status, v["error"].as_str()),
            (StatusCode::UNPROCESSABLE_ENTITY, Some("invalid_module"))
        );
    }

    // shot が base64 でない・どちらの形でもない・大きすぎる
    let mut magic_too_long = vec![0xbd, 0xbd];
    magic_too_long.resize(MAX_MODULE_RECORD_BYTES + 1, 0);
    for shot in [
        "not base64!".to_string(),
        STANDARD.encode(b"hello world"),
        STANDARD.encode(magic_too_long),
    ] {
        let (status, v) = post_shot(&repo, shot_body(id, &shot)).await;
        assert_eq!(
            (status, v["error"].as_str()),
            (StatusCode::UNPROCESSABLE_ENTITY, Some("invalid_shot")),
            "{shot:.20}"
        );
    }
    assert!(repo.shots.lock().unwrap().is_empty());
}

/// 覚え込みの記録の件 `index` を撮影として送る認証ログの本文 (`shot` の代わり)。
fn study_shot_body(employee_id: Uuid, study: &str, index: usize) -> Value {
    let mut body = shot_body(employee_id, "");
    let o = body.as_object_mut().unwrap();
    o.remove("shot");
    o.insert("study_record".into(), json!(study));
    o.insert("study_index".into(), json!(index));
    body
}

#[tokio::test]
async fn auth_shot_from_a_study_entry_is_stored_and_judged_like_a_shot() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    // 覚え: 他の指 (99)・空・本人 (7)・ずれた位置 (4 件目) の本人 (7)
    let study = crate::refine::synthetic_study(&[5], &[Some(99), None, Some(7), Some(7)]);
    for (index, result) in [(2, "match"), (3, "match"), (0, "nomatch")] {
        let (status, v) = post_shot(&repo, study_shot_body(id, &study, index)).await;
        assert_eq!(status, StatusCode::OK, "{v}");
        assert_eq!(v["judgment"]["result"], result, "{index}");
        assert_eq!(v["judgment_top10"]["method"], "top10");
    }
    // 件から組んだ 1 本撮りの記録を、shot と同じ形 (record) で暗号化して保存する。判定し直しも同じものを読む
    {
        let shots = repo.shots.lock().unwrap();
        assert_eq!(shots.len(), 3);
        let stored =
            alc_worker_crypto::secret::decrypt_secret(&shots[0].0.shot_encrypted, TEST_KEY)
                .unwrap();
        assert_eq!(stored, crate::refine::study_shot(&study, 2).unwrap());
        assert_eq!(shots[0].0.shot_kind, "record");
        assert_eq!(charas_of(&stored), charas_of(&record_shot(7)));
    }
    // 同じ 1 本を shot で送ったときと同じ判定になる
    let (_, by_shot) = post_shot(&repo, shot_body(id, &record_shot(7))).await;
    let (_, by_study) = post_shot(&repo, study_shot_body(id, &study, 2)).await;
    assert_eq!(
        by_shot["judgment"]["candidates"][0]["scores"],
        by_study["judgment"]["candidates"][0]["scores"]
    );
    assert_eq!(by_study["judgment"]["candidates"][0]["matched"], true);
}

#[tokio::test]
async fn auth_shot_needs_exactly_one_of_shot_and_study_entry_with_400() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    let study = crate::refine::synthetic_study(&[5], &[Some(7), None]);
    let with = |patch: &[(&str, Value)], drop_shot: bool| {
        let mut b = shot_body(id, &record_shot(7));
        let o = b.as_object_mut().unwrap();
        if drop_shot {
            o.remove("shot");
        }
        for (k, v) in patch {
            o.insert((*k).into(), v.clone());
        }
        b
    };
    let both = with(
        &[("study_record", json!(study)), ("study_index", json!(0))],
        false,
    );
    let neither = with(&[], true);
    let only_record = with(&[("study_record", json!(study))], true);
    let only_index = with(&[("study_index", json!(0))], true);
    for body in [both, neither, only_record, only_index] {
        assert_eq!(
            error_of(post_shot(&repo, body).await),
            (StatusCode::BAD_REQUEST, json!("shot_or_study_required"))
        );
    }
    // 件数以上・空の件 → 範囲外。覚え込みの記録として読めない → invalid_study_record
    for index in [1, 2, 9] {
        assert_eq!(
            error_of(post_shot(&repo, study_shot_body(id, &study, index)).await),
            (StatusCode::BAD_REQUEST, json!("study_index_out_of_range"))
        );
    }
    for bad in ["***", "AAEC"] {
        assert_eq!(
            error_of(post_shot(&repo, study_shot_body(id, bad, 0)).await),
            (StatusCode::BAD_REQUEST, json!("invalid_study_record"))
        );
    }
    assert!(repo.shots.lock().unwrap().is_empty());
}

#[tokio::test]
async fn auth_shot_without_a_usable_record_is_saved_as_an_error_judgment() {
    let repo = Arc::new(FakeRepo::default());
    // 承認済みの記録が無い乗務員
    let none = repo.add_employee("記録なし");
    let (status, v) = post_shot(&repo, shot_body(none, &chara_shot(7))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["judgment"]["result"], "error");
    assert_eq!(v["judgment"]["error"], "no_approved_record");
    assert_eq!(v["judgment"]["candidates"], json!([]));
    assert_eq!(repo.shots.lock().unwrap().len(), 1);

    // 記録が base64 として読めない
    let broken = approved_module(&repo, "壊れた記録", "!!!", Some("kiosk-1"));
    let (_, v) = post_shot(&repo, shot_body(broken, &chara_shot(7))).await;
    assert_eq!(v["judgment"]["error"], "unreadable_record");

    // 記録が照合に使えない形 (base64 としては読める)
    let garbage = approved_module(
        &repo,
        "読めない記録",
        &STANDARD.encode(b"garbage"),
        Some("kiosk-1"),
    );
    let (_, v) = post_shot(&repo, shot_body(garbage, &chara_shot(7))).await;
    assert_eq!(v["judgment"]["error"], "unreadable_record");

    // 記録が型の印だけで取り込めない
    let magic_only = approved_module(
        &repo,
        "印だけの記録",
        &STANDARD.encode([0xde, 0xed, 0xde, 0xed, 0, 0, 0, 0]),
        Some("kiosk-1"),
    );
    let (_, v) = post_shot(&repo, shot_body(magic_only, &chara_shot(7))).await;
    assert_eq!(v["judgment"]["error"], "unreadable_record");

    // 撮影が型の印だけで中身が読めない (record / chara)
    let id = enrolled_7(&repo);
    let mut template_like = vec![0xde, 0xed, 0xde, 0xed];
    template_like.resize(64, 0);
    let mut chara_like = vec![0xbd, 0xbd];
    chara_like.resize(0x448, 0);
    let (_, v) = post_shot(&repo, shot_body(id, &STANDARD.encode(template_like))).await;
    assert_eq!(v["judgment"]["error"], "unreadable_shot");
    let (_, v) = post_shot(&repo, shot_body(id, &STANDARD.encode(chara_like))).await;
    assert_eq!(v["judgment"]["error"], "unreadable_shot");
    assert_eq!(repo.shots.lock().unwrap().len(), 6);

    // 乗務員が居ない → 404 (何も保存しない)
    let (status, v) = post_shot(&repo, shot_body(Uuid::new_v4(), &chara_shot(7))).await;
    assert_eq!(
        (status, v["error"].as_str()),
        (StatusCode::NOT_FOUND, Some("employee_not_found"))
    );
    assert_eq!(repo.shots.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn auth_shot_needs_the_key_and_db_errors_are_500() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    let body = shot_body(id, &chara_shot(7));

    // 鍵が取れていなければ保存しない
    repo.no_key.store(true, Ordering::SeqCst);
    let (status, v) = post_shot(&repo, body.clone()).await;
    assert_eq!(
        (status, v["error"].as_str()),
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Some("encryption_key_missing")
        )
    );
    assert!(repo.shots.lock().unwrap().is_empty());
    repo.no_key.store(false, Ordering::SeqCst);

    repo.fail.store(true, Ordering::SeqCst);
    assert_eq!(
        post_shot(&repo, body.clone()).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    repo.fail.store(false, Ordering::SeqCst);
    repo.fail_device_list.store(true, Ordering::SeqCst);
    assert_eq!(
        post_shot(&repo, body.clone()).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    repo.fail_device_list.store(false, Ordering::SeqCst);
    repo.fail_shot_methods
        .lock()
        .unwrap()
        .push("insert_auth_shot");
    assert_eq!(
        post_shot(&repo, body).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert!(repo.shots.lock().unwrap().is_empty());
}

#[test]
fn needs_key_only_for_the_shot_writing_paths() {
    for (method, path, want) in [
        ("POST", "/vein/auth-shots", true),
        ("POST", "/api/vein/auth-shots", true),
        ("POST", "/api/vein/auth-shots/rejudge", true),
        ("GET", "/api/vein/auth-shots", false),
        ("GET", "/vein/auth-shots/rejudge", false),
        ("POST", "/vein/identify", false),
        ("POST", "/vein/templates/x/module/devices/rotate", false),
    ] {
        assert_eq!(auth_shots::needs_key(method, path), want, "{method} {path}");
    }
}

#[tokio::test]
async fn rejudge_adds_judgments_for_stored_shots_and_keeps_the_old_ones() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    post_shot(&repo, shot_body(id, &record_shot(7))).await;
    post_shot(&repo, shot_body(id, &chara_shot(99))).await;
    // 暗号文が読めない撮影も、error の判定として足す
    {
        let mut shots = repo.shots.lock().unwrap();
        let mut broken = shots[0].0.clone();
        broken.id = Uuid::new_v4();
        broken.shot_encrypted = "AAAA".to_string();
        let at = ts(2);
        shots.push((broken, at));
    }

    // 開発者だけ
    let uri = "/vein/auth-shots/rejudge";
    let (status, v) = call_full(&repo, Some("admin"), &[], "POST", uri, json!({})).await;
    assert_eq!(
        (status, v["error"].as_str()),
        (StatusCode::FORBIDDEN, Some("developer_only"))
    );
    let not_one: (&str, &[u8]) = ("x-user-developer", b"0");
    let (status, _) = call_full(&repo, Some("admin"), &[not_one], "POST", uri, json!({})).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = call(&repo, "POST", uri, json!({})).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(repo.judgments.lock().unwrap().len(), 4);

    let (status, v) = as_developer(&repo, "POST", uri, json!({})).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["judged"], 3);
    assert_eq!(v["logic_version"], auth_shots::logic_version());
    assert_eq!(v.get("more"), None);
    {
        let judgments = repo.judgments.lock().unwrap();
        assert_eq!(judgments.len(), 10);
        // 撮影ごとに self → top10 の順で足す
        let results: Vec<(&str, &str)> = judgments[4..]
            .iter()
            .map(|(_, j)| (j.method.as_str(), j.result.as_str()))
            .collect();
        assert_eq!(
            results,
            [
                ("self", "match"),
                ("top10", "match"),
                ("self", "nomatch"),
                ("top10", "nomatch"),
                ("self", "error"),
                ("top10", "error"),
            ]
        );
        assert_eq!(judgments[8].1.error.as_deref(), Some("unreadable_shot"));
        assert_eq!(judgments[9].1.error.as_deref(), Some("unreadable_shot"));
        assert_eq!(
            judgments[5].1.logic_version,
            auth_shots::logic_version_top10()
        );
    }
    assert_eq!(v["methods"], json!({ "self": 3, "top10": 3 }));
    {}

    // since 以降だけ (保存時刻 ts(1) 以降の 2 件)
    let (_, v) = as_developer(&repo, "POST", uri, json!({ "since": ts(1) })).await;
    assert_eq!(v["judged"], 2);
    // 行の pick で組む (body の pick は見ない)
    repo.shots.lock().unwrap()[0].0.pick = Some("own".to_string());
    let (_, v) = as_developer(&repo, "POST", uri, json!({ "pick": "x" })).await;
    assert_eq!(v["judged"], 3);
}

#[tokio::test]
async fn rejudge_caps_one_run_and_points_at_the_rest() {
    let repo = Arc::new(FakeRepo::default());
    let none = repo.add_employee("記録なし");
    let enc = alc_worker_crypto::secret::encrypt_secret(&chara_shot(7), TEST_KEY).unwrap();
    {
        let mut shots = repo.shots.lock().unwrap();
        for i in 0..=REJUDGE_LIMIT {
            let shot = NewAuthShot {
                id: Uuid::new_v4(),
                employee_id: none,
                device_id: "kiosk-1".to_string(),
                firmware: None,
                module_result: "NOMATCH".to_string(),
                module_slot: None,
                module_hit: "none".to_string(),
                module_score: None,
                module_thresholds: None,
                module_via: None,
                module_rule: None,
                module_fv_slot: None,
                module_fp_slot: None,
                module_fv_score: None,
                module_fv_employee_id: None,
                module_fp_employee_id: None,
                pick: None,
                enroll_encrypted: None,
                shot_kind: "chara",
                shot_encrypted: enc.clone(),
                captured_at: ts(0),
            };
            shots.push((shot, ts(i as i64)));
        }
    }
    let (status, v) = as_developer(&repo, "POST", "/vein/auth-shots/rejudge", json!({})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["judged"], REJUDGE_LIMIT);
    assert_eq!(v["more"], true);
    assert_eq!(v["next_since"], json!(ts(REJUDGE_LIMIT as i64 - 1)));
    // 続きは next_since から (同じ時刻の最後の 1 件はもう一度、残りの 1 件が加わる)
    let (_, v) = as_developer(
        &repo,
        "POST",
        "/vein/auth-shots/rejudge",
        json!({ "since": v["next_since"] }),
    )
    .await;
    assert_eq!(v["judged"], 2);
    assert_eq!(v.get("more"), None);
}

#[tokio::test]
async fn rejudge_needs_the_key_and_db_errors_are_500() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    post_shot(&repo, shot_body(id, &chara_shot(7))).await;
    let rejudge = |repo: Arc<FakeRepo>| async move {
        as_developer(&repo, "POST", "/vein/auth-shots/rejudge", json!({})).await
    };

    repo.no_key.store(true, Ordering::SeqCst);
    let (status, v) = rejudge(repo.clone()).await;
    assert_eq!(
        (status, v["error"].as_str()),
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Some("encryption_key_missing")
        )
    );
    repo.no_key.store(false, Ordering::SeqCst);

    repo.fail.store(true, Ordering::SeqCst);
    assert_eq!(
        rejudge(repo.clone()).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    repo.fail.store(false, Ordering::SeqCst);
    repo.fail_device_list.store(true, Ordering::SeqCst);
    assert_eq!(
        rejudge(repo.clone()).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    repo.fail_device_list.store(false, Ordering::SeqCst);
    for method in ["list_auth_shots", "insert_judgments"] {
        repo.fail_shot_methods.lock().unwrap().push(method);
        assert_eq!(
            rejudge(repo.clone()).await.0,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{method}"
        );
        repo.fail_shot_methods.lock().unwrap().clear();
    }
    assert_eq!(repo.judgments.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn list_auth_shots_is_developer_only_newest_first_and_never_returns_the_shot() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    for seed in [7, 99, 7] {
        post_shot(&repo, shot_body(id, &chara_shot(seed))).await;
    }
    let (status, v) = call_full(
        &repo,
        Some("admin"),
        &[],
        "GET",
        "/vein/auth-shots",
        Value::Null,
    )
    .await;
    assert_eq!(
        (status, v["error"].as_str()),
        (StatusCode::FORBIDDEN, Some("developer_only"))
    );

    let (status, v) = as_developer(&repo, "GET", "/vein/auth-shots", Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    let shots = v["shots"].as_array().unwrap();
    assert_eq!(shots.len(), 3);
    // 新しい順 (保存した順の逆)
    let stored: Vec<String> = repo
        .shots
        .lock()
        .unwrap()
        .iter()
        .rev()
        .map(|(s, _)| s.id.to_string())
        .collect();
    let listed: Vec<&str> = shots.iter().map(|s| s["id"].as_str().unwrap()).collect();
    assert_eq!(listed, stored);
    assert_eq!(shots[0]["judgment"]["result"], "match");
    assert_eq!(shots[1]["judgment"]["result"], "nomatch");
    assert_eq!(shots[0]["module_result"], "IDENTIFIED");
    assert_eq!(shots[0]["shot_kind"], "chara");
    assert_eq!(shots[0]["device_id"], "kiosk-1");
    assert!(shots
        .iter()
        .all(|s| s.get("shot").is_none() && s.get("shot_encrypted").is_none()));

    // limit は 1〜200 に収める
    for (query, want) in [
        ("limit=2", 2),
        ("limit=0", 1),
        ("limit=-5", 1),
        ("limit=9999", 3),
        ("", 3),
    ] {
        let uri = format!("/vein/auth-shots?{query}");
        let (_, v) = as_developer(&repo, "GET", &uri, Value::Null).await;
        assert_eq!(v["shots"].as_array().unwrap().len(), want, "{query}");
    }

    repo.fail_shot_methods
        .lock()
        .unwrap()
        .push("list_auth_shot_status");
    let (status, _) = as_developer(&repo, "GET", "/vein/auth-shots", Value::Null).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn purge_is_part_of_the_repo_contract() {
    let repo = FakeRepo::default();
    assert_eq!(repo.purge_auth_shots().await.unwrap(), 0);
    repo.fail_shot_methods
        .lock()
        .unwrap()
        .push("purge_auth_shots");
    assert!(repo.purge_auth_shots().await.is_err());
}

// ---- 認証ログの 1:N (method = top10) ----

/// 種 `seeds` それぞれの記録 (3 件) を承認済みで持つ乗務員を作る。
fn enrolled_seeds(repo: &FakeRepo, seeds: &[u64]) -> Vec<Uuid> {
    seeds
        .iter()
        .map(|&s| {
            approved_module(
                repo,
                &format!("乗務員{s}"),
                &template_of_seeds(&[s, s, s]),
                Some("kiosk-1"),
            )
        })
        .collect()
}

fn top10_of(v: &Value) -> &Value {
    &v["judgment_top10"]
}

#[tokio::test]
async fn top10_matches_the_one_person_who_passes() {
    let repo = Arc::new(FakeRepo::default());
    let ids = enrolled_seeds(&repo, &[7, 21, 33]);
    // 記録が読めない人は外して続ける
    approved_module(&repo, "壊れた記録", "!!!", Some("kiosk-1"));
    let (status, v) = post_shot(&repo, shot_body(ids[0], &chara_shot(7))).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    // self は今までどおり
    assert_eq!(v["judgment"]["method"], "self");
    assert_eq!(v["judgment"]["result"], "match");
    let t = top10_of(&v);
    assert_eq!(t["method"], "top10");
    assert_eq!(t["result"], "match", "{t}");
    assert_eq!(t["matched_employee_id"], ids[0].to_string());
    assert_eq!(t["logic_version"], auth_shots::logic_version_top10());
    assert!(t["logic_version"]
        .as_str()
        .unwrap()
        .contains("rank_top10 chara_verify"));
    let cands = t["candidates"].as_array().unwrap();
    assert_eq!(cands.len(), 3);
    for (i, c) in cands.iter().enumerate() {
        assert_eq!(c["rank"], i as u64 + 1);
        assert!(c["coarse"].is_u64());
        assert_eq!(c["scores"].as_array().unwrap().len(), 3);
    }
    let hits: Vec<&Value> = cands.iter().filter(|c| c["matched"] == true).collect();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["employee_id"], ids[0].to_string());
    // 通った候補だけに規則がある
    for c in cands {
        assert_eq!(c["matched"] == true, c.get("rule").is_some(), "{c}");
    }
    // 撮影 1 件に判定 2 行
    let judgments = repo.judgments.lock().unwrap();
    assert_eq!(judgments.len(), 2);
    assert_eq!(judgments[1].1.method, "top10");
}

#[tokio::test]
async fn top10_asks_again_when_two_people_pass_and_nomatch_when_nobody_does() {
    let repo = Arc::new(FakeRepo::default());
    // 同じ特徴量を 2 人に登録する
    let ids = enrolled_seeds(&repo, &[7, 7, 21]);
    let (_, v) = post_shot(&repo, shot_body(ids[0], &chara_shot(7))).await;
    let t = top10_of(&v);
    assert_eq!(t["result"], "again", "{t}");
    assert_eq!(t["matched_employee_id"], Value::Null);
    let hits = t["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["matched"] == true)
        .count();
    assert_eq!(hits, 2);

    let (_, v) = post_shot(&repo, shot_body(ids[0], &chara_shot(99))).await;
    let t = top10_of(&v);
    assert_eq!(t["result"], "nomatch", "{t}");
    assert_eq!(t["matched_employee_id"], Value::Null);
    assert_eq!(t["error"], Value::Null);
}

#[tokio::test]
async fn top10_is_an_error_without_usable_records_or_over_the_limit() {
    // 承認済みの記録が 1 つも無い / 全部読めない
    let repo = Arc::new(FakeRepo::default());
    let none = repo.add_employee("記録なし");
    let (_, v) = post_shot(&repo, shot_body(none, &chara_shot(7))).await;
    assert_eq!(top10_of(&v)["error"], "no_approved_record");
    assert_eq!(top10_of(&v)["result"], "error");
    approved_module(&repo, "壊れた記録", "!!!", Some("kiosk-1"));
    let (_, v) = post_shot(&repo, shot_body(none, &chara_shot(7))).await;
    assert_eq!(top10_of(&v)["error"], "no_approved_record");

    // 利用者数の上限を超える
    let records: Vec<(Uuid, String)> = (0..=MAX_TEMPLATES)
        .map(|_| (Uuid::new_v4(), "x".to_string()))
        .collect();
    assert_eq!(
        auth_shots::build_gallery(&records).err(),
        Some("too_many_templates")
    );
    let gallery = auth_shots::build_gallery(&records);
    let j = auth_shots::judge_top10(&gallery, None, true);
    assert_eq!(
        (j.result.as_str(), j.error.as_deref()),
        ("error", Some("too_many_templates"))
    );
}

#[tokio::test]
async fn list_returns_the_latest_judgment_of_each_method() {
    let repo = Arc::new(FakeRepo::default());
    let ids = enrolled_seeds(&repo, &[7, 21]);
    post_shot(&repo, shot_body(ids[0], &chara_shot(7))).await;
    let (_, v) = as_developer(&repo, "GET", "/vein/auth-shots", Value::Null).await;
    let s = &v["shots"][0];
    assert_eq!(s["judgment"]["method"], "self");
    assert_eq!(s["judgment_top10"]["method"], "top10");
    assert_eq!(s["judgment_top10"]["result"], "match");
}

// ---- 判定し直しは撮影したときの記録で ----

/// 乗務員の今の記録 (元の行) を種 `seed` のものに差し替える。
fn replace_current_record(repo: &FakeRepo, id: Uuid, seed: u64) {
    let mut rows = repo.rows.lock().unwrap();
    rows.iter_mut()
        .find(|r| r.employee_id == id)
        .unwrap()
        .template = template_of_seeds(&[seed, seed, seed]);
}

fn judged_by(repo: &FakeRepo, method: &str) -> Judgment {
    repo.judgments
        .lock()
        .unwrap()
        .iter()
        .rfind(|(_, j)| j.method == method)
        .unwrap()
        .1
        .clone()
}

#[tokio::test]
async fn rejudge_uses_the_record_saved_with_the_shot() {
    let repo = Arc::new(FakeRepo::default());
    let ids = enrolled_seeds(&repo, &[7, 21]);
    let (_, v) = post_shot(&repo, shot_body(ids[0], &chara_shot(7))).await;
    let before = v["judgment"]["candidates"][0]["scores"].clone();
    assert_eq!(v["judgment"]["result"], "match");

    // 保存したのは相手にした記録の暗号文
    {
        let shots = repo.shots.lock().unwrap();
        let enc = shots[0].0.enroll_encrypted.as_deref().unwrap();
        assert_eq!(
            alc_worker_crypto::secret::decrypt_secret(enc, TEST_KEY).unwrap(),
            template_of_seeds(&[7, 7, 7])
        );
    }

    // 今の記録が変わっても (照合が通った後に入れ替わる想定)、保存した記録で判定し直す
    replace_current_record(&repo, ids[0], 50);
    let (status, _) = as_developer(&repo, "POST", "/vein/auth-shots/rejudge", json!({})).await;
    assert_eq!(status, StatusCode::OK);
    let s = judged_by(&repo, "self");
    assert_eq!(s.result, "match");
    assert_eq!(json!(s.candidates[0].scores), before);
    assert_eq!(s.logic_version, auth_shots::logic_version());
    // top10 は本人の記録だけ保存したものに差し替わる (他人は今のまま)
    let t = judged_by(&repo, "top10");
    assert_eq!(t.result, "match");
    assert_eq!(t.matched_employee_id, Some(ids[0]));
    assert_eq!(t.logic_version, auth_shots::logic_version_top10());

    // 今の記録のままなら、同じ撮影は通らない (保存した記録を使う意味)
    let mut old = repo.shots.lock().unwrap()[0].0.clone();
    old.id = Uuid::new_v4();
    old.enroll_encrypted = None;
    repo.shots.lock().unwrap().push((old, ts(5)));

    // 本人の今の記録が消えていても、保存した記録で top10 の相手に加わる
    repo.rows
        .lock()
        .unwrap()
        .retain(|r| r.employee_id != ids[0]);
    as_developer(
        &repo,
        "POST",
        "/vein/auth-shots/rejudge",
        json!({ "since": ts(0) }),
    )
    .await;
    let judgments = repo.judgments.lock().unwrap();
    let first_pair: Vec<&Judgment> = judgments[judgments.len() - 4..judgments.len() - 2]
        .iter()
        .map(|(_, j)| j)
        .collect();
    assert_eq!(first_pair[1].result, "match");
}

#[tokio::test]
async fn rejudge_marks_rows_without_a_saved_record_as_judged_by_the_current_one() {
    let repo = Arc::new(FakeRepo::default());
    let ids = enrolled_seeds(&repo, &[7, 21]);
    post_shot(&repo, shot_body(ids[0], &chara_shot(7))).await;
    repo.shots.lock().unwrap()[0].0.enroll_encrypted = None;
    replace_current_record(&repo, ids[0], 50);
    as_developer(&repo, "POST", "/vein/auth-shots/rejudge", json!({})).await;
    let s = judged_by(&repo, "self");
    let t = judged_by(&repo, "top10");
    // 今の記録 (種 50) で判定するので通らず、印が付く
    assert_eq!(s.result, "nomatch");
    assert_eq!(
        s.logic_version,
        format!("{} current-enroll", auth_shots::logic_version())
    );
    assert_eq!(
        t.logic_version,
        format!("{} current-enroll", auth_shots::logic_version_top10())
    );
    assert_eq!(t.result, "nomatch");

    // 保存した記録も今の記録も無い行は no_approved_record
    repo.rows
        .lock()
        .unwrap()
        .retain(|r| r.employee_id != ids[0]);
    as_developer(&repo, "POST", "/vein/auth-shots/rejudge", json!({})).await;
    assert_eq!(
        judged_by(&repo, "self").error.as_deref(),
        Some("no_approved_record")
    );
}

#[tokio::test]
async fn rejudge_with_an_unreadable_saved_record_is_an_error() {
    let repo = Arc::new(FakeRepo::default());
    let ids = enrolled_seeds(&repo, &[7]);
    post_shot(&repo, shot_body(ids[0], &chara_shot(7))).await;
    repo.shots.lock().unwrap()[0].0.enroll_encrypted = Some("AAAA".to_string());
    as_developer(&repo, "POST", "/vein/auth-shots/rejudge", json!({})).await;
    for method in ["self", "top10"] {
        let j = judged_by(&repo, method);
        assert_eq!(
            (j.result.as_str(), j.error.as_deref()),
            ("error", Some("unreadable_enroll")),
            "{method}"
        );
    }
}

#[tokio::test]
async fn auth_shot_without_a_record_saves_no_snapshot_and_the_list_only_says_whether_there_is_one()
{
    let repo = Arc::new(FakeRepo::default());
    let none = repo.add_employee("記録なし");
    post_shot(&repo, shot_body(none, &chara_shot(7))).await;
    assert!(repo.shots.lock().unwrap()[0].0.enroll_encrypted.is_none());
    let ids = enrolled_seeds(&repo, &[7]);
    post_shot(&repo, shot_body(ids[0], &chara_shot(7))).await;
    let (_, v) = as_developer(&repo, "GET", "/vein/auth-shots", Value::Null).await;
    assert_eq!(v["shots"][0]["has_enroll_snapshot"], true);
    assert_eq!(v["shots"][1]["has_enroll_snapshot"], false);
    assert!(v["shots"]
        .as_array()
        .unwrap()
        .iter()
        .all(|s| s.get("enroll_encrypted").is_none()));
}

// ---- 端末ごとの承認と自動承認 (Refs ippoan/alc-app-s3#352、migration 210) ----

/// `X-Device-Id` つきで、記録 `record` を `PUT /vein/templates/{id}/module` (登録)。
async fn register_from(
    repo: &Arc<FakeRepo>,
    id: Uuid,
    device: &[u8],
    record: &str,
) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{id}/module");
    call_full(
        repo,
        None,
        &[("x-device-id", device)],
        "PUT",
        &uri,
        json!({ "record": record, "consent_version": CONSENT }),
    )
    .await
}

/// 端末ごとの記録の承認待ちを、運行管理者として承認する (`device_id` つき)。
async fn approve_device_by_employee(
    repo: &Arc<FakeRepo>,
    id: Uuid,
    approver: Uuid,
    updated_at: &Value,
    device: &str,
) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{id}/approve-by-employee");
    let body =
        json!({ "approver_employee_id": approver, "updated_at": updated_at, "device_id": device });
    call(repo, "POST", &uri, body).await
}

#[tokio::test]
async fn register_on_another_device_auto_approves_when_4_of_the_entries_match() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);

    // 承認済みの記録 (種 7) と同じ指の 6 件 → 全部合う → その端末の記録として自動承認
    let (status, v) =
        register_from(&repo, id, b"bp-1", &template_of_seeds(&[7, 7, 7, 7, 7, 7])).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["device_record"], true);
    assert_eq!(v["approved"], true);
    assert_eq!(v["auto_approved"], true);
    assert_eq!(v["matched"], 6);
    assert_eq!(v["entries"], 6);
    // 乗務員の記録は承認済みのまま (承認待ちにしない・上書きしない)
    assert!(!repo.pending.lock().unwrap().contains(&id));
    assert_eq!(repo.template_of(id), template_of_seeds(&[7, 7, 7]));
    let (_, pending) = call(&repo, "GET", "/vein/module-templates/pending", Value::Null).await;
    assert_eq!(
        pending["templates"].as_array().unwrap().len(),
        0,
        "{pending}"
    );
    // その端末には、その端末の記録を選んで配る
    let (_, served) = get_modules_query(&repo, b"bp-1", "pick=own").await;
    assert_eq!(
        served["templates"][0]["record"],
        template_of_seeds(&[7, 7, 7, 7, 7, 7])
    );
    assert_eq!(served["templates"][0]["source"], "own");
}

#[tokio::test]
async fn register_on_another_device_that_does_not_match_waits_for_that_device_only() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    let manager = approved_manager(&repo, "運行管理者").await;

    // 合うのは 3 件 (種 7) だけ → その端末の記録だけ承認待ち
    let fresh = template_of_seeds(&[7, 7, 7, 8, 9, 10]);
    let (status, v) = register_from(&repo, id, b"bp-1", &fresh).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["device_record"], true);
    assert_eq!(v["approved"], false);
    assert_eq!(v["auto_approved"], false);
    assert_eq!(v["matched"], 3);
    assert!(!repo.pending.lock().unwrap().contains(&id));

    // 承認待ちの一覧にその端末つきで出る
    let (_, pending) = call(&repo, "GET", "/vein/module-templates/pending", Value::Null).await;
    let rows = pending["templates"].as_array().unwrap();
    assert_eq!(rows.len(), 1, "{pending}");
    assert_eq!(rows[0]["employee_id"], id.to_string());
    assert_eq!(rows[0]["device_id"], "bp-1");
    // 承認待ちの間は、その端末にも承認済みの記録 (乗務員の記録) を配る
    let (_, served) = get_modules_query(&repo, b"bp-1", "pick=own").await;
    assert_eq!(
        served["templates"][0]["record"],
        template_of_seeds(&[7, 7, 7])
    );

    // 別の端末・古い版では承認できない
    let at = rows[0]["updated_at"].clone();
    let (status, _) = approve_device_by_employee(&repo, id, manager, &at, "kiosk-9").await;
    assert_eq!(status, StatusCode::CONFLICT);
    // その端末で承認すると、その端末の記録を配る
    let (status, v) = approve_device_by_employee(&repo, id, manager, &at, "bp-1").await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{v}");
    let (_, pending) = call(&repo, "GET", "/vein/module-templates/pending", Value::Null).await;
    assert_eq!(pending["templates"].as_array().unwrap().len(), 0);
    let (_, served) = get_modules_query(&repo, b"bp-1", "pick=own").await;
    assert_eq!(served["templates"][0]["record"], fresh);
}

/// 端末ごとの記録の承認待ちを、管理者のログインで承認する (`device_id` つき)。運行管理者が席で承認できない人
/// (本人が唯一の運行管理者など) の分を管理画面から承認するため。管理者でなければ 403、端末・版が違えば 409
#[tokio::test]
async fn admin_approves_the_pending_record_of_one_device() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    let fresh = template_of_seeds(&[7, 7, 7, 8, 9, 10]);
    let (status, v) = register_from(&repo, id, b"bp-1", &fresh).await;
    assert_eq!(
        (status, &v["approved"]),
        (StatusCode::OK, &json!(false)),
        "{v}"
    );
    let (_, pending) = call(&repo, "GET", "/vein/module-templates/pending", Value::Null).await;
    let at = pending["templates"][0]["updated_at"].clone();

    let uri = format!("/vein/templates/{id}/approve");
    let body = |device: &str| json!({ "updated_at": at, "device_id": device });
    // 管理者でなければ承認できない
    let (status, _) = call_as(&repo, None, "POST", &uri, body("bp-1")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // 別の端末では承認できない (乗務員の記録は承認済みなので、device_id 無しも 409)
    let (status, _) = call_as(&repo, Some("admin"), "POST", &uri, body("kiosk-9")).await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _) = call_as(
        &repo,
        Some("admin"),
        "POST",
        &uri,
        json!({ "updated_at": at }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    // その端末を指すと承認され、その端末の記録を配る
    let (status, v) = call_as(&repo, Some("admin"), "POST", &uri, body("bp-1")).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{v}");
    let (_, pending) = call(&repo, "GET", "/vein/module-templates/pending", Value::Null).await;
    assert_eq!(pending["templates"].as_array().unwrap().len(), 0);
    let (_, served) = get_modules_query(&repo, b"bp-1", "pick=own").await;
    assert_eq!(served["templates"][0]["record"], fresh);
    // 2 回目は承認待ちでないので 409
    let (status, _) = call_as(&repo, Some("admin"), "POST", &uri, body("bp-1")).await;
    assert_eq!(status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn register_on_device_db_error_is_500() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    repo.fail_device_list.store(true, Ordering::SeqCst);
    let (status, _) = register_from(&repo, id, b"bp-1", &template_of_seeds(&[7, 7, 7, 7])).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    repo.fail_device_list.store(false, Ordering::SeqCst);
    repo.fail_device_upsert.store(true, Ordering::SeqCst);
    let (status, _) = register_from(&repo, id, b"bp-1", &template_of_seeds(&[7, 7, 7, 7])).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn register_without_an_approved_record_is_still_a_pending_employee_record() {
    let repo = Arc::new(FakeRepo::default());
    let id = repo.add_employee("山田");
    let (status, v) = register_from(&repo, id, b"bp-1", &template_of_seeds(&[7, 7, 7])).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert!(v.get("device_record").is_none(), "{v}");
    assert!(repo.pending.lock().unwrap().contains(&id));
}

// --- 登録時の見比べ (near) と本人の 1:1 の照合 (verify-shot) ---

/// `PUT /vein/templates/{id}/module` を端末の鍵つきで叩く。
async fn put_module_on_device(repo: &Arc<FakeRepo>, id: Uuid, record: &str) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{id}/module");
    call_full(
        repo,
        None,
        &[KIOSK],
        "PUT",
        &uri,
        json!({ "record": record, "consent_version": CONSENT }),
    )
    .await
}

#[tokio::test]
async fn first_registration_returns_the_other_people_who_match_without_changing_anything() {
    let repo = Arc::new(FakeRepo::default());
    // 誰も居ない・読めない記録: 空
    let alone = repo.add_employee("新人");
    let (status, v) = put_module(&repo, alone, &template_of_seeds(&[7, 7, 7])).await;
    assert_eq!((status, &v["near"]), (StatusCode::OK, &json!([])));
    let other = enrolled_7(&repo);
    let (_, v) = put_module(&repo, alone, "AAEC").await;
    assert_eq!(v["near"], json!([]));
    // 別の人の指 (合わない): 空
    let (_, v) = put_module(&repo, alone, &template_of_seeds(&[99, 99, 99])).await;
    assert_eq!(v["near"], json!([]));
    // 同じ指: 近い人として返る。承認待ちのまま・既存の項目はそのまま
    let (status, v) = put_module(&repo, alone, &template_of_seeds(&[7, 7, 7])).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["employee_id"], alone.to_string());
    assert!(v["updated_at"].is_string());
    let near = v["near"].as_array().unwrap();
    assert_eq!(near.len(), 1, "{v}");
    assert_eq!(near[0]["employee_id"], other.to_string());
    assert_eq!(near[0]["scores"].as_array().unwrap().len(), 3);
    assert!(near[0]["rule"].is_string() && near[0]["coarse"].is_number());
    assert!(repo.pending.lock().unwrap().contains(&alone));
    // 自分自身は含めない
    assert!(!near.iter().any(|n| n["employee_id"] == alone.to_string()));
}

#[tokio::test]
async fn near_lists_at_most_three_people_closest_first() {
    let repo = Arc::new(FakeRepo::default());
    for name in ["a", "b", "c", "d"] {
        approved_module(&repo, name, &template_of_seeds(&[7, 7, 7]), None);
    }
    let me = repo.add_employee("新人");
    let (_, v) = put_module(&repo, me, &template_of_seeds(&[7, 7, 7])).await;
    let near = v["near"].as_array().unwrap();
    assert_eq!(near.len(), 3);
    let coarse: Vec<u64> = near.iter().map(|n| n["coarse"].as_u64().unwrap()).collect();
    assert!(coarse.windows(2).all(|w| w[0] <= w[1]), "{coarse:?}");
}

#[tokio::test]
async fn registration_on_a_device_also_returns_near() {
    let repo = Arc::new(FakeRepo::default());
    let other = enrolled_7(&repo);
    let me = approved_module(
        &repo,
        "本人",
        &template_of_seeds(&[5, 5, 5]),
        Some("kiosk-1"),
    );
    // 承認済みの記録がある乗務員の、端末での登録 (register_on_device)
    let (status, v) = put_module_on_device(&repo, me, &template_of_seeds(&[7, 7, 7])).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["device_record"], true);
    assert_eq!(v["near"][0]["employee_id"], other.to_string(), "{v}");
    // 端末ごとの登録の口
    let (status, v) = put_device(&repo, me, Some(b"kiosk-2"), &template_of_seeds(&[7, 7, 7])).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["near"][0]["employee_id"], other.to_string(), "{v}");
    assert_eq!(v["updated_at"].is_string(), true);
}

async fn verify_shot(repo: &Arc<FakeRepo>, id: Uuid, shot: &str) -> (StatusCode, Value) {
    call_full(
        repo,
        None,
        &[],
        "POST",
        "/vein/verify-shot",
        json!({ "employee_id": id, "shot": shot }),
    )
    .await
}

#[tokio::test]
async fn verify_shot_matches_only_the_named_person_and_saves_nothing() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    let (status, v) = verify_shot(&repo, id, &record_shot(7)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["matched"], true);
    assert_eq!(v["rule"], "A");
    assert_eq!(v["scores"].as_array().unwrap().len(), 3);
    let (_, v) = verify_shot(&repo, id, &chara_shot(7)).await;
    assert_eq!((&v["matched"], &v["coarse"]), (&json!(true), &json!(0)));
    // 別の指: 不一致でも点数は返す
    let (_, v) = verify_shot(&repo, id, &chara_shot(99)).await;
    assert_eq!((&v["matched"], &v["rule"]), (&json!(false), &Value::Null));
    assert_eq!(v["scores"].as_array().unwrap().len(), 3);
    // chara_verify は通すが粗い比較が遠い撮影: 規則と点数は返すが、通さない
    let (_, v) = verify_shot(&repo, id, &noisy_chara_shot(7, 130)).await;
    assert_eq!((&v["matched"], &v["rule"]), (&json!(false), &json!("A")));
    assert!(v["scores"][2].as_u64().unwrap() >= u64::from(auth_shots::STRICT_S2_MIN));
    assert!(v["coarse"].as_u64().unwrap() > u64::from(auth_shots::STRICT_COARSE_MAX));
    // 認証ログの判定 (self と top10) も同じ条件で不一致にする
    let (status, v) = post_shot(&repo, shot_body(id, &noisy_chara_shot(7, 130))).await;
    assert_eq!(status, StatusCode::OK);
    for j in [&v["judgment"], &v["judgment_top10"]] {
        assert_eq!(
            (&j["result"], &j["matched_employee_id"]),
            (&json!("nomatch"), &Value::Null)
        );
        assert_eq!(
            (&j["candidates"][0]["matched"], &j["candidates"][0]["rule"]),
            (&json!(false), &json!("A"))
        );
        assert_eq!(
            j["candidates"][0]["coarse"],
            v["judgment"]["candidates"][0]["coarse"]
        );
    }
    repo.shots.lock().unwrap().clear();
    // 端末ごとの承認済みの記録でも通る
    add_device_record(&repo, id, "kiosk-2", &template_of_seeds(&[42, 42, 42]), 5);
    let (_, v) = verify_shot(&repo, id, &chara_shot(42)).await;
    assert_eq!(v["matched"], true);
    // 記録が無い人
    let (_, v) = verify_shot(&repo, Uuid::new_v4(), &chara_shot(7)).await;
    assert_eq!(
        v,
        json!({ "matched": false, "rule": null, "scores": null, "coarse": null })
    );
    // 形の違う撮影は 422、DB の失敗は 500
    let (status, v) = verify_shot(&repo, id, "not base64!").await;
    assert_eq!(
        (status, v["error"].as_str()),
        (StatusCode::UNPROCESSABLE_ENTITY, Some("invalid_shot"))
    );
    assert!(repo.shots.lock().unwrap().is_empty());
    repo.fail.store(true, Ordering::SeqCst);
    let (status, _) = verify_shot(&repo, id, &chara_shot(7)).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn auth_shot_keeps_the_layer_columns_and_lists_them() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    let mut body = shot_body(id, &chara_shot(7));
    body["module"]["via"] = json!("FP");
    body["module"]["rule"] = json!("C");
    body["module"]["fv_slot"] = json!(12);
    body["module"]["fp_slot"] = json!(34);
    body["module"]["fv_score"] = json!(41);
    let other = Uuid::new_v4();
    body["module"]["fv_employee_id"] = json!(id);
    body["module"]["fp_employee_id"] = json!(other);
    assert_eq!(post_shot(&repo, body).await.0, StatusCode::OK);
    // 古い端末 (項目なし) は null
    assert_eq!(
        post_shot(&repo, shot_body(id, &chara_shot(7))).await.0,
        StatusCode::OK
    );
    // 2 つの層が当てた枠の持ち主はそのまま保存する (古い端末は None)
    let owners: Vec<(Option<Uuid>, Option<Uuid>)> = repo
        .shots
        .lock()
        .unwrap()
        .iter()
        .map(|(s, _)| (s.module_fv_employee_id, s.module_fp_employee_id))
        .collect();
    assert_eq!(owners, vec![(Some(id), Some(other)), (None, None)]);
    let (_, v) = as_developer(&repo, "GET", "/vein/auth-shots", Value::Null).await;
    let shots = v["shots"].as_array().unwrap();
    let with = shots.iter().find(|s| s["module_via"] == "FP").unwrap();
    assert_eq!(
        (
            &with["module_rule"],
            &with["module_fv_slot"],
            &with["module_fp_slot"],
            &with["module_fv_score"]
        ),
        (&json!("C"), &json!(12), &json!(34), &json!(41))
    );
    let without = shots.iter().find(|s| s["module_via"].is_null()).unwrap();
    assert!(without["module_rule"].is_null() && without["module_fv_score"].is_null());
}

// ---- 日報メール (report) ----

use crate::report::{
    self, DeviceLabels, Enrolled, Facts, Mail, MailError, Mailer, SharedDeviceLabels, SharedMailer,
};

/// 送ったメールを覚える偽の送り手。`fail_to` の宛先だけ失敗する。
#[derive(Default)]
struct FakeMailer {
    sent: Mutex<Vec<Mail>>,
    fail_to: Option<&'static str>,
}

impl Mailer for FakeMailer {
    fn send<'a>(
        &'a self,
        mail: &'a Mail,
    ) -> futures_util::future::BoxFuture<'a, Result<(), MailError>> {
        Box::pin(async move {
            if self.fail_to == Some(mail.to.as_str()) {
                return Err(MailError("send"));
            }
            self.sent.lock().unwrap().push(mail.clone());
            Ok(())
        })
    }
}

/// 決まった端末名を返し、引かれた回数 (テナントごと) を数える偽の引き手。`names` が None なら引けない
#[derive(Default)]
struct FakeLabels {
    names: Option<Vec<(&'static str, &'static str)>>,
    calls: Mutex<Vec<Uuid>>,
}

impl DeviceLabels for FakeLabels {
    fn labels(
        &self,
        tenant_id: Uuid,
    ) -> futures_util::future::BoxFuture<'_, Option<std::collections::HashMap<String, String>>>
    {
        Box::pin(async move {
            self.calls.lock().unwrap().push(tenant_id);
            self.names.as_ref().map(|n| {
                n.iter()
                    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                    .collect()
            })
        })
    }
}

fn facts_for(emails: &[&str]) -> Facts {
    Facts {
        emails: emails.iter().map(|e| (*e).to_owned()).collect(),
        ..Default::default()
    }
}

fn logger() -> (Arc<Mutex<Vec<String>>>, impl Fn(&str) + Send + Sync) {
    let lines = Arc::new(Mutex::new(Vec::new()));
    let sink = lines.clone();
    (lines, move |m: &str| {
        sink.lock().unwrap().push(m.to_owned())
    })
}

fn now() -> DateTime<Utc> {
    "2026-11-09T22:00:00Z".parse().unwrap()
}

#[tokio::test]
async fn report_run_sends_one_mail_per_recipient_and_skips_tenants_without() {
    let repo = FakeRepo::default();
    let (with, without, broken) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    *repo.report_tenants.lock().unwrap() = vec![with, without];
    repo.report_facts
        .lock()
        .unwrap()
        .push((with, facts_for(&["a@example.com", "b@example.com"])));
    let mailer = Arc::new(FakeMailer {
        fail_to: Some("b@example.com"),
        ..Default::default()
    });
    let (lines, log) = logger();
    let shared: SharedMailer = mailer.clone();
    let summary = report::run(&repo, Some(shared), None, &log, now())
        .await
        .unwrap();
    assert_eq!(
        summary,
        report::ReportSummary {
            tenants: 2,
            skipped: 1,
            lookup_failed: 0,
            sent: 1,
            failed: 1
        }
    );
    // 警告が無い日も送る。件名は前日 (11/9) の日付
    {
        let sent = mailer.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].subject, "指静脈の日報 (11/9)");
        assert!(sent[0].body.contains("警告はありません"));
    }
    // ログは固定の語だけ (宛先を出さない)
    let lines = lines.lock().unwrap().join("\n");
    assert!(lines.contains("report send failed: send"), "{lines}");
    assert!(!lines.contains("example.com"), "{lines}");

    // 引きの失敗は数えて続ける
    repo.fail_report.lock().unwrap().push("facts");
    *repo.report_tenants.lock().unwrap() = vec![broken];
    let shared: SharedMailer = mailer.clone();
    let summary = report::run(&repo, Some(shared), None, &log, now())
        .await
        .unwrap();
    assert_eq!(
        (summary.tenants, summary.lookup_failed, summary.sent),
        (1, 1, 0)
    );
}

#[tokio::test]
async fn report_run_stops_without_a_mailer_or_a_tenant_list() {
    let repo = FakeRepo::default();
    let (lines, log) = logger();
    assert!(report::run(&repo, None, None, &log, now()).await.is_none());
    repo.fail_report.lock().unwrap().push("tenants");
    let shared: SharedMailer = Arc::new(FakeMailer::default());
    assert!(report::run(&repo, Some(shared), None, &log, now())
        .await
        .is_none());
    let lines = lines.lock().unwrap().join("\n");
    assert!(
        lines.contains("no mailer") && lines.contains("list failed"),
        "{lines}"
    );
}

/// 前日に登録された記録 1 件 (`device_id` はその記録を撮った端末)
fn enrolled_on(name: &str, device_id: Option<&str>) -> Enrolled {
    Enrolled {
        employee_id: Uuid::new_v4(),
        name: name.to_owned(),
        per_device: device_id.is_some(),
        record: template_of_seeds(&[5, 5, 5]),
        device_id: device_id.map(str::to_owned),
    }
}

#[tokio::test]
async fn report_run_looks_up_device_names_only_when_a_record_has_a_device() {
    let repo = FakeRepo::default();
    let (with_device, without_device, nothing) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    *repo.report_tenants.lock().unwrap() = vec![with_device, without_device, nothing];
    let mut facts = facts_for(&["a@example.com"]);
    facts.enrolled = vec![
        enrolled_on("山田 太郎", Some("kiosk-1")),
        enrolled_on("鈴木 花子", Some("kiosk-2")),
    ];
    repo.report_facts.lock().unwrap().push((with_device, facts));
    let mut facts = facts_for(&["a@example.com"]);
    facts.enrolled = vec![enrolled_on("山田 太郎", None)];
    repo.report_facts
        .lock()
        .unwrap()
        .push((without_device, facts));
    repo.report_facts
        .lock()
        .unwrap()
        .push((nothing, facts_for(&["a@example.com"])));
    let labels = Arc::new(FakeLabels {
        names: Some(vec![("kiosk-1", "テスト端末 1")]),
        ..Default::default()
    });
    let shared_labels: SharedDeviceLabels = labels.clone();
    let shared: SharedMailer = Arc::new(FakeMailer::default());
    let (_, log) = logger();
    let summary = report::run(&repo, Some(shared), Some(shared_labels), &log, now())
        .await
        .unwrap();
    assert_eq!(summary.sent, 3);
    // 端末の id のある記録が在るテナントだけ、1 回だけ引く
    assert_eq!(*labels.calls.lock().unwrap(), vec![with_device]);
}

#[tokio::test]
async fn report_test_send_is_admin_only_and_marks_the_subject() {
    let repo = Arc::new(FakeRepo::default());
    let uri = "/vein/daily-report-test";
    // admin 以外 403 (AuthUser 無しも)
    let (status, _) = call_as(&repo, None, "POST", uri, json!({})).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = call_as(&repo, Some("user"), "POST", uri, json!({})).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // 送り手が無い 503
    let (status, v) = call_as(&repo, Some("admin"), "POST", uri, json!({})).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::SERVICE_UNAVAILABLE, &json!("mail_unavailable"))
    );
    // 宛先が 0 (グループが無いも) 409
    let mailer = Arc::new(FakeMailer::default());
    let shared: SharedMailer = mailer.clone();
    *repo.mailer.lock().unwrap() = Some(shared);
    let (status, v) = call_as(&repo, Some("admin"), "POST", uri, json!({})).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::CONFLICT, &json!("no_recipients"))
    );
    // 引きの失敗 500
    repo.fail_report.lock().unwrap().push("facts");
    let (status, _) = call_as(&repo, Some("admin"), "POST", uri, json!({})).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    repo.fail_report.lock().unwrap().clear();
    // 送った 200: 件名に [テスト] が付く
    repo.report_facts
        .lock()
        .unwrap()
        .push((Uuid::nil(), facts_for(&["a@example.com"])));
    let (status, v) = call_as(&repo, Some("admin"), "POST", uri, json!({})).await;
    assert_eq!(
        (status, v),
        (StatusCode::OK, json!({ "sent": 1, "failed": 0 }))
    );
    let sent = mailer.sent.lock().unwrap();
    assert!(
        sent[0].subject.starts_with("[テスト] 指静脈の日報 ("),
        "{}",
        sent[0].subject
    );
}

// --- 開発者の日報の口 (GET /vein/daily-report・POST /vein/daily-report/send。Refs ippoan/alc-vein-worker#51) ---

/// 開発者のヘッダだけで叩く (AuthUser は付けない)。
async fn as_dev_only(
    repo: &Arc<FakeRepo>,
    method: &str,
    uri: &str,
    body: Value,
) -> (StatusCode, Value) {
    call_full(repo, None, &[DEV], method, uri, body).await
}

/// 日本時間の今日の日付 (YYYY-MM-DD)。日報の口が受ける日付はこれより前だけ
fn japan_today() -> chrono::NaiveDate {
    (Utc::now() + chrono::Duration::hours(9)).date_naive()
}

/// 宛先 `emails` と、`name` さんの照合で 2 つの見方が割れた回 1 件を材料にする (本文に名前が出る)。
fn report_facts_with(repo: &FakeRepo, emails: &[&str], name: &str) {
    let mut facts = facts_for(emails);
    facts.shots = 1;
    facts.mismatches.push(report::Mismatch {
        at: now(),
        name: name.to_owned(),
        fv_slot: 1,
        fp_slot: 2,
        fv_score: None,
        via: None,
        rule: None,
        hit: "self".to_owned(),
        fv_owner: report::Owner::Unknown,
        fp_owner: report::Owner::Unknown,
    });
    repo.report_facts.lock().unwrap().push((Uuid::nil(), facts));
}

#[tokio::test]
async fn daily_report_routes_are_developer_only() {
    let repo = Arc::new(FakeRepo::default());
    let mailer = Arc::new(FakeMailer::default());
    let shared: SharedMailer = mailer.clone();
    *repo.mailer.lock().unwrap() = Some(shared);
    report_facts_with(&repo, &["a@example.com"], "山田 太郎");
    for (method, uri) in [
        ("GET", "/vein/daily-report"),
        ("POST", "/vein/daily-report/send"),
    ] {
        // 管理者でも開発者のヘッダが無ければ 403
        let (status, v) = call_as(&repo, Some("admin"), method, uri, json!({})).await;
        assert_eq!(
            (status, &v["error"]),
            (StatusCode::FORBIDDEN, &json!("developer_only"))
        );
        let not_one: (&str, &[u8]) = ("x-user-developer", b"0");
        let (status, _) = call_full(&repo, None, &[not_one], method, uri, json!({})).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
    assert!(mailer.sent.lock().unwrap().is_empty());
}

#[tokio::test]
async fn daily_report_preview_returns_the_mail_without_sending() {
    let repo = Arc::new(FakeRepo::default());
    let mailer = Arc::new(FakeMailer::default());
    let shared: SharedMailer = mailer.clone();
    *repo.mailer.lock().unwrap() = Some(shared);
    // 宛先が 0 でも 200 (recipients: 0)
    let (status, v) = as_dev_only(&repo, "GET", "/vein/daily-report", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["recipients"], 0);

    report_facts_with(&repo, &["a@example.com", "b@example.com"], "山田 太郎");
    // day を省くと前日
    let yesterday = japan_today() - chrono::Duration::days(1);
    let (status, v) = as_dev_only(&repo, "GET", "/vein/daily-report", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["day"], yesterday.to_string());
    assert_eq!(v["recipients"], 2);
    let subject = v["subject"].as_str().unwrap();
    assert!(
        subject.starts_with("指静脈の日報 (") && !subject.contains("[テスト]"),
        "{subject}"
    );
    assert!(v["body"].as_str().unwrap().contains("山田 太郎"), "{v}");
    // アドレスは返さない
    assert!(!v.to_string().contains("example.com"), "{v}");
    // day を指定するとその日
    let (status, v) = as_dev_only(
        &repo,
        "GET",
        "/vein/daily-report?day=2026-11-09",
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["day"], "2026-11-09");
    assert_eq!(v["subject"], "指静脈の日報 (11/9)");
    // 不正な day・今日以降は 400
    let today = japan_today().to_string();
    for day in ["2026-11-31", "yesterday", today.as_str()] {
        let uri = format!("/vein/daily-report?day={day}");
        let (status, v) = as_dev_only(&repo, "GET", &uri, Value::Null).await;
        assert_eq!(
            (status, &v["error"]),
            (StatusCode::BAD_REQUEST, &json!("bad_day"))
        );
    }
    // 送らない
    assert!(mailer.sent.lock().unwrap().is_empty());
    // 引きの失敗 500
    repo.fail_report.lock().unwrap().push("facts");
    let (status, _) = as_dev_only(&repo, "GET", "/vein/daily-report", Value::Null).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn daily_report_send_marks_the_subject_and_counts() {
    let repo = Arc::new(FakeRepo::default());
    let uri = "/vein/daily-report/send";
    // 送り手が無い 503
    let (status, v) = as_dev_only(&repo, "POST", uri, json!({})).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::SERVICE_UNAVAILABLE, &json!("mail_unavailable"))
    );
    // 宛先が 0 は 409
    let mailer = Arc::new(FakeMailer {
        fail_to: Some("b@example.com"),
        ..Default::default()
    });
    let shared: SharedMailer = mailer.clone();
    *repo.mailer.lock().unwrap() = Some(shared);
    let (status, v) = as_dev_only(&repo, "POST", uri, json!({})).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::CONFLICT, &json!("no_recipients"))
    );
    // 不正な day・読めない body は 400
    for body in [
        json!({ "day": "2026/11/09" }),
        json!({ "day": 9 }),
        json!([1]),
    ] {
        let (status, v) = as_dev_only(&repo, "POST", uri, body).await;
        assert_eq!(
            (status, &v["error"]),
            (StatusCode::BAD_REQUEST, &json!("bad_day"))
        );
    }
    // 送った 200: 宛先ごとの成否を数え、件名に [テスト] が付く
    report_facts_with(&repo, &["a@example.com", "b@example.com"], "鈴木 花子");
    let (status, v) = as_dev_only(&repo, "POST", uri, json!({ "day": "2026-11-09" })).await;
    assert_eq!(
        (status, v),
        (
            StatusCode::OK,
            json!({ "day": "2026-11-09", "sent": 1, "failed": 1 })
        )
    );
    {
        let sent = mailer.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].subject, "[テスト] 指静脈の日報 (11/9)");
        assert!(sent[0].body.contains("鈴木 花子"));
    }
    // day を省く ({}・null・空の body) と前日
    let yesterday = (japan_today() - chrono::Duration::days(1)).to_string();
    for body in [json!({}), Value::Null] {
        let (status, v) = as_dev_only(&repo, "POST", uri, body).await;
        assert_eq!(status, StatusCode::OK, "{v}");
        assert_eq!(v["day"], yesterday);
    }
    let state = VeinState {
        templates: repo.clone(),
        auth_shot_key: None,
        mailer: repo.mailer.lock().unwrap().clone(),
        labels: repo.labels.lock().unwrap().clone(),
    };
    let app = tenant_router()
        .with_state(state)
        .layer(Extension(TenantId(Uuid::nil())));
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header(DEV.0, DEV.1)
        .body(Body::empty())
        .unwrap();
    let res = app.oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(mailer.sent.lock().unwrap().len(), 4);
}

// --- 自動承認の点検 (GET /vein/devices/approval-check) ---

#[tokio::test]
async fn register_on_device_that_also_matches_another_person_waits_for_approval() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    let other = approved_module(&repo, "佐藤", &template_of_seeds(&[8, 8, 8]), None);
    // 佐藤は端末ごとの記録も持つ (同じ件を 2 回数えない)
    add_device_record(&repo, other, "kiosk-2", &template_of_seeds(&[8, 8, 8]), 150);

    // 本人 (種 7) に 4 件合うが、2 件が他の人 (種 8) に合う → 自動承認せず、その端末の記録だけ承認待ち
    let mixed = template_of_seeds(&[7, 7, 7, 7, 8, 8]);
    let (status, v) = register_from(&repo, id, b"bp-1", &mixed).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["device_record"], true);
    assert_eq!(v["approved"], false);
    assert_eq!(v["auto_approved"], false);
    assert_eq!(v["matched"], 4);
    assert_eq!(v["auto_approve_blocked"], "near_other");
    assert_eq!(v["others_people"], 1);
    assert_eq!(v["others_matched"], 2);
    assert_eq!(v.get("others_error"), None);
    // 誰に合ったかは、今までどおり near に出る
    assert_eq!(v["near"][0]["employee_id"], other.to_string());
    let (_, pending) = call(&repo, "GET", "/vein/module-templates/pending", Value::Null).await;
    let rows = pending["templates"].as_array().unwrap();
    assert_eq!(rows.len(), 1, "{pending}");
    assert_eq!(rows[0]["device_id"], "bp-1");
    // 乗務員の記録は承認済みのまま
    assert!(!repo.pending.lock().unwrap().contains(&id));

    // 他の人に 1 件だけ合っても止める
    let one = template_of_seeds(&[7, 7, 7, 7, 7, 8]);
    let (_, v) = register_from(&repo, id, b"bp-2", &one).await;
    assert_eq!(
        (
            &v["auto_approved"],
            &v["auto_approve_blocked"],
            &v["others_matched"]
        ),
        (&json!(false), &json!("near_other"), &json!(1)),
        "{v}"
    );

    // 本人だけに合う登録は、他の人が居ても今までどおり自動承認 (足したフィールドは付かない)
    let (_, v) = register_from(&repo, id, b"bp-3", &template_of_seeds(&[7, 7, 7, 7, 7, 7])).await;
    assert_eq!(v["auto_approved"], true, "{v}");
    assert_eq!(v.get("auto_approve_blocked"), None);
    assert_eq!(v.get("others_people"), None);
    assert_eq!(v.get("others_matched"), None);

    // 本人の側が届かない登録は、他の人と見比べずに承認待ち (他の人に合う件が在っても数は付かない)
    let (_, v) = register_from(&repo, id, b"bp-4", &template_of_seeds(&[7, 7, 7, 8, 8, 8])).await;
    assert_eq!(
        (&v["auto_approved"], &v["auto_approve_blocked"]),
        (&json!(false), &json!("too_few_matches")),
        "{v}"
    );
    assert_eq!(v.get("others_people"), None);
}

#[tokio::test]
async fn register_on_device_waits_for_approval_when_others_cannot_be_checked() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    // 他の人の承認済みの記録が 1 件も読めない → 見比べられない → 止める側に倒す
    approved_module(&repo, "佐藤", "AAEC", None);

    let (status, v) =
        register_from(&repo, id, b"bp-1", &template_of_seeds(&[7, 7, 7, 7, 7, 7])).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["matched"], 6);
    assert_eq!(v["approved"], false);
    assert_eq!(v["auto_approved"], false);
    assert_eq!(v["auto_approve_blocked"], "others_check_failed");
    assert_eq!(v["others_error"], "no_approved_record");
    assert_eq!(v.get("others_people"), None);
    let (_, pending) = call(&repo, "GET", "/vein/module-templates/pending", Value::Null).await;
    assert_eq!(
        pending["templates"].as_array().unwrap().len(),
        1,
        "{pending}"
    );
}

const CHECK_URI: &str = "/vein/devices/approval-check";

/// 自動で承認された端末ごとの記録を、時刻を指定して直接置く。
fn add_auto_approved(repo: &FakeRepo, id: Uuid, device: &str, record: &str, at: i64) {
    add_device_record(repo, id, device, record, at);
    repo.set_device_approval(id, device, DeviceApproval::AutoApproved);
}

/// 承認待ちの端末ごとの記録を、時刻を指定して直接置く。
fn add_pending(repo: &FakeRepo, id: Uuid, device: &str, record: &str, at: i64) {
    add_device_record(repo, id, device, record, at);
    repo.set_device_approval(id, device, DeviceApproval::Pending);
}

/// 種 7 に `chara_verify` は通すが、粗い比較が上限を超える 6 件の記録。
fn noisy_record_of_7() -> String {
    matcher::enroll_template(&vec![noisy_chara(7, 130); 6]).unwrap()
}

#[tokio::test]
async fn approval_check_is_developer_only_and_db_error_is_500() {
    let repo = Arc::new(FakeRepo::default());
    let (status, v) = call_as(&repo, Some("admin"), "GET", CHECK_URI, Value::Null).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::FORBIDDEN, &json!("developer_only"))
    );
    // 端末ごとの記録が 1 件も無い: 空
    let (status, v) = as_developer(&repo, "GET", CHECK_URI, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["records"], json!([]));
    assert_eq!(v["min_matches"], 4);
    assert_eq!(v["logic_version"], auth_shots::logic_version());
    assert!(v["since"].is_string());
    assert_eq!(v.get("more"), None);
    // 読めない since は 400
    let uri = format!("{CHECK_URI}?since=yesterday");
    let (status, _) = as_developer(&repo, "GET", &uri, Value::Null).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    repo.fail_device_list.store(true, Ordering::SeqCst);
    let (status, _) = as_developer(&repo, "GET", CHECK_URI, Value::Null).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    repo.fail.store(true, Ordering::SeqCst);
    let (status, _) = as_developer(&repo, "GET", CHECK_URI, Value::Null).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn approval_check_recounts_auto_approved_records_with_the_strict_line() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);

    // 同じ指の 6 件: 前の線でも今の線でも 6 件合う
    let (_, v) = register_from(&repo, id, b"bp-1", &template_of_seeds(&[7, 7, 7, 7, 7, 7])).await;
    assert_eq!(v["auto_approved"], true, "{v}");
    // chara_verify は通すが粗い比較が遠い 6 件: 自動承認はされるが、今の線では 1 件も合わない
    let (_, v) = register_from(&repo, id, b"bp-2", &noisy_record_of_7()).await;
    assert_eq!(
        (&v["auto_approved"], &v["matched"]),
        (&json!(true), &json!(6)),
        "{v}"
    );
    // 合わなかった登録 (承認待ち) も点検に出る
    let (_, v) = register_from(&repo, id, b"bp-3", &template_of_seeds(&[8, 9, 10, 11])).await;
    assert_eq!(v["auto_approved"], false, "{v}");

    // since を付けない (直近 24 時間)
    let (status, v) = as_developer(&repo, "GET", CHECK_URI, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let rows = v["records"].as_array().unwrap();
    assert_eq!(rows.len(), 3, "{v}");
    let (clean, noisy, waiting) = (&rows[0], &rows[1], &rows[2]);
    assert_eq!(clean["employee_id"], id.to_string());
    assert_eq!(clean["device_id"], "bp-1");
    assert_eq!(clean["status"], "auto_approved");
    assert!(clean["approved_at"].is_string());
    assert_eq!(clean["approved_at"], clean["updated_at"]);
    // 自動承認の行には、止まる理由は付けない
    assert_eq!(clean.get("auto_approve_blocked"), None);
    // 相手は乗務員の記録だけ (自分自身と、後から預かった bp-2 は外す)
    assert_eq!(clean["compared"], 1);
    assert_eq!(clean["verified"], json!({ "matched": 6, "entries": 6 }));
    assert_eq!(clean["passes"], json!({ "matched": 6, "entries": 6 }));
    assert_eq!(clean["auto_approve_now"], true);
    assert_eq!(clean["others"], json!([]));
    // bp-2 の相手は乗務員の記録と、先に預かった bp-1
    assert_eq!(noisy["device_id"], "bp-2");
    assert_eq!(noisy["compared"], 2);
    assert_eq!(noisy["verified"], json!({ "matched": 6, "entries": 6 }));
    assert_eq!(noisy["passes"], json!({ "matched": 0, "entries": 6 }));
    // 本人の側は前の線で数える (今の線の 0 件では止めない)。他の人は居ない
    assert_eq!(noisy["auto_approve_now"], true);
    assert_eq!(noisy.get("others_error"), None);
    // 承認待ちの行: 承認の時刻は無く、今の判定で止まる理由が付く。相手は乗務員の記録と、先に預かった bp-1・bp-2
    assert_eq!(waiting["device_id"], "bp-3");
    assert_eq!(waiting["status"], "pending");
    assert!(waiting["updated_at"].is_string());
    assert_eq!(waiting["approved_at"], Value::Null);
    assert_eq!(waiting["compared"], 3);
    assert_eq!(waiting["verified"], json!({ "matched": 0, "entries": 4 }));
    assert_eq!(waiting["auto_approve_now"], false);
    assert_eq!(waiting["auto_approve_blocked"], "too_few_matches");
    assert_eq!(waiting["others"], json!([]));
    // 記録そのものは返さない
    assert!(!v.to_string().contains(&noisy_record_of_7()));
    assert_eq!(clean.get("record"), None);

    // 先の since には出ない
    let uri = format!("{CHECK_URI}?since=2999-01-01T00:00:00Z");
    let (_, v) = as_developer(&repo, "GET", &uri, Value::Null).await;
    assert_eq!(v["records"], json!([]));
    assert_eq!(v["since"], "2999-01-01T00:00:00Z");
}

#[tokio::test]
async fn approval_check_lists_other_people_the_record_passes_against() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    // 他の人 (種 8)。端末ごとの記録も持つ (同じ件を 2 回数えない)
    let other = approved_module(&repo, "佐藤", &template_of_seeds(&[8, 8, 8]), None);
    add_device_record(&repo, other, "kiosk-2", &template_of_seeds(&[8, 8, 8]), 150);
    // 種 7 が 2 件・種 8 が 4 件の記録が、山田の端末ごとの記録として自動承認されている
    let mixed = template_of_seeds(&[7, 7, 8, 8, 8, 8]);
    add_auto_approved(&repo, id, "bp-1", &mixed, 200);
    // 乗務員の記録が無い (消えた) 人の行は、他の人との見比べだけ返す (誰とも合わない指)
    let gone = repo.add_employee("退職");
    add_auto_approved(&repo, gone, "bp-9", &template_of_seeds(&[9, 9, 9, 9]), 300);

    let uri = format!("{CHECK_URI}?since=2020-01-01T00:00:00Z");
    let (status, v) = as_developer(&repo, "GET", &uri, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let rows = v["records"].as_array().unwrap();
    assert_eq!(rows.len(), 3, "{v}");
    // 佐藤の端末ごとの記録 (自動承認でない承認済み) も、預かった時刻の順で先頭に載る
    let (manual, rows) = (&rows[0], &rows[1..]);
    assert_eq!(
        (&manual["employee_id"], &manual["device_id"]),
        (&json!(other), &json!("kiosk-2"))
    );
    assert_eq!(manual["status"], "manual");
    assert!(manual["approved_at"].is_string());
    assert_eq!(manual["verified"], json!({ "matched": 3, "entries": 3 }));
    assert_eq!(manual.get("auto_approve_blocked"), None);
    assert_eq!(rows[0]["status"], "auto_approved");
    assert_eq!(rows[0]["verified"], json!({ "matched": 2, "entries": 6 }));
    assert_eq!(rows[0]["passes"], json!({ "matched": 2, "entries": 6 }));
    assert_eq!(rows[0]["auto_approve_now"], false);
    assert_eq!(
        rows[0]["others"],
        json!([{ "employee_id": other, "matched": 4 }])
    );
    assert_eq!(rows[0].get("others_error"), None);
    // 承認済みの行には、今の判定で止まるとしても理由は付けない (付けるのは承認待ちの行だけ)
    assert_eq!(rows[0].get("auto_approve_blocked"), None);
    assert_eq!(rows[1]["employee_id"], gone.to_string());
    assert_eq!(rows[1]["error"], "no_approved_record");
    assert_eq!(rows[1].get("passes"), None);
    assert_eq!(rows[1]["others"], json!([]));
}

#[tokio::test]
async fn approval_check_uses_the_same_rule_as_registration() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    // 前に自動で承認された記録: 本人に 4 件合うが、2 件は後から承認された他の人 (種 8) にも合う
    add_auto_approved(
        &repo,
        id,
        "bp-1",
        &template_of_seeds(&[7, 7, 7, 7, 8, 8]),
        200,
    );
    // 同じ記録が別の端末では承認待ち、同じ指だけの 6 件も承認待ち (運行管理者がまだ承認していない)
    add_pending(
        &repo,
        id,
        "seat-1",
        &template_of_seeds(&[7, 7, 7, 7, 8, 8]),
        210,
    );
    add_pending(&repo, id, "seat-2", &template_of_seeds(&[7; 6]), 220);
    let other = approved_module(&repo, "佐藤", &template_of_seeds(&[8, 8, 8]), None);
    let uri = format!("{CHECK_URI}?since=2020-01-01T00:00:00Z");
    let (_, v) = as_developer(&repo, "GET", &uri, Value::Null).await;
    let row = &v["records"][0];
    assert_eq!(
        row["verified"],
        json!({ "matched": 4, "entries": 6 }),
        "{v}"
    );
    assert_eq!(
        row["others"],
        json!([{ "employee_id": other, "matched": 2 }])
    );
    assert_eq!(row["auto_approve_now"], false);
    assert_eq!(row.get("auto_approve_blocked"), None);
    // 承認待ちの行には、登録と同じ判定の理由が付く: 他の人に合う
    let near = &v["records"][1];
    assert_eq!(
        (&near["device_id"], &near["status"], &near["approved_at"]),
        (&json!("seat-1"), &json!("pending"), &Value::Null),
        "{v}"
    );
    assert_eq!(near["auto_approve_now"], false);
    assert_eq!(near["auto_approve_blocked"], "near_other");
    assert_eq!(near["others"], row["others"]);
    // 今の判定なら通る承認待ちには、理由を付けない (相手は乗務員の記録と bp-1。承認待ちの seat-1 は相手にしない)
    let fine = &v["records"][2];
    assert_eq!(
        (&fine["device_id"], &fine["status"], &fine["compared"]),
        (&json!("seat-2"), &json!("pending"), &json!(2)),
        "{v}"
    );
    assert_eq!(fine["verified"], json!({ "matched": 6, "entries": 6 }));
    assert_eq!(fine["auto_approve_now"], true);
    assert_eq!(fine.get("auto_approve_blocked"), None);

    // 他の人の記録が読めないときは、見比べられなかった理由を出して止める側
    repo.rows.lock().unwrap().retain(|r| r.employee_id != other);
    approved_module(&repo, "鈴木", "AAEC", None);
    let (_, v) = as_developer(&repo, "GET", &uri, Value::Null).await;
    let row = &v["records"][0];
    assert_eq!(row["others"], json!([]), "{v}");
    assert_eq!(row["others_error"], "no_approved_record");
    assert_eq!(row["auto_approve_now"], false);
    for n in [1, 2] {
        let waiting = &v["records"][n];
        assert_eq!(waiting["auto_approve_blocked"], "others_check_failed");
        assert_eq!(waiting["others_error"], "no_approved_record");
    }
}

#[tokio::test]
async fn approval_check_stops_at_the_limit_and_says_where_to_continue() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    let record = template_of_seeds(&[7]);
    // 自動承認・承認待ち・それ以外の承認済みを混ぜても、預かった時刻の順に 1 本の列で送る
    for n in 0..=super::APPROVAL_CHECK_LIMIT as i64 {
        let add = [add_auto_approved, add_pending, add_device_record][n as usize % 3];
        add(&repo, id, &format!("bp-{n}"), &record, 200 + n);
    }
    let uri = format!("{CHECK_URI}?since=2020-01-01T00:00:00Z");
    let (_, v) = as_developer(&repo, "GET", &uri, Value::Null).await;
    assert_eq!(
        v["records"].as_array().unwrap().len(),
        super::APPROVAL_CHECK_LIMIT
    );
    assert_eq!(v["more"], true);
    let statuses: Vec<&str> = v["records"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["status"].as_str().unwrap())
        .collect();
    assert_eq!(statuses[..3], ["auto_approved", "pending", "manual"]);
    let next = v["next_since"].as_str().unwrap();
    // 続きは残りの 1 件
    let uri = format!("{CHECK_URI}?since={next}");
    let (_, v) = as_developer(&repo, "GET", &uri, Value::Null).await;
    let rows = v["records"].as_array().unwrap();
    assert_eq!(rows.len(), 1, "{v}");
    assert_eq!(
        rows[0]["device_id"],
        format!("bp-{}", super::APPROVAL_CHECK_LIMIT)
    );
    assert_eq!(v.get("more"), None);
}

#[test]
fn counting_entries_needs_readable_records() {
    let good = template_of_seeds(&[7, 7, 7]);
    assert_eq!(
        auth_shots::count_passing_entries(&good, &good),
        Some((3, 3))
    );
    // 相手が読めない・記録が base64 でない・テンプレートでない
    assert_eq!(auth_shots::count_passing_entries(&good, "AAEC"), None);
    assert_eq!(auth_shots::count_passing_entries("***", &good), None);
    assert_eq!(auth_shots::count_passing_entries("AAEC", &good), None);
    let others = vec![(Uuid::new_v4(), good.clone())];
    // 他の人が居なければ、記録が読めなくても「合う人は居ない」
    assert_eq!(auth_shots::passing_others(&good, &[]), Ok(vec![]));
    assert_eq!(auth_shots::passing_others("AAEC", &[]), Ok(vec![]));
    // 確かめられないときは理由: 記録が読めない・相手が 1 件も読めない・相手が多すぎる
    assert_eq!(
        auth_shots::passing_others("AAEC", &others),
        Err("unreadable_record")
    );
    let broken = vec![(Uuid::new_v4(), "AAEC".to_owned())];
    assert_eq!(
        auth_shots::passing_others(&good, &broken),
        Err("no_approved_record")
    );
    let crowd = vec![(Uuid::new_v4(), String::new()); matcher::MAX_TEMPLATES + 1];
    assert_eq!(
        auth_shots::passing_others(&good, &crowd),
        Err("too_many_templates")
    );
    // 記録の件の特徴量が壊れていて判定できない (template_to_charas は中身を検査しない)
    let t = STANDARD.decode(&good).unwrap();
    let (_, mut plain) = vein_match_search::parse_template(&t).unwrap();
    plain[0x40 + 2] = plain[0x40 + 2].wrapping_add(1);
    let broken_entry =
        STANDARD.encode(vein_match_search::build_template(&plain, 0, 1, &[]).unwrap());
    assert_eq!(
        auth_shots::passing_others(&broken_entry, &others),
        Err("unreadable_entry")
    );
    // 多い順
    let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
    let others = vec![
        (a, template_of_seeds(&[8, 8, 8])),
        (b, template_of_seeds(&[7, 7, 7])),
    ];
    assert_eq!(
        auth_shots::passing_others(&template_of_seeds(&[7, 7, 8]), &others),
        Ok(vec![(b, 2), (a, 1)])
    );
}

// ---- 重複の通知と、端末ごとに一時的に外す印 (Refs ippoan/alc-app#745) ----

/// `POST /vein/enroll-collisions` を端末の鍵で (`device` があれば `X-Device-Id` つきで) 叩く。
async fn post_collision(
    repo: &Arc<FakeRepo>,
    device: Option<&[u8]>,
    body: Value,
) -> (StatusCode, Value) {
    let headers: Vec<(&str, &[u8])> = device.map(|d| ("x-device-id", d)).into_iter().collect();
    call_full(
        repo,
        None,
        &headers,
        "POST",
        "/vein/enroll-collisions",
        body,
    )
    .await
}

fn collision(a: Uuid, b: Uuid) -> Value {
    json!({ "enrolling_employee_id": a, "colliding_employee_id": b, "module_id": 12 })
}

#[tokio::test]
async fn enroll_collision_checks_the_input_and_mails_the_report_group_once_a_day() {
    let repo = Arc::new(FakeRepo::default());
    let a = repo.add_employee("山田 太郎");
    let b = repo.add_employee("鈴木\n花子");
    // 端末が無い 400、端末の形が違う 422
    let (status, v) = post_collision(&repo, None, collision(a, b)).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::BAD_REQUEST, &json!("device_id_required"))
    );
    let (status, v) = post_collision(&repo, Some(b"a b"), collision(a, b)).await;
    assert_eq!(
        (status, &v["error"]),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            &json!("invalid_device_id")
        )
    );
    // 同じ人 400
    let (status, v) = post_collision(&repo, Some(b"kiosk-1"), collision(a, a)).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::BAD_REQUEST, &json!("same_employee"))
    );
    // 送り手が無い 503
    let (status, v) = post_collision(&repo, Some(b"kiosk-1"), collision(a, b)).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::SERVICE_UNAVAILABLE, &json!("mail_unavailable"))
    );
    let mailer = Arc::new(FakeMailer::default());
    let shared: SharedMailer = mailer.clone();
    *repo.mailer.lock().unwrap() = Some(shared);
    // どちらかが社員でない 404
    for (x, y) in [(a, Uuid::new_v4()), (Uuid::new_v4(), b)] {
        let (status, v) = post_collision(&repo, Some(b"kiosk-1"), collision(x, y)).await;
        assert_eq!(
            (status, &v["error"]),
            (StatusCode::NOT_FOUND, &json!("employee_not_found"))
        );
    }
    // 宛先が無い: 送らず、印も付けない
    let (status, v) = post_collision(&repo, Some(b"kiosk-1"), collision(a, b)).await;
    assert_eq!(
        (status, v),
        (
            StatusCode::OK,
            json!({ "sent": false, "reason": "no_recipients" })
        )
    );
    assert!(repo.collision_notices.lock().unwrap().is_empty());
    // 送る (宛先ごとに 1 通)
    *repo.recipients.lock().unwrap() = vec!["a@example.com".into(), "b@example.com".into()];
    let (status, v) = post_collision(&repo, Some(b"kiosk-1"), collision(a, b)).await;
    assert_eq!(
        (status, v),
        (
            StatusCode::OK,
            json!({ "sent": true, "delivered": 2, "failed": 0 })
        )
    );
    {
        let sent = mailer.sent.lock().unwrap();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0].subject, "指静脈の登録が他の人の登録と一致しました");
        let expected = format!(
            "山田 太郎 さんの指静脈を登録しようとしたところ、鈴木 花子 さんの登録と一致して登録できませんでした (端末 kiosk-1)。\
             鈴木 花子 さんの記録が合っていない可能性があります。\
             この端末で 鈴木 花子 さんを一時除外すると、山田 太郎 さんを登録できます。\
             鈴木 花子 さんには次にこの端末で本人確認したときに再登録を案内します。\n\n\
             https://alc.ippoan.org/admin/vein-exclusions?employee_id={b}&device_id=kiosk-1&from={a}\n"
        );
        assert_eq!(sent[0].body, expected);
        assert!(!sent[0].body.contains("試験") && !sent[0].body.contains("開発"));
    }
    // 同じ組と端末は 24 時間に 1 通
    let (status, v) = post_collision(&repo, Some(b"kiosk-1"), collision(a, b)).await;
    assert_eq!(
        (status, v),
        (
            StatusCode::OK,
            json!({ "sent": false, "reason": "throttled" })
        )
    );
    assert_eq!(mailer.sent.lock().unwrap().len(), 2);
    // 端末が違えば送る
    let (_, v) = post_collision(&repo, Some(b"kiosk-2"), collision(a, b)).await;
    assert_eq!(v["sent"], true);
    // DB エラー 500
    repo.fail_exclusion_methods
        .lock()
        .unwrap()
        .push("claim_collision_notice");
    let (status, _) = post_collision(&repo, Some(b"kiosk-3"), collision(a, b)).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn enroll_collision_reports_sends_that_failed() {
    let repo = Arc::new(FakeRepo::default());
    let a = repo.add_employee("山田");
    let b = repo.add_employee("鈴木");
    let shared: SharedMailer = Arc::new(FakeMailer {
        fail_to: Some("a@example.com"),
        ..Default::default()
    });
    *repo.mailer.lock().unwrap() = Some(shared);
    *repo.recipients.lock().unwrap() = vec!["a@example.com".into()];
    let (status, v) = post_collision(&repo, Some(b"kiosk-1"), collision(a, b)).await;
    assert_eq!(
        (status, v),
        (
            StatusCode::OK,
            json!({ "sent": false, "delivered": 0, "failed": 1 })
        )
    );
}

/// 管理者として `POST /vein/device-exclusions`。
async fn exclude(repo: &Arc<FakeRepo>, employee_id: Uuid, device: &str) -> (StatusCode, Value) {
    let body = json!({ "employee_id": employee_id, "device_id": device });
    call_as(repo, Some("admin"), "POST", "/vein/device-exclusions", body).await
}

#[tokio::test]
async fn device_exclusions_are_admin_only_and_upsert_list_and_delete() {
    let repo = Arc::new(FakeRepo::default());
    let id = repo.add_employee("鈴木");
    let uri = "/vein/device-exclusions";
    let body =
        json!({ "employee_id": id, "device_id": "kiosk-1", "reason": "山田さんの登録と一致" });
    // 管理者以外 403 (端末の鍵も)
    let one = format!("{uri}/{}", Uuid::new_v4());
    for role in [None, Some("user")] {
        for (method, u, b) in [
            ("POST", uri, body.clone()),
            ("GET", uri, Value::Null),
            ("DELETE", one.as_str(), Value::Null),
        ] {
            let (status, _) = call_as(&repo, role, method, u, b).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{method} {role:?}");
        }
    }
    // 端末の形が違う 422、社員でない 404
    let (status, v) = exclude(&repo, id, "a b").await;
    assert_eq!(
        (status, &v["error"]),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            &json!("invalid_device_id")
        )
    );
    let (status, v) = exclude(&repo, Uuid::new_v4(), "kiosk-1").await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::NOT_FOUND, &json!("employee_not_found"))
    );
    // 作る
    let (status, v) = call_as(&repo, Some("admin"), "POST", uri, body).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (
            &v["employee_id"],
            &v["device_id"],
            &v["excluded_by_user_id"],
            &v["reason"]
        ),
        (
            &json!(id),
            &json!("kiosk-1"),
            &json!(ADMIN_ID),
            &json!("山田さんの登録と一致")
        )
    );
    assert!(v["excluded_at"].is_string());
    let first = v["id"].clone();
    // 同じ (乗務員, 端末) は上書き (理由を省けば null)
    let (status, v) = exclude(&repo, id, "kiosk-1").await;
    assert_eq!(
        (status, &v["id"], &v["reason"]),
        (StatusCode::OK, &first, &Value::Null)
    );
    // 一覧 (氏名つき)
    let (status, v) = call_as(&repo, Some("admin"), "GET", uri, Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    let list = v["exclusions"].as_array().unwrap();
    assert_eq!(list.len(), 1, "{v}");
    assert_eq!(
        (&list[0]["id"], &list[0]["name"], &list[0]["device_id"]),
        (&first, &json!("鈴木"), &json!("kiosk-1"))
    );
    // 取り消し 204、もう一度は 404
    let del = format!("{uri}/{}", first.as_str().unwrap());
    let (status, _) = call_as(&repo, Some("admin"), "DELETE", &del, Value::Null).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, v) = call_as(&repo, Some("admin"), "DELETE", &del, Value::Null).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::NOT_FOUND, &json!("device_exclusion_not_found"))
    );
}

#[tokio::test]
async fn device_exclusion_db_errors_are_500() {
    let repo = Arc::new(FakeRepo::default());
    let id = repo.add_employee("鈴木");
    let uri = "/vein/device-exclusions";
    let del = format!("{uri}/{}", Uuid::new_v4());
    for (method, u, failing) in [
        ("POST", uri, "upsert_device_exclusion"),
        ("GET", uri, "list_device_exclusions"),
        ("DELETE", del.as_str(), "delete_device_exclusion"),
    ] {
        repo.fail_exclusion_methods.lock().unwrap().push(failing);
        let body = json!({ "employee_id": id, "device_id": "kiosk-1" });
        let (status, _) = call_as(&repo, Some("admin"), method, u, body).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{method}");
    }
}

#[tokio::test]
async fn an_excluded_employee_is_not_served_to_that_device_and_is_flagged() {
    let repo = Arc::new(FakeRepo::default());
    let a = approved_module(&repo, "山田", &record(4), Some("kiosk-1"));
    let b = approved_module(&repo, "鈴木", &record(5), Some("kiosk-1"));
    assert_eq!(exclude(&repo, b, "kiosk-1").await.0, StatusCode::OK);
    let ids = |v: &Value| -> Vec<Value> {
        v["templates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["employee_id"].clone())
            .collect()
    };
    // その端末へは配らない (混ぜる組み方も、pick=own も)
    // 一括の同期には、外している人の一覧を返す (枠を消す元)
    let (status, v) = get_modules_as(&repo, b"kiosk-1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ids(&v), vec![json!(a)]);
    assert_eq!(
        (v.get("excluded"), &v["excluded_employee_ids"]),
        (None, &json!([b]))
    );
    let (_, v) = get_modules_query(&repo, b"kiosk-1", "pick=own").await;
    assert_eq!(ids(&v), vec![json!(a)]);
    assert_eq!(v["excluded_employee_ids"], json!([b]));
    // 他の端末と、端末でない呼び出し (管理者) には今までどおり
    let (_, v) = get_modules_as(&repo, b"kiosk-2").await;
    assert_eq!(
        (ids(&v).len(), &v["excluded_employee_ids"]),
        (2, &json!([]))
    );
    let (_, v) = call(&repo, "GET", "/vein/module-templates", Value::Null).await;
    assert_eq!(ids(&v).len(), 2);
    assert_eq!(v.get("excluded_employee_ids"), None);
    let (_, v) = call(
        &repo,
        "GET",
        &format!("/vein/module-templates?employee_id={b}"),
        Value::Null,
    )
    .await;
    assert_eq!((ids(&v).len(), v.get("excluded")), (1, None));
    // 1 人に絞ったときは、外しているかを返す
    let (_, v) = get_modules_query(&repo, b"kiosk-1", &format!("employee_id={b}")).await;
    assert_eq!((ids(&v).len(), &v["excluded"]), (0, &json!(true)));
    assert_eq!(v.get("excluded_employee_ids"), None);
    let (_, v) = get_modules_query(&repo, b"kiosk-1", &format!("employee_id={a}")).await;
    assert_eq!((ids(&v).len(), &v["excluded"]), (1, &json!(false)));
    // 引きの DB エラー 500
    repo.fail_exclusion_methods
        .lock()
        .unwrap()
        .push("excluded_on_device");
    let (status, _) = get_modules_as(&repo, b"kiosk-1").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

fn excluded_devices(repo: &FakeRepo, employee_id: Uuid) -> Vec<String> {
    let mut devices: Vec<String> = repo
        .exclusions
        .lock()
        .unwrap()
        .iter()
        .filter(|x| x.employee_id == employee_id)
        .map(|x| x.device_id.clone())
        .collect();
    devices.sort();
    devices
}

#[tokio::test]
async fn re_registering_on_that_device_lifts_the_exclusion() {
    let repo = Arc::new(FakeRepo::default());
    // 乗務員の記録として登録 (承認済みの記録が無い): 登録した端末の印だけ消える
    let a = repo.add_employee("山田");
    for device in ["kiosk-1", "kiosk-2"] {
        assert_eq!(exclude(&repo, a, device).await.0, StatusCode::OK);
    }
    let (status, v) = register_from(&repo, a, b"kiosk-1", &record(4)).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(excluded_devices(&repo, a), vec!["kiosk-2"]);
    // 端末の無い登録は印に触らない
    let (status, _) = put_module(&repo, a, &record(4)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(excluded_devices(&repo, a), vec!["kiosk-2"]);

    // 承認済みの記録が在る乗務員の、端末での登録 (端末ごとの記録として預かる)
    let b = approved_module(&repo, "鈴木", &record(4), Some("kiosk-1"));
    assert_eq!(exclude(&repo, b, "kiosk-3").await.0, StatusCode::OK);
    let (status, v) = register_from(&repo, b, b"kiosk-3", &record(4)).await;
    assert_eq!(
        (status, &v["device_record"]),
        (StatusCode::OK, &json!(true))
    );
    assert!(excluded_devices(&repo, b).is_empty());
    // 端末の指を足す (PUT …/module/devices)
    assert_eq!(exclude(&repo, b, "kiosk-4").await.0, StatusCode::OK);
    let (status, _) = put_device(&repo, b, Some(b"kiosk-4"), &record(4)).await;
    assert_eq!(status, StatusCode::OK);
    assert!(excluded_devices(&repo, b).is_empty());

    // 印を消せなければ 500
    repo.fail_exclusion_methods
        .lock()
        .unwrap()
        .push("clear_device_exclusion");
    let (status, _) = register_from(&repo, a, b"kiosk-2", &record(4)).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[test]
fn collision_mail_keeps_the_body_on_its_lines() {
    let (a, b) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let (subject, body) =
        report::compose_collision((a, "山田\r\n太郎"), (b, "鈴木"), "kiosk:1", "テスト\n端末");
    assert_eq!(subject, report::COLLISION_SUBJECT);
    assert!(body.starts_with("山田  太郎 さんの指静脈を"), "{body}");
    assert!(body.contains("(端末 テスト 端末)。"), "{body}");
    assert!(body.ends_with(&format!(
        "{}?employee_id={b}&device_id=kiosk:1&from={a}\n",
        report::EXCLUSIONS_PAGE
    )));
}

#[tokio::test]
async fn enroll_collision_names_the_device_but_links_the_raw_id() {
    let repo = Arc::new(FakeRepo::default());
    let a = repo.add_employee("山田 太郎");
    let b = repo.add_employee("鈴木 花子");
    let mailer = Arc::new(FakeMailer::default());
    let shared: SharedMailer = mailer.clone();
    *repo.mailer.lock().unwrap() = Some(shared);
    *repo.recipients.lock().unwrap() = vec!["a@example.com".into()];
    let labels = Arc::new(FakeLabels {
        names: Some(vec![("alarm:fedcba9876543210", "テスト端末 1")]),
        ..Default::default()
    });
    let shared_labels: SharedDeviceLabels = labels.clone();
    *repo.labels.lock().unwrap() = Some(shared_labels);
    let (status, v) = post_collision(&repo, Some(b"alarm:fedcba9876543210"), collision(a, b)).await;
    assert_eq!((status, &v["sent"]), (StatusCode::OK, &json!(true)));
    // 名前の無い端末は代わりの名
    let (_, v) = post_collision(&repo, Some(b"alarm-0123456789ab"), collision(a, b)).await;
    assert_eq!(v["sent"], true);
    assert_eq!(
        *labels.calls.lock().unwrap(),
        vec![Uuid::nil(), Uuid::nil()]
    );
    let sent = mailer.sent.lock().unwrap();
    assert!(
        sent[0]
            .body
            .contains("登録できませんでした (端末 テスト端末 1)。"),
        "{}",
        sent[0].body
    );
    assert!(sent[0].body.contains("&device_id=alarm:fedcba9876543210&"));
    assert!(sent[1].body.contains("(端末 Vein Station 01234567)。"));
    // 端末が送るハイフン形は、保存する形 (コロン) にそろえてリンクにも載せる
    assert!(sent[1].body.contains("&device_id=alarm:0123456789ab&"));
}

// ---- 重複の相手の記録から紛れた本を抜く (Refs ippoan/alc-app#745) ----

/// B の記録 (99 の指 5 本 + 紛れた A = 7 の指 1 本 (位置 2)。6 本) と、A の 7 の指の記録。
fn mixed_b_and_a() -> (String, String) {
    (
        template_of_seeds(&[99, 99, 7, 99, 99, 99]),
        template_of_seeds(&[7, 7, 7]),
    )
}

/// 管理者として `GET /vein/record-trims/candidates`。
async fn candidates(repo: &Arc<FakeRepo>, query: &str) -> (StatusCode, Value) {
    let uri = format!("/vein/record-trims/candidates?{query}");
    call_as(repo, Some("admin"), "GET", &uri, Value::Null).await
}

/// 管理者として `POST /vein/record-trims`。
async fn trim(
    repo: &Arc<FakeRepo>,
    employee_id: Uuid,
    device: &str,
    remove: Value,
) -> (StatusCode, Value) {
    let body = json!({ "employee_id": employee_id, "device_id": device, "remove_indexes": remove });
    call_as(repo, Some("admin"), "POST", "/vein/record-trims", body).await
}

fn error_of(r: (StatusCode, Value)) -> (StatusCode, Value) {
    (r.0, r.1["error"].clone())
}

#[tokio::test]
async fn record_trim_paths_are_admin_only() {
    let repo = Arc::new(FakeRepo::default());
    let id = Uuid::new_v4();
    let revert = format!("/vein/record-trims/{id}/revert");
    let query =
        format!("/vein/record-trims/candidates?employee_id={id}&device_id=k&partner_id={id}");
    let body = json!({ "employee_id": id, "device_id": "k", "remove_indexes": [0] });
    for role in [None, Some("user")] {
        for (method, uri, b) in [
            ("GET", query.as_str(), Value::Null),
            ("POST", "/vein/record-trims", body.clone()),
            ("GET", "/vein/record-trims", Value::Null),
            ("POST", revert.as_str(), Value::Null),
        ] {
            let (status, _) = call_as(&repo, role, method, uri, b).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{method} {uri} {role:?}");
        }
    }
}

#[tokio::test]
async fn candidates_score_each_entry_against_the_others_and_the_partner() {
    let repo = Arc::new(FakeRepo::default());
    let (b_record, a_record) = mixed_b_and_a();
    let b = approved_module(&repo, "鈴木", &b_record, Some("kiosk-1"));
    let a = repo.add_employee("山田");
    let q = format!("employee_id={b}&device_id=kiosk-1&partner_id={a}");

    // A の材料が無い: 相手の点数は無く、候補も無い。B の他の本との点数はある
    let (status, v) = candidates(&repo, &q).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (
            &v["employee_id"],
            &v["device_id"],
            &v["record_kind"],
            &v["partner_source"],
            &v["active_trim"]
        ),
        (
            &json!(b),
            &json!("kiosk-1"),
            &json!("own"),
            &Value::Null,
            &Value::Null
        )
    );
    let entries = v["templates"].as_array().unwrap();
    assert_eq!(entries.len(), 6, "{v}");
    for (i, e) in entries.iter().enumerate() {
        assert_eq!(
            (&e["index"], &e["partner"], &e["suggested"]),
            (&json!(i), &Value::Null, &json!(false))
        );
        assert_eq!(e["self"]["scores"].as_array().unwrap().len(), 3);
    }
    // 99 の 5 本は互いに合格し、紛れた 7 の本は B のどの本にも合格しない
    let self_pass: Vec<&Value> = entries.iter().map(|e| &e["self"]["pass"]).collect();
    assert_eq!(
        self_pass,
        vec![
            &json!(true),
            &json!(true),
            &json!(false),
            &json!(true),
            &json!(true),
            &json!(true)
        ]
    );

    // 重複の通知で撮った A の 1 本 (別の端末の行でも使う)
    *repo.mailer.lock().unwrap() = Some(Arc::new(FakeMailer::default()));
    *repo.recipients.lock().unwrap() = vec!["a@example.com".into()];
    let mut body = collision(a, b);
    body["enrolling_capture"] = json!(template_of_seeds(&[7]));
    assert_eq!(
        post_collision(&repo, Some(b"kiosk-2"), body).await.0,
        StatusCode::OK
    );
    let (status, v) = candidates(&repo, &q).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["partner_source"], "capture");
    let partner_pass: Vec<&Value> = v["templates"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| &e["partner"]["pass"])
        .collect();
    assert_eq!(
        partner_pass,
        vec![
            &json!(false),
            &json!(false),
            &json!(true),
            &json!(false),
            &json!(false),
            &json!(false)
        ]
    );
    let suggested: Vec<&Value> = v["templates"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| &e["suggested"])
        .collect();
    assert_eq!(
        suggested,
        vec![
            &json!(false),
            &json!(false),
            &json!(true),
            &json!(false),
            &json!(false),
            &json!(false)
        ]
    );
    // 合否の内訳: 相手に合格した本は chara_verify が通り (規則あり)、粗い比較の点数が線の内側にある
    let p = &v["templates"][2]["partner"];
    assert_eq!(p["verified"], true, "{v}");
    assert!(p["rule"].is_string(), "{v}");
    assert!(p["coarse"].as_u64().unwrap() <= u64::from(auth_shots::STRICT_COARSE_MAX));
    // 合格しない本は、規則が無い (null) か、線の外にある。点数・粗い比較・shift の形は固定
    let p = &v["templates"][0]["partner"];
    assert!(p["coarse"].is_u64() && p["verified"].is_boolean(), "{v}");
    for e in v["templates"].as_array().unwrap() {
        assert!(e["self"]["coarse"].is_u64(), "{v}");
        assert!(e["self"]["verified"].is_boolean(), "{v}");
        let shift = &e["self_shift"];
        for k in ["entry", "dx", "dy", "overlap", "overlap0"] {
            assert!(shift[k].is_i64() || shift[k].is_u64(), "{k} {v}");
        }
    }
    assert!(
        v["templates"][2]["self"]["rule"].is_null() || v["templates"][2]["self"]["pass"] == false
    );

    // A の承認済みの記録があれば、そちらを使う
    repo.rows.lock().unwrap().push(VeinTemplateRow {
        id: Uuid::new_v4(),
        employee_id: a,
        name: "山田".into(),
        template: a_record,
        updated_at: ts(100),
        registered_device_id: None,
    });
    repo.modules.lock().unwrap().push(a);
    let (_, v) = candidates(&repo, &q).await;
    assert_eq!(v["partner_source"], "record");
    assert_eq!(v["templates"][2]["suggested"], true, "{v}");
    assert_eq!(v["templates"][0]["suggested"], false, "{v}");

    // 1 本だけの記録: 比べる他の本が無い
    let single = approved_module(&repo, "佐藤", &template_of_seeds(&[99]), None);
    let (_, v) = candidates(
        &repo,
        &format!("employee_id={single}&device_id=kiosk-1&partner_id={a}"),
    )
    .await;
    assert_eq!(v["templates"][0]["self"], Value::Null, "{v}");
    assert_eq!(v["templates"][0]["self_shift"], Value::Null, "{v}");
}

#[tokio::test]
async fn candidates_without_partner_score_only_against_own_entries() {
    let repo = Arc::new(FakeRepo::default());
    let (b_record, _) = mixed_b_and_a();
    let b = approved_module(&repo, "鈴木", &b_record, Some("kiosk-1"));
    // 相手の材料 (重複の通知で撮った 1 本) があっても、partner_id を省くと探さない
    let a = repo.add_employee("山田");
    *repo.mailer.lock().unwrap() = Some(Arc::new(FakeMailer::default()));
    *repo.recipients.lock().unwrap() = vec!["a@example.com".into()];
    let mut body = collision(a, b);
    body["enrolling_capture"] = json!(template_of_seeds(&[7]));
    assert_eq!(
        post_collision(&repo, Some(b"kiosk-1"), body).await.0,
        StatusCode::OK
    );

    let (status, v) = candidates(&repo, &format!("employee_id={b}&device_id=kiosk-1")).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["partner_source"], Value::Null, "{v}");
    let entries = v["templates"].as_array().unwrap();
    assert_eq!(entries.len(), 6, "{v}");
    for (i, e) in entries.iter().enumerate() {
        assert_eq!(
            (&e["index"], &e["partner"], &e["suggested"]),
            (&json!(i), &Value::Null, &json!(false))
        );
    }
    // 他の本との点数は partner_id 指定のときと同じ (紛れた 7 の本だけ合格しない)
    let self_pass: Vec<&Value> = entries.iter().map(|e| &e["self"]["pass"]).collect();
    assert_eq!(
        self_pass,
        vec![
            &json!(true),
            &json!(true),
            &json!(false),
            &json!(true),
            &json!(true),
            &json!(true)
        ]
    );

    // 相手が自分自身の 400 は partner_id を指定したときだけ
    let (status, v) = candidates(
        &repo,
        &format!("employee_id={b}&device_id=kiosk-1&partner_id={b}"),
    )
    .await;
    assert_eq!(error_of((status, v)).0, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn candidates_follow_the_way_the_device_is_served() {
    let repo = Arc::new(FakeRepo::default());
    let base = template_of_seeds(&[99, 99, 99]);
    let b = approved_module(&repo, "鈴木", &base, Some("kiosk-1"));
    add_device_record(
        &repo,
        b,
        "kiosk-2",
        &template_of_seeds(&[99, 7, 99, 99]),
        200,
    );
    let a = repo.add_employee("山田");
    let q = |device: &str, pick: &str| {
        format!("employee_id={b}&device_id={device}&partner_id={a}{pick}")
    };
    // kiosk-1: 元の行がその端末のもの (混ぜない。3 本)
    let (_, v) = candidates(&repo, &q("kiosk-1", "")).await;
    assert_eq!(
        (&v["record_kind"], v["templates"].as_array().unwrap().len()),
        (&json!("own"), 3)
    );
    // kiosk-2: その端末で撮った記録 (4 本)。古いアプリの pick は読んで捨てる
    for pick in ["", "&pick=own", "&pick=mixed"] {
        let (status, v) = candidates(&repo, &q("kiosk-2", pick)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            (&v["record_kind"], v["templates"].as_array().unwrap().len()),
            (&json!("own"), 4)
        );
    }
    // kiosk-3: 元の行より新しい kiosk-2 の記録の引き継ぎ
    let (_, v) = candidates(&repo, &q("kiosk-3", "")).await;
    assert_eq!(
        (&v["record_kind"], v["templates"].as_array().unwrap().len()),
        (&json!("other"), 4)
    );
}

#[tokio::test]
async fn candidates_reject_bad_input_and_report_db_errors() {
    let repo = Arc::new(FakeRepo::default());
    let b = approved_module(&repo, "鈴木", &template_of_seeds(&[99, 7]), Some("kiosk-1"));
    let junk = approved_module(&repo, "読めない", &record(4), Some("kiosk-1"));
    let a = repo.add_employee("山田");
    let q = |e: Uuid, device: &str, p: Uuid| {
        format!("employee_id={e}&device_id={device}&partner_id={p}")
    };
    assert_eq!(
        error_of(candidates(&repo, &q(b, "a%20b", a)).await),
        (StatusCode::UNPROCESSABLE_ENTITY, json!("invalid_device_id"))
    );
    assert_eq!(
        error_of(candidates(&repo, &q(b, "kiosk-1", b)).await),
        (StatusCode::BAD_REQUEST, json!("same_employee"))
    );
    assert_eq!(
        error_of(candidates(&repo, &q(a, "kiosk-1", b)).await),
        (StatusCode::NOT_FOUND, json!("no_approved_module_record"))
    );
    assert_eq!(
        error_of(candidates(&repo, &q(junk, "kiosk-1", a)).await),
        (StatusCode::UNPROCESSABLE_ENTITY, json!("unreadable_record"))
    );
    // DB エラー 500 (記録の一覧・端末ごとの記録・本を抜いた記録・撮った 1 本)
    for method in ["record_trims_on_device", "enrolling_capture"] {
        repo.fail_exclusion_methods.lock().unwrap().push(method);
        assert_eq!(
            candidates(&repo, &q(b, "kiosk-1", a)).await.0,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{method}"
        );
        repo.fail_exclusion_methods.lock().unwrap().clear();
    }
    repo.fail_device_list.store(true, Ordering::SeqCst);
    assert_eq!(
        candidates(&repo, &q(b, "kiosk-1", a)).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    repo.fail.store(true, Ordering::SeqCst);
    assert_eq!(
        candidates(&repo, &q(b, "kiosk-1", a)).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

#[tokio::test]
async fn trimming_serves_the_rest_to_that_device_only_and_can_be_reverted() {
    let repo = Arc::new(FakeRepo::default());
    let (b_record, a_record) = mixed_b_and_a();
    let b = approved_module(&repo, "鈴木", &b_record, Some("kiosk-1"));
    let a = approved_module(&repo, "山田", &a_record, Some("kiosk-1"));

    // 紛れた本 (位置 2) を抜く (同じ位置を 2 回送っても 1 つ)
    let (status, v) = trim(&repo, b, "kiosk-1", json!([2, 2])).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (
            &v["employee_id"],
            &v["device_id"],
            &v["removed_indexes"],
            &v["created_by_user_id"]
        ),
        (&json!(b), &json!("kiosk-1"), &json!([2]), &json!(ADMIN_ID))
    );
    assert!(v["created_at"].is_string() && v.get("trimmed_record").is_none());
    let trim_id = v["id"].clone();
    let trimmed = repo.trims.lock().unwrap()[0].trimmed_record.clone();
    // 残りは B の 5 本: A の指は合わず、B の指は合う
    assert_eq!(count_of(&trimmed), 5);
    assert_eq!(
        auth_shots::count_passing_entries(&a_record, &trimmed),
        Some((0, 3))
    );
    assert_eq!(
        auth_shots::count_passing_entries(&template_of_seeds(&[99]), &trimmed),
        Some((1, 1))
    );

    // その端末へは混ぜ直さずに返し、再登録の警告の印を付ける
    let (status, v) = get_modules_as(&repo, b"kiosk-1").await;
    assert_eq!(status, StatusCode::OK);
    let served = |v: &Value, id: Uuid| -> Value {
        v["templates"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["employee_id"] == json!(id))
            .cloned()
            .unwrap()
    };
    let item = served(&v, b);
    assert_eq!(
        (&item["record"], &item["record_kind"], &item["composed"]),
        (&json!(trimmed), &json!("trimmed"), &json!(false))
    );
    assert_eq!(served(&v, a).get("record_kind"), None);
    assert_eq!(v["trimmed_employee_ids"], json!([b]));
    // 古いアプリの pick は読んで捨てる
    let (_, v) = get_modules_query(&repo, b"kiosk-1", "pick=own").await;
    assert_eq!(served(&v, b)["record"], json!(trimmed));
    for (who, flag) in [(b, true), (a, false)] {
        let (_, v) = get_modules_query(&repo, b"kiosk-1", &format!("employee_id={who}")).await;
        assert_eq!(
            (&v["trimmed"], v.get("trimmed_employee_ids")),
            (&json!(flag), None)
        );
    }
    // 他の端末と、端末でない呼び出しは元のまま
    let (_, v) = get_modules_as(&repo, b"kiosk-2").await;
    assert_eq!(served(&v, b)["record"], json!(b_record));
    assert_eq!(v["trimmed_employee_ids"], json!([]));
    let (_, v) = call(&repo, "GET", "/vein/module-templates", Value::Null).await;
    assert_eq!(served(&v, b)["record"], json!(b_record));
    assert_eq!(v.get("trimmed_employee_ids"), None);

    // 候補は抜く前の記録で出し、効いている行を返す
    let (_, v) = candidates(
        &repo,
        &format!("employee_id={b}&device_id=kiosk-1&partner_id={a}"),
    )
    .await;
    assert_eq!(v["templates"].as_array().unwrap().len(), 6);
    assert_eq!(
        (
            &v["active_trim"]["id"],
            &v["active_trim"]["removed_indexes"]
        ),
        (&trim_id, &json!([2]))
    );
    assert!(v["active_trim"]["created_at"].is_string());

    // 一覧 (氏名つき。記録は返さない)
    let (status, v) = call_as(
        &repo,
        Some("admin"),
        "GET",
        "/vein/record-trims",
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let list = v["trims"].as_array().unwrap();
    assert_eq!(list.len(), 1, "{v}");
    assert_eq!(
        (
            &list[0]["id"],
            &list[0]["name"],
            &list[0]["device_id"],
            &list[0]["removed_indexes"]
        ),
        (&trim_id, &json!("鈴木"), &json!("kiosk-1"), &json!([2]))
    );
    assert_eq!(list[0].get("trimmed_record"), None);

    // 抜き直すと前の行は外れ、効いているのは新しい 1 つ
    let (status, v) = trim(&repo, b, "kiosk-1", json!([0])).await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(v["id"], trim_id);
    assert_eq!(repo.trims.lock().unwrap().len(), 1);
    let trim_id = v["id"].as_str().unwrap().to_string();

    // 元に戻す 204、もう一度は 404。戻したら元の記録を配る
    let uri = format!("/vein/record-trims/{trim_id}/revert");
    let (status, _) = call_as(&repo, Some("admin"), "POST", &uri, Value::Null).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(
        error_of(call_as(&repo, Some("admin"), "POST", &uri, Value::Null).await),
        (StatusCode::NOT_FOUND, json!("record_trim_not_found"))
    );
    let (_, v) = get_modules_as(&repo, b"kiosk-1").await;
    assert_eq!(served(&v, b)["record"], json!(b_record));
    assert_eq!(served(&v, b).get("record_kind"), None);
    assert_eq!(v["trimmed_employee_ids"], json!([]));
}

#[tokio::test]
async fn trimming_rejects_bad_input_and_reports_db_errors() {
    let repo = Arc::new(FakeRepo::default());
    let (b_record, _) = mixed_b_and_a();
    let b = approved_module(&repo, "鈴木", &b_record, Some("kiosk-1"));
    let junk = approved_module(&repo, "読めない", &record(4), Some("kiosk-1"));
    let five = approved_module(
        &repo,
        "高橋",
        &template_of_seeds(&[1, 2, 3, 4, 5]),
        Some("kiosk-1"),
    );
    let nobody = Uuid::new_v4();
    let cases = [
        (
            b,
            "a b",
            json!([0]),
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_device_id",
        ),
        (
            nobody,
            "kiosk-1",
            json!([0]),
            StatusCode::NOT_FOUND,
            "no_approved_module_record",
        ),
        (
            junk,
            "kiosk-1",
            json!([0]),
            StatusCode::UNPROCESSABLE_ENTITY,
            "unreadable_record",
        ),
        (
            b,
            "kiosk-1",
            json!([]),
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_remove_indexes",
        ),
        (
            b,
            "kiosk-1",
            json!([6]),
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_remove_indexes",
        ),
        (
            b,
            "kiosk-1",
            json!([0, 1, 2, 3, 4, 5]),
            StatusCode::BAD_REQUEST,
            "cannot_remove_all",
        ),
        // 基の記録と同じ上限: 3 本は抜けない (2 本まで)
        (
            b,
            "kiosk-1",
            json!([0, 1, 2]),
            StatusCode::UNPROCESSABLE_ENTITY,
            "too_many_removed",
        ),
        // 5 本から 2 本抜くと残りが 4 本に満たない
        (
            five,
            "kiosk-1",
            json!([0, 1]),
            StatusCode::UNPROCESSABLE_ENTITY,
            "too_few_remaining",
        ),
    ];
    for (who, device, remove, status, code) in cases {
        assert_eq!(
            error_of(trim(&repo, who, device, remove.clone()).await),
            (status, json!(code)),
            "{device} {remove}"
        );
    }
    let body =
        json!({ "employee_id": b, "device_id": "kiosk-1", "remove_indexes": [2], "pick": "mixed" });
    // 古いアプリの pick は読んで捨てる (どの値でも抜ける)
    assert_eq!(
        call_as(&repo, Some("admin"), "POST", "/vein/record-trims", body)
            .await
            .0,
        StatusCode::OK
    );
    // pick=own でも同じ
    let body =
        json!({ "employee_id": b, "device_id": "kiosk-1", "remove_indexes": [2], "pick": "own" });
    assert_eq!(
        call_as(&repo, Some("admin"), "POST", "/vein/record-trims", body)
            .await
            .0,
        StatusCode::OK
    );
    // 記録の後に社員でなくなった 404
    repo.employees.lock().unwrap().retain(|(id, _)| *id != b);
    assert_eq!(
        error_of(trim(&repo, b, "kiosk-1", json!([2])).await),
        (StatusCode::NOT_FOUND, json!("employee_not_found"))
    );
    // DB エラー 500
    let revert = format!("/vein/record-trims/{}/revert", Uuid::new_v4());
    for (method, uri, failing) in [
        ("POST", "/vein/record-trims", "create_record_trim"),
        ("GET", "/vein/record-trims", "list_record_trims"),
        ("POST", revert.as_str(), "revert_record_trim"),
    ] {
        repo.fail_exclusion_methods.lock().unwrap().push(failing);
        let body = json!({ "employee_id": b, "device_id": "kiosk-1", "remove_indexes": [2] });
        let (status, _) = call_as(&repo, Some("admin"), method, uri, body).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{failing}");
    }
}

#[tokio::test]
async fn collision_capture_is_checked_and_kept_newest() {
    let repo = Arc::new(FakeRepo::default());
    let a = repo.add_employee("山田");
    let b = repo.add_employee("鈴木");
    *repo.mailer.lock().unwrap() = Some(Arc::new(FakeMailer::default()));
    *repo.recipients.lock().unwrap() = vec!["a@example.com".into()];
    let with = |capture: &str| {
        let mut body = collision(a, b);
        body["enrolling_capture"] = json!(capture);
        body
    };
    for (bad, code) in [
        ("!!!".to_string(), "invalid_module_record"),
        (
            record(MAX_MODULE_RECORD_BYTES + 1),
            "module_record_too_long",
        ),
    ] {
        assert_eq!(
            error_of(post_collision(&repo, Some(b"kiosk-1"), with(&bad)).await),
            (StatusCode::UNPROCESSABLE_ENTITY, json!(code))
        );
    }
    assert!(repo.collision_notices.lock().unwrap().is_empty());
    // 送る回に残し、間引きの回も差し替える
    let (_, v) = post_collision(&repo, Some(b"kiosk-1"), with("AAEC")).await;
    assert_eq!(v["sent"], true);
    let (_, v) = post_collision(&repo, Some(b"kiosk-1"), with("AAED")).await;
    assert_eq!(v["reason"], "throttled");
    let captures = repo.captures.lock().unwrap().clone();
    assert_eq!(
        captures,
        vec![((a, b, "kiosk-1".to_string()), "AAED".to_string())]
    );
}

#[tokio::test]
async fn re_registering_on_that_device_reverts_the_trim() {
    let repo = Arc::new(FakeRepo::default());
    let (b_record, _) = mixed_b_and_a();
    let b = approved_module(&repo, "鈴木", &b_record, Some("kiosk-1"));
    for device in ["kiosk-1", "kiosk-2"] {
        assert_eq!(trim(&repo, b, device, json!([2])).await.0, StatusCode::OK);
    }
    let trimmed_devices = |repo: &FakeRepo| -> Vec<String> {
        repo.trims
            .lock()
            .unwrap()
            .iter()
            .map(|t| t.device_id.clone())
            .collect()
    };
    // 端末での登録 (端末ごとの記録) はその端末の分だけ戻す
    let (status, v) = register_from(
        &repo,
        b,
        b"kiosk-1",
        &template_of_seeds(&[99, 99, 99, 99, 99, 99]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(trimmed_devices(&repo), vec!["kiosk-2"]);
    // 端末の指を足す口も
    let (status, _) = put_device(&repo, b, Some(b"kiosk-2"), &template_of_seeds(&[99; 6])).await;
    assert_eq!(status, StatusCode::OK);
    assert!(trimmed_devices(&repo).is_empty());
    // 戻せなければ 500
    assert_eq!(
        trim(&repo, b, "kiosk-3", json!([0])).await.0,
        StatusCode::OK
    );
    repo.fail_exclusion_methods
        .lock()
        .unwrap()
        .push("revert_active_record_trim");
    let (status, _) = put_device(&repo, b, Some(b"kiosk-3"), &template_of_seeds(&[99; 6])).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn rotate_keeps_the_trimmed_record_while_it_is_in_effect() {
    let repo = Arc::new(FakeRepo::default());
    let (b_record, _) = mixed_b_and_a();
    let b = approved_module(&repo, "鈴木", &b_record, Some("kiosk-1"));
    assert_eq!(
        trim(&repo, b, "kiosk-1", json!([2])).await.0,
        StatusCode::OK
    );
    let trimmed = repo.trims.lock().unwrap()[0].clone();
    let (status, v) = rotate(
        &repo,
        b,
        Some(b"kiosk-1"),
        json!({ "record": template_of_seeds(&[99]) }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (&v["employee_id"], &v["record"], &v["record_kind"]),
        (&json!(b), &json!(trimmed.trimmed_record), &json!("trimmed"))
    );
    assert_eq!(v["updated_at"], json!(trimmed.created_at));
    // 入れ替えも預かりも、履歴への書き込みもしない
    assert!(repo.device_records.lock().unwrap().is_empty());
    assert!(repo.history.lock().unwrap().is_empty());
    // 他の端末は今までどおり入れ替える
    let (status, v) = rotate(
        &repo,
        b,
        Some(b"kiosk-2"),
        json!({ "record": template_of_seeds(&[99]) }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v.get("record_kind"), None);
    assert_eq!(repo.device_records.lock().unwrap().len(), 1);
    // 引けなければ 500
    repo.fail_exclusion_methods
        .lock()
        .unwrap()
        .push("record_trims_of_tenant");
    let (status, _) = rotate(
        &repo,
        b,
        Some(b"kiosk-1"),
        json!({ "record": template_of_seeds(&[99]) }),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let (status, _) = get_modules_as(&repo, b"kiosk-1").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn auth_shot_is_judged_against_the_trimmed_record_of_that_device() {
    let repo = Arc::new(FakeRepo::default());
    let (b_record, _) = mixed_b_and_a();
    let b = approved_module(&repo, "鈴木", &b_record, Some("kiosk-1"));
    assert_eq!(
        trim(&repo, b, "kiosk-1", json!([2])).await.0,
        StatusCode::OK
    );
    let trimmed = repo.trims.lock().unwrap()[0].trimmed_record.clone();
    // A の指 (7) は、抜いた記録の本人の判定に合わない
    let (status, v) = post_shot(&repo, shot_body(b, &record_shot(7))).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["judgment"]["result"], "nomatch", "{v}");
    let saved = repo.shots.lock().unwrap()[0]
        .0
        .enroll_encrypted
        .clone()
        .unwrap();
    assert_eq!(
        alc_worker_crypto::secret::decrypt_secret(&saved, TEST_KEY).unwrap(),
        trimmed
    );
    // 引けなければ 500
    repo.fail_exclusion_methods
        .lock()
        .unwrap()
        .push("record_trims_of_tenant");
    let (status, _) = post_shot(&repo, shot_body(b, &record_shot(99))).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

// ---- 照合 1 回ごとの記録 (`POST /vein/match-events`) と覚えの確かめの記録 (日報の分析用。Refs ippoan/alc-app#813) ----

/// 端末の token つきで `POST /vein/match-events`。
async fn post_match_event(
    repo: &Arc<FakeRepo>,
    device: Option<&[u8]>,
    body: Value,
) -> (StatusCode, Value) {
    let headers: Vec<(&str, &[u8])> = device.map(|d| ("x-device-id", d)).into_iter().collect();
    call_full(repo, None, &headers, "POST", "/vein/match-events", body).await
}

#[tokio::test]
async fn match_event_is_saved_with_every_field() {
    let repo = Arc::new(FakeRepo::default());
    let (expected, slot_owner) = (Uuid::new_v4(), Uuid::new_v4());
    let body = json!({
        "mode": "verify",
        "expected_employee_id": expected,
        "result": "IDENTIFIED",
        "slot": 10,
        "slot_employee_id": slot_owner,
        "via": "FV",
        "rule": "A",
        "score": 66,
        "threshold": 68,
        "thresholds": [55, 55, 75],
        "fv_slot": 10,
        "fp_slot": 0,
        "fv_score": 70,
        "learned_slot": 10,
        "gray": 61,
        "ir": 20,
        "frames": 4,
        "xg": 1018,
        "ident_ms": 200,
        "error": "none",
        "firmware": "v1.2.3",
        "captured_at": "2026-11-09T01:02:03Z",
        "unknown_field": "無視する",
    });
    let (status, v) = post_match_event(&repo, Some(b"kiosk-1"), body).await;
    assert_eq!((status, v), (StatusCode::CREATED, json!({})));
    let saved = repo.match_events.lock().unwrap().clone();
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].0, Uuid::nil());
    assert_eq!(
        saved[0].1,
        NewMatchEvent {
            device_id: "kiosk-1".into(),
            firmware: Some("v1.2.3".into()),
            mode: "verify".into(),
            expected_employee_id: Some(expected),
            result: "IDENTIFIED".into(),
            slot: Some(10),
            slot_employee_id: Some(slot_owner),
            via: Some("FV".into()),
            rule: Some("A".into()),
            score: Some(66),
            threshold: Some(68),
            thresholds: Some(vec![55, 55, 75]),
            fv_slot: Some(10),
            fp_slot: Some(0),
            fv_score: Some(70),
            learned_slot: Some(10),
            gray: Some(61),
            ir: Some(20),
            frames: Some(4),
            xg: Some(1018),
            ident_ms: Some(200),
            error: Some("none".into()),
            captured_at: "2026-11-09T01:02:03Z".parse().unwrap(),
        }
    );
}

#[tokio::test]
async fn match_event_needs_only_the_required_fields() {
    let repo = Arc::new(FakeRepo::default());
    for (mode, result) in [("identify", "NOMATCH"), ("verify", "ERROR")] {
        let body = json!({ "mode": mode, "result": result, "captured_at": "2026-11-09T01:02:03Z" });
        let (status, v) = post_match_event(&repo, Some(b"kiosk-1"), body).await;
        assert_eq!((status, v), (StatusCode::CREATED, json!({})));
    }
    let saved = repo.match_events.lock().unwrap();
    assert_eq!(saved.len(), 2);
    assert_eq!(saved[0].1.thresholds, None);
    assert_eq!(saved[0].1.slot, None);
    assert_eq!(saved[1].1.mode, "verify");
}

#[tokio::test]
async fn match_event_checks_the_input() {
    let repo = Arc::new(FakeRepo::default());
    let ok = || json!({ "mode": "identify", "result": "NOMATCH", "captured_at": "2026-11-09T01:02:03Z" });
    // 端末の token が無い・形が違う
    assert_eq!(
        error_of(post_match_event(&repo, None, ok()).await),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!("device_id_required")
        )
    );
    assert_eq!(
        error_of(post_match_event(&repo, Some(b"bad id"), ok()).await),
        (StatusCode::UNPROCESSABLE_ENTITY, json!("invalid_device_id"))
    );
    let long = "x".repeat(65);
    let multibyte_64 = "あ".repeat(64);
    let bad: Vec<(&str, Value)> = vec![
        ("mode", json!("other")),
        ("result", json!("MATCH")),
        ("via", json!("XX")),
        ("thresholds", json!([1, 2, 3, 4, 5, 6])),
        ("thresholds", json!([1, -1])),
        ("thresholds", json!([100_001])),
        ("rule", json!(long)),
        ("error", json!(long)),
        ("firmware", json!(long)),
        ("slot", json!(-1)),
        ("score", json!(100_001)),
        ("threshold", json!(-5)),
        ("fv_slot", json!(-1)),
        ("fp_slot", json!(-1)),
        ("fv_score", json!(-1)),
        ("learned_slot", json!(-1)),
        ("gray", json!(-1)),
        ("ir", json!(-1)),
        ("frames", json!(-1)),
        ("xg", json!(-1)),
        ("ident_ms", json!(100_001)),
    ];
    for (key, value) in bad {
        let mut body = ok();
        body[key] = value.clone();
        assert_eq!(
            error_of(post_match_event(&repo, Some(b"kiosk-1"), body).await),
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                json!("invalid_match_event")
            ),
            "{key} = {value}"
        );
    }
    assert!(repo.match_events.lock().unwrap().is_empty());
    // 境目: 0 と 100000・5 個の thresholds・64 文字 (文字数で数える) は通る
    let mut body = ok();
    body["slot"] = json!(0);
    body["xg"] = json!(100_000);
    body["thresholds"] = json!([1, 2, 3, 4, 5]);
    body["rule"] = json!(multibyte_64);
    body["via"] = json!("FP");
    assert_eq!(
        post_match_event(&repo, Some(b"kiosk-1"), body).await.0,
        StatusCode::CREATED
    );
    // captured_at が RFC3339 でなければ 422 (本文を読めない)
    let mut body = ok();
    body["captured_at"] = json!("yesterday");
    assert_eq!(
        post_match_event(&repo, Some(b"kiosk-1"), body).await.0,
        StatusCode::UNPROCESSABLE_ENTITY
    );
    // DB の失敗は 500
    repo.fail_shot_methods
        .lock()
        .unwrap()
        .push("insert_match_event");
    assert_eq!(
        post_match_event(&repo, Some(b"kiosk-1"), ok()).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

#[tokio::test]
async fn study_check_writes_one_event_per_judgment_and_counts_the_entries() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(
        &repo,
        "山田",
        &template_of_seeds(&[8, 8, 8]),
        Some("kiosk-1"),
    );
    add_device_record(
        &repo,
        id,
        "kiosk-9",
        &template_of_seeds(&[1, 1, 1, 1, 1, 9]),
        200,
    );
    approved_module(
        &repo,
        "鈴木",
        &template_of_seeds(&[8, 8, 7]),
        Some("kiosk-1"),
    );
    // 覚え: 本人 (1)・他の人だけ (7)・本人にも他の人にも合う (8)・ずれた位置の本人 (1)・空
    let study = crate::refine::synthetic_study(&[1], &[Some(1), Some(7), Some(8), Some(1), None]);
    // 確かめるだけ (slot 無し)
    let (status, v) = study_check(&repo, id, Some(b"kiosk-9"), &study).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    // 消す処理 (slot あり)
    let body = json!({ "study_record": study, "keep": true, "slot": 10 });
    let (status, kept) = study_check_body(&repo, id, Some(b"kiosk-9"), body).await;
    assert_eq!(status, StatusCode::OK, "{kept}");
    // 範囲外の slot は残さない (確かめは止めない)
    for slot in [9, 101, -1] {
        let body = json!({ "study_record": study, "slot": slot });
        assert_eq!(
            study_check_body(&repo, id, Some(b"kiosk-9"), body).await.0,
            StatusCode::OK
        );
    }
    let body = json!({ "study_record": study, "slot": 100 });
    assert_eq!(
        study_check_body(&repo, id, Some(b"kiosk-9"), body).await.0,
        StatusCode::OK
    );

    let events = repo.study_events.lock().unwrap().clone();
    assert_eq!(events.len(), 6);
    let learned = v["learned"].as_i64().unwrap() as i32;
    let first = &events[0].1;
    assert_eq!(
        first,
        &NewStudyCheckEvent {
            device_id: "kiosk-9".into(),
            slot: None,
            employee_id: id,
            keep: false,
            learned,
            // 本人に合格して他の誰とも合わない件 (0 と 3)・持ち主に合格しない件 (7)・他の人とも合う件 (7 と 8)
            passed: 2,
            owner_failed: 1,
            others_matched: 2,
            kept: None,
        }
    );
    // 消す処理は返した件数を持つ
    assert_eq!(events[1].1.slot, Some(10));
    assert!(events[1].1.keep);
    assert_eq!(
        events[1].1.kept,
        Some(kept["kept"].as_i64().unwrap() as i32)
    );
    let slots: Vec<Option<i32>> = events.iter().skip(2).map(|e| e.1.slot).collect();
    assert_eq!(slots, vec![None, None, None, Some(100)]);

    // 記録の書き込みが失敗しても確かめの応答は変わらない
    repo.fail_shot_methods
        .lock()
        .unwrap()
        .push("insert_study_check_event");
    let (status, again) = study_check(&repo, id, Some(b"kiosk-9"), &study).await;
    assert_eq!((status, &again), (StatusCode::OK, &v));
    assert_eq!(repo.study_events.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn purge_match_events_is_part_of_the_repo_contract() {
    let repo = FakeRepo::default();
    assert_eq!(repo.purge_match_events().await.unwrap(), 0);
    repo.fail_shot_methods
        .lock()
        .unwrap()
        .push("purge_match_events");
    assert!(repo.purge_match_events().await.is_err());
}

#[tokio::test]
async fn report_run_looks_up_device_names_for_match_and_study_events_and_writes_the_sections() {
    let repo = FakeRepo::default();
    let (matched, studied, quiet) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    *repo.report_tenants.lock().unwrap() = vec![matched, studied, quiet];
    let event = crate::report_events::MatchEvent {
        at: "2026-11-08T22:12:00Z".parse().unwrap(),
        device_id: "kiosk-1".into(),
        mode: "identify".into(),
        expected_id: None,
        expected_name: None,
        result: "NOMATCH".into(),
        slot: None,
        slot_id: None,
        slot_name: None,
        via: None,
        rule: None,
        score: None,
        threshold: None,
        fv_slot: Some(0),
        fp_slot: None,
        fv_score: None,
        learned_slot: None,
        gray: Some(58),
        xg: None,
        frames: None,
        ident_ms: None,
        error: None,
    };
    let mut facts = facts_for(&["a@example.com"]);
    facts.match_events = vec![event];
    repo.report_facts.lock().unwrap().push((matched, facts));
    let mut facts = facts_for(&["a@example.com"]);
    facts.study_events = vec![crate::report_events::StudyEvent {
        at: "2026-11-08T22:12:00Z".parse().unwrap(),
        device_id: "kiosk-1".into(),
        slot: Some(10),
        employee_id: Uuid::new_v4(),
        name: Some("山田".into()),
        keep: true,
        owner_failed: 1,
        others_matched: 0,
        kept: Some(3),
    }];
    repo.report_facts.lock().unwrap().push((studied, facts));
    repo.report_facts
        .lock()
        .unwrap()
        .push((quiet, facts_for(&["a@example.com"])));
    let labels = Arc::new(FakeLabels {
        names: Some(vec![("kiosk-1", "事務所")]),
        ..Default::default()
    });
    let shared_labels: SharedDeviceLabels = labels.clone();
    let mailer = Arc::new(FakeMailer::default());
    let shared: SharedMailer = mailer.clone();
    let (_, log) = logger();
    let summary = report::run(&repo, Some(shared), Some(shared_labels), &log, now())
        .await
        .unwrap();
    assert_eq!(summary.sent, 3);
    // 照合か覚えの確かめの行があるテナントだけ、1 回ずつ引く
    assert_eq!(*labels.calls.lock().unwrap(), vec![matched, studied]);
    let sent = mailer.sent.lock().unwrap();
    // 警告には数えない
    assert!(sent[0].body.contains("警告はありません"));
    assert!(sent[0]
        .body
        .contains("・事務所: 照合 1 回 = 成功 0 / 不一致 1 (うち 静脈の層が候補なし (FV=0) 1・"));
    assert!(sent[0]
        .body
        .contains("07:12 事務所 1:N: 不一致 (FV=0 / Gray 58)\n"));
    assert!(sent[0].body.contains("【この日報の見方】\n・点呼:"));
    assert!(sent[1].body.contains(
        "【前日の覚えの確かめ】\n事務所\n・山田さん (10番): 確かめ 1 回 (うち消す処理 1)"
    ));
    // 照合が無い日は見方に照合の読み方を載せない
    assert!(!sent[1].body.contains("【この日報の見方】"));
    assert!(sent[2]
        .body
        .contains("【前日の人ごとの成否】\n前日の照合はありません\n"));
}

/// 不一致の照合の記録を送る (1:1 なら `expected` が本人)。`at` は端末で結果を受けた時刻
async fn post_nomatch_event(
    repo: &Arc<FakeRepo>,
    device: &str,
    at: &str,
    expected: Option<Uuid>,
) -> StatusCode {
    let body = json!({
        "mode": if expected.is_some() { "verify" } else { "identify" },
        "expected_employee_id": expected,
        "result": "NOMATCH",
        "captured_at": at,
    });
    post_match_event(repo, Some(device.as_bytes()), body)
        .await
        .0
}

/// 宛先 1 つと送り手を載せた repo (送った mail は返す mailer から読む)
fn alert_repo() -> (Arc<FakeRepo>, Arc<FakeMailer>) {
    let repo = Arc::new(FakeRepo::default());
    let mailer = Arc::new(FakeMailer::default());
    let shared: SharedMailer = mailer.clone();
    *repo.mailer.lock().unwrap() = Some(shared);
    *repo.recipients.lock().unwrap() = vec!["a@example.com".into()];
    (repo, mailer)
}

#[tokio::test]
async fn mismatch_alert_mails_from_the_second_nomatch_within_ten_minutes_and_every_time_after() {
    let (repo, mailer) = alert_repo();
    let yamada = repo.add_employee("山田 太郎");
    // 1 回目は送らない
    assert_eq!(
        post_nomatch_event(&repo, "kiosk-1", "2026-11-09T01:00:00Z", Some(yamada)).await,
        StatusCode::CREATED
    );
    assert!(mailer.sent.lock().unwrap().is_empty());
    // 別の端末の不一致は数えない。照合できた回・照合が終わらなかった回も数えない
    post_nomatch_event(&repo, "kiosk-2", "2026-11-09T01:05:00Z", None).await;
    for result in ["IDENTIFIED", "ERROR"] {
        let body =
            json!({ "mode": "identify", "result": result, "captured_at": "2026-11-09T01:06:00Z" });
        post_match_event(&repo, Some(b"kiosk-1"), body).await;
    }
    assert!(mailer.sent.lock().unwrap().is_empty());
    // 10 分以内の 2 回目 (JST 10:05:00 = UTC 01:05:00) で 1 通。1:N は誰か分からない
    post_nomatch_event(&repo, "kiosk-1", "2026-11-09T01:05:00Z", None).await;
    {
        let sent = mailer.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].to, "a@example.com");
        assert_eq!(sent[0].subject, "指静脈の不一致が続いています (kiosk-1)");
        assert_eq!(
            sent[0].body,
            "端末 kiosk-1 で、指静脈の不一致が 10 分以内に 2 回ありました。\n\n\
             ・10:00:00 山田 太郎 さん\n\
             ・10:05:00 誰か分からない (1:N)\n\n\
             詳しくは翌朝の日報に載ります。\n"
        );
    }
    // 3 回目以降も毎回送る (窓は 3 回を数える)
    post_nomatch_event(&repo, "kiosk-1", "2026-11-09T01:08:00Z", Some(yamada)).await;
    {
        let sent = mailer.sent.lock().unwrap();
        assert_eq!(sent.len(), 2);
        assert!(sent[1].body.contains("10 分以内に 3 回ありました"));
        assert!(sent[1].body.contains("・10:08:00 山田 太郎 さん\n"));
    }
    // 11 分空いた不一致は、窓に前の記録が入らないので送らない (10:08 の 10 分より前 = 10:18:01 より後ろ)
    post_nomatch_event(&repo, "kiosk-1", "2026-11-09T01:19:00Z", Some(yamada)).await;
    assert_eq!(mailer.sent.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn mismatch_alert_uses_the_device_name_and_one_line_names() {
    let (repo, mailer) = alert_repo();
    let id = repo.add_employee("山田\n太郎");
    let labels: SharedDeviceLabels = Arc::new(FakeLabels {
        names: Some(vec![("kiosk-1", "事務所\n一階")]),
        ..Default::default()
    });
    *repo.labels.lock().unwrap() = Some(labels);
    post_nomatch_event(&repo, "kiosk-1", "2026-11-09T01:00:00Z", Some(id)).await;
    post_nomatch_event(&repo, "kiosk-1", "2026-11-09T01:01:00Z", Some(id)).await;
    let sent = mailer.sent.lock().unwrap();
    assert_eq!(
        sent[0].subject,
        "指静脈の不一致が続いています (事務所 一階)"
    );
    assert!(sent[0].body.starts_with("端末 事務所 一階 で、"));
    assert!(sent[0].body.contains("・10:00:00 山田 太郎 さん\n"));
}

#[tokio::test]
async fn mismatch_alert_never_fails_the_endpoint() {
    // 送り手が無い・宛先が無い: 保存して成功 (送らない)
    let repo = Arc::new(FakeRepo::default());
    for at in ["2026-11-09T01:00:00Z", "2026-11-09T01:01:00Z"] {
        assert_eq!(
            post_nomatch_event(&repo, "kiosk-1", at, None).await,
            StatusCode::CREATED
        );
    }
    assert_eq!(repo.match_events.lock().unwrap().len(), 2);
    let (repo, mailer) = alert_repo();
    repo.recipients.lock().unwrap().clear();
    for at in ["2026-11-09T01:00:00Z", "2026-11-09T01:01:00Z"] {
        assert_eq!(
            post_nomatch_event(&repo, "kiosk-1", at, None).await,
            StatusCode::CREATED
        );
    }
    assert!(mailer.sent.lock().unwrap().is_empty());
    // 判定が DB エラー・メールの失敗: 保存して成功
    let (repo, _) = alert_repo();
    let failing: SharedMailer = Arc::new(FakeMailer {
        fail_to: Some("a@example.com"),
        ..Default::default()
    });
    *repo.mailer.lock().unwrap() = Some(failing);
    for at in ["2026-11-09T01:00:00Z", "2026-11-09T01:01:00Z"] {
        assert_eq!(
            post_nomatch_event(&repo, "kiosk-1", at, None).await,
            StatusCode::CREATED
        );
    }
    repo.fail_shot_methods
        .lock()
        .unwrap()
        .push("mismatch_decision");
    assert_eq!(
        post_nomatch_event(&repo, "kiosk-1", "2026-11-09T01:02:00Z", None).await,
        StatusCode::CREATED
    );
    assert_eq!(repo.match_events.lock().unwrap().len(), 3);
}

/// 認証ログの不一致を送る (本人 = `id`)
async fn post_nomatch_shot(repo: &Arc<FakeRepo>, id: Uuid, at: &str) -> StatusCode {
    let mut body = shot_body(id, &chara_shot(7));
    body["module"] = json!({ "result": "NOMATCH", "hit": "none" });
    body["captured_at"] = json!(at);
    post_shot(repo, body).await.0
}

#[tokio::test]
async fn mismatch_alert_from_auth_shots_only_for_devices_that_send_no_match_events() {
    let (repo, mailer) = alert_repo();
    let id = enrolled_7(&repo);
    // 照合の記録を送らない端末 (kiosk-1): 認証ログの不一致で数える
    assert_eq!(
        post_nomatch_shot(&repo, id, "2026-11-09T01:00:00Z").await,
        StatusCode::OK
    );
    assert!(mailer.sent.lock().unwrap().is_empty());
    // 照合できた回は数えない
    let body = shot_body(id, &chara_shot(7));
    assert_eq!(post_shot(&repo, body).await.0, StatusCode::OK);
    assert!(mailer.sent.lock().unwrap().is_empty());
    post_nomatch_shot(&repo, id, "2026-11-09T01:03:00Z").await;
    {
        let sent = mailer.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].subject, "指静脈の不一致が続いています (kiosk-1)");
        assert_eq!(
            sent[0].body,
            "端末 kiosk-1 で、指静脈の不一致が 10 分以内に 2 回ありました。\n\n\
             ・10:00:00 山田 さん\n\
             ・10:03:00 山田 さん\n\n\
             詳しくは翌朝の日報に載ります。\n"
        );
    }
    // 11 分空けば送らない
    post_nomatch_shot(&repo, id, "2026-11-09T01:20:00Z").await;
    assert_eq!(mailer.sent.lock().unwrap().len(), 1);
    // 照合の記録を送る端末の認証ログでは送らない (照合の記録の口が送る)
    let body = json!({ "mode": "identify", "result": "IDENTIFIED", "captured_at": "2026-11-09T01:21:00Z" });
    post_match_event(&repo, Some(b"kiosk-1"), body).await;
    post_nomatch_shot(&repo, id, "2026-11-09T01:22:00Z").await;
    assert_eq!(mailer.sent.lock().unwrap().len(), 1);
}

async fn post_enroll_report(
    repo: &Arc<FakeRepo>,
    device: Option<&[u8]>,
    body: Value,
) -> (StatusCode, Value) {
    let headers: Vec<(&str, &[u8])> = device.map(|d| ("x-device-id", d)).into_iter().collect();
    call_full(repo, None, &headers, "POST", "/vein/enroll-reports", body).await
}

fn rival(id: Uuid, scores: [i64; 3], coarse: Option<i64>) -> Value {
    json!({ "employee_id": id, "scores": scores, "coarse": coarse })
}

#[tokio::test]
async fn enroll_report_mails_a_success_with_names_and_the_device_label() {
    let (repo, mailer) = alert_repo();
    let me = repo.add_employee("山田 太郎");
    let rival_a = repo.add_employee("鈴木\n花子");
    let labels = Arc::new(FakeLabels {
        names: Some(vec![("kiosk-1", "事務所 一階")]),
        ..Default::default()
    });
    let shared: SharedDeviceLabels = labels;
    *repo.labels.lock().unwrap() = Some(shared);
    let body = json!({
        "result": "success", "employee_id": me, "shots": 7, "kept": 6, "line": "A",
        "outcome": "auto_approved", "others_skipped": 2,
        "shot_results": [
            { "n": 3, "verdict": "other", "rival": rival(rival_a, [60, 61, 80], Some(12)) },
            { "n": 1, "verdict": "ok" },
            { "n": 2, "verdict": "self" },
        ],
        "near": [{ "shot": 4, "employee_id": rival_a, "scores": [50, 51, 70], "coarse": null }],
    });
    let (status, v) = post_enroll_report(&repo, Some(b"kiosk-1"), body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v, json!({ "sent": true, "delivered": 1, "failed": 0 }));
    let sent = mailer.sent.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].to, "a@example.com");
    assert_eq!(
        sent[0].subject,
        "指静脈の登録: 山田 太郎 さん 成功 (事務所 一階)"
    );
    assert_eq!(
        sent[0].body,
        "山田 太郎 さんの指静脈の登録が終わりました (端末 事務所 一階)。\n\n\
         結果: 成功 (6 枚で登録)\n撮影: 7 回\n線: A\n承認: 自動承認\n\
         比べる相手から外した人数: 2\n\n\
         枚ごとの判定:\n\
         ・1 枚目: ○\n\
         ・2 枚目: × 自分の他の枚と合わない\n\
         ・3 枚目: × 他の人と似ている (鈴木 花子 さん・点数 60/61/80 ・粗い比較 12)\n\n\
         参考 (規則 A はかすったが、厳しい線に届かなかった相手。枚は抜いていません):\n\
         ・4 枚目: 鈴木 花子 さん・点数 50/51/70 ・粗い比較 -\n"
    );
}

#[tokio::test]
async fn enroll_report_mails_a_failure_with_counts_and_fallbacks() {
    let (repo, mailer) = alert_repo();
    let me = repo.add_employee("山田 太郎");
    let stranger = Uuid::new_v4();
    // 端末の header が無い・端末名を引けない・知らない相手
    let body = json!({
        "result": "failure", "employee_id": me, "reason": "not_enough", "shots": 10, "kept": 4,
        "shot_results": [
            { "n": 1, "verdict": "self" },
            { "n": 2, "verdict": "other", "rival": rival(stranger, [1, 2, 3], None) },
        ],
    });
    let (status, v) = post_enroll_report(&repo, None, body).await;
    assert_eq!((status, v["sent"].as_bool()), (StatusCode::OK, Some(true)));
    {
        let sent = mailer.sent.lock().unwrap();
        assert_eq!(
            sent[0].subject,
            "指静脈の登録: 山田 太郎 さん 失敗 (端末不明)"
        );
        assert_eq!(
            sent[0].body,
            "山田 太郎 さんの指静脈の登録が終わりました (端末 端末不明)。\n\n\
             結果: 失敗\n理由: 良い撮影が 6 枚そろわなかった\n撮影: 10 回 (残せた枚: 4)\n\
             自分の他の枚と合わない枚: 1\n他の人と似ていた枚: 1\n\
             比べる相手から外した人数: -\n\n\
             枚ごとの判定:\n\
             ・1 枚目: × 自分の他の枚と合わない\n\
             ・2 枚目: × 他の人と似ている (不明な乗務員 さん・点数 1/2/3 ・粗い比較 -)\n"
        );
    }
    // 理由の言い方と承認の言い方
    for (reason, text) in [
        (Some("others_unavailable"), "他の人の記録を取れなかった"),
        (Some("collision"), "モジュールの重複検査で他の人と一致した"),
        (Some("通信が\n切れた"), "通信が 切れた"),
        (None, "不明"),
    ] {
        let mut body = json!({ "result": "failure", "employee_id": me });
        if let Some(r) = reason {
            body["reason"] = json!(r);
        }
        post_enroll_report(&repo, Some(b"kiosk-1"), body).await;
        let sent = mailer.sent.lock().unwrap();
        let last = sent.last().unwrap();
        assert!(last.body.contains(&format!("理由: {text}\n")), "{text}");
        // 端末名を引けない (labels 無し) ときは端末の id の頭
        assert!(last.subject.ends_with("(kiosk-1)"));
    }
    for (outcome, text) in [
        ("pending", "承認待ち"),
        ("device_pending", "この端末だけ承認待ち"),
    ] {
        let body = json!({ "result": "success", "employee_id": me, "outcome": outcome });
        post_enroll_report(&repo, Some(b"kiosk-1"), body).await;
        let sent = mailer.sent.lock().unwrap();
        assert!(sent
            .last()
            .unwrap()
            .body
            .contains(&format!("承認: {text}\n")));
    }
    let body = json!({ "result": "success", "employee_id": me });
    post_enroll_report(&repo, Some(b"kiosk-1"), body).await;
    let sent = mailer.sent.lock().unwrap();
    assert!(sent.last().unwrap().body.contains("承認: 不明\n"));
}

#[tokio::test]
async fn enroll_report_checks_the_input_and_never_needs_a_recipient() {
    let (repo, mailer) = alert_repo();
    let me = repo.add_employee("山田");
    let ok = || json!({ "result": "success", "employee_id": me });
    let r = rival(me, [1, 2, 3], Some(4));
    let bad = vec![
        json!({ "result": "maybe", "employee_id": me }),
        json!({ "result": "success", "employee_id": me, "reason": "x".repeat(65) }),
        json!({ "result": "success", "employee_id": me, "line": "x".repeat(65) }),
        json!({ "result": "success", "employee_id": me, "outcome": "done" }),
        json!({ "result": "success", "employee_id": me, "shots": -1 }),
        json!({ "result": "success", "employee_id": me, "kept": 100001 }),
        json!({ "result": "success", "employee_id": me, "others_skipped": -5 }),
        json!({ "result": "success", "employee_id": me,
                "shot_results": (0..21).map(|n| json!({ "n": n, "verdict": "ok" })).collect::<Vec<_>>() }),
        json!({ "result": "success", "employee_id": me, "shot_results": [{ "n": -1, "verdict": "ok" }] }),
        json!({ "result": "success", "employee_id": me, "shot_results": [{ "n": 1, "verdict": "bad" }] }),
        json!({ "result": "success", "employee_id": me, "shot_results": [{ "n": 1, "verdict": "ok", "rival": r }] }),
        json!({ "result": "success", "employee_id": me, "shot_results": [{ "n": 1, "verdict": "other" }] }),
        json!({ "result": "success", "employee_id": me,
                "shot_results": [{ "n": 1, "verdict": "other", "rival": rival(me, [1, 2, 3], Some(-1)) }] }),
        json!({ "result": "success", "employee_id": me,
                "shot_results": [{ "n": 1, "verdict": "other", "rival": { "employee_id": me, "scores": [1, 2] } }] }),
        json!({ "result": "success", "employee_id": me,
                "shot_results": [{ "n": 1, "verdict": "other", "rival": { "employee_id": me, "scores": [1, 2, 100001] } }] }),
        json!({ "result": "success", "employee_id": me,
                "near": (0..101).map(|_| json!({ "shot": 1, "employee_id": me, "scores": [1, 2, 3] })).collect::<Vec<_>>() }),
        json!({ "result": "success", "employee_id": me, "near": [{ "shot": -1, "employee_id": me, "scores": [1, 2, 3] }] }),
        json!({ "result": "success", "employee_id": me, "near": [{ "shot": 1, "employee_id": me, "scores": [1, 2] }] }),
    ];
    for body in bad {
        let (status, v) = post_enroll_report(&repo, Some(b"kiosk-1"), body).await;
        assert_eq!(
            (status, &v["error"]),
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                &json!("invalid_enroll_report")
            )
        );
    }
    let (status, v) = post_enroll_report(&repo, Some(b"bad id!"), ok()).await;
    assert_eq!(
        (status, &v["error"]),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            &json!("invalid_device_id")
        )
    );
    assert!(mailer.sent.lock().unwrap().is_empty());
    // 宛先が無い
    repo.recipients.lock().unwrap().clear();
    let (status, v) = post_enroll_report(&repo, Some(b"kiosk-1"), ok()).await;
    assert_eq!(
        (status, v),
        (
            StatusCode::OK,
            json!({ "sent": false, "reason": "no_recipients" })
        )
    );
    // DB エラー
    repo.fail_shot_methods
        .lock()
        .unwrap()
        .push("enroll_report_context");
    let (status, _) = post_enroll_report(&repo, Some(b"kiosk-1"), ok()).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    // 送り手が無い
    let repo = Arc::new(FakeRepo::default());
    let (status, v) = post_enroll_report(&repo, None, ok()).await;
    assert_eq!(
        (status, v),
        (
            StatusCode::OK,
            json!({ "sent": false, "reason": "mail_unavailable" })
        )
    );
}

#[tokio::test]
async fn enroll_report_counts_a_failed_send_and_ignores_unfindable_labels() {
    let (repo, _) = alert_repo();
    let me = repo.add_employee("山田");
    let failing: SharedMailer = Arc::new(FakeMailer {
        fail_to: Some("a@example.com"),
        ..Default::default()
    });
    *repo.mailer.lock().unwrap() = Some(failing);
    // 端末名を引けない引き手
    let labels: SharedDeviceLabels = Arc::new(FakeLabels::default());
    *repo.labels.lock().unwrap() = Some(labels);
    let body = json!({ "result": "success", "employee_id": me });
    let (status, v) = post_enroll_report(&repo, Some(b"kiosk-1"), body).await;
    assert_eq!(
        (status, v),
        (
            StatusCode::OK,
            json!({ "sent": false, "delivered": 0, "failed": 1 })
        )
    );
}

// --- 基の記録から本を抜く (Refs ippoan/alc-app#745) ---

/// 6 本の module の記録: 山田の本 (種 7) の 4 本に、他の人 (種 8) の指が 2 本紛れている (位置 4・5)。
fn contaminated_6() -> String {
    template_of_seeds(&[7, 7, 7, 7, 8, 8])
}

/// 管理者として `POST /vein/templates/{id}/base-trim`。
async fn base_trim(repo: &Arc<FakeRepo>, id: Uuid, remove: Value) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{id}/base-trim");
    call_as(
        repo,
        Some("admin"),
        "POST",
        &uri,
        json!({ "removed_indexes": remove }),
    )
    .await
}

/// 管理者として `GET /vein/templates/{id}/base-trim` (`query` は `?` の後ろ)。
async fn base_candidates(repo: &Arc<FakeRepo>, id: Uuid, query: &str) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{id}/base-trim?{query}");
    call_as(repo, Some("admin"), "GET", &uri, Value::Null).await
}

/// 管理者として `POST /vein/templates/{id}/base-trim/revert`。
async fn base_revert(repo: &Arc<FakeRepo>, id: Uuid) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{id}/base-trim/revert");
    call_as(repo, Some("admin"), "POST", &uri, Value::Null).await
}

#[tokio::test]
async fn base_trim_paths_are_admin_only() {
    let repo = Arc::new(FakeRepo::default());
    let id = Uuid::new_v4();
    let (get, trim_uri, revert) = (
        format!("/vein/templates/{id}/base-trim?partner_id={id}"),
        format!("/vein/templates/{id}/base-trim"),
        format!("/vein/templates/{id}/base-trim/revert"),
    );
    for role in [None, Some("user")] {
        for (method, uri, b) in [
            ("GET", get.as_str(), Value::Null),
            ("POST", trim_uri.as_str(), json!({ "removed_indexes": [0] })),
            ("POST", revert.as_str(), Value::Null),
        ] {
            let (status, _) = call_as(&repo, role, method, uri, b).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{method} {uri} {role:?}");
        }
    }
}

#[tokio::test]
async fn base_trim_rewrites_the_base_keeps_the_original_and_serves_every_device() {
    let repo = Arc::new(FakeRepo::default());
    let original = contaminated_6();
    let id = approved_module(&repo, "山田", &original, Some("kiosk-1"));
    let before = repo.rows.lock().unwrap()[0].updated_at;

    // 他の人の指 (位置 4・5) を抜く (同じ位置を重ねても 1 つ)
    let (status, v) = base_trim(&repo, id, json!([5, 4, 4])).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (&v["employee_id"], &v["removed_indexes"]),
        (&json!(id), &json!([4, 5]))
    );
    assert!(v["base_trimmed_at"].is_string() && v["updated_at"].is_string());
    let kept = template_of_seeds(&[7, 7, 7, 7]);
    let row = repo.rows.lock().unwrap()[0].clone();
    assert_eq!(count_of(&row.template), 4);
    assert_eq!(
        auth_shots::count_passing_entries(&template_of_seeds(&[8]), &row.template),
        Some((0, 1))
    );
    assert_eq!(
        auth_shots::count_passing_entries(&kept, &row.template),
        Some((4, 4))
    );
    // updated_at を進める (端末の同期が書き直す)。元の記録は退避してある
    assert!(row.updated_at > before);
    {
        let trims = repo.base_trims.lock().unwrap();
        assert_eq!(trims[0].1, original);
        assert_eq!(trims[0].2.removed_indexes, vec![4, 5]);
        assert_eq!(trims[0].2.trimmed_by_user_id, Some(ADMIN_ID));
    }

    // 配信は基を読むので、どの端末にも (端末の指定が無くても) 抜いた後の記録が行く
    for device in [&b"kiosk-1"[..], b"kiosk-2"] {
        let (_, v) = get_modules_as(&repo, device).await;
        assert_eq!(v["templates"][0]["record"], json!(row.template), "{v}");
    }
    let (_, v) = call(&repo, "GET", "/vein/module-templates", Value::Null).await;
    assert_eq!(v["templates"][0]["record"], json!(row.template));

    // 承認済みの一覧に、抜いている本と時刻が出る (記録は出ない)
    let (_, v) = list_as_admin(&repo, "approved").await;
    assert_eq!(v[0]["base_trim"]["removed_indexes"], json!([4, 5]));
    assert!(v[0]["base_trim"]["trimmed_at"].is_string());
    assert_eq!(v[0]["base_trim"]["trimmed_by_user_id"], json!(ADMIN_ID));
    assert_eq!(v[0].get("template"), None);

    // 抜き直すと、退避した元の記録から組み直す (二重に抜かない): 位置 0 だけなら 5 本、元は変わらない
    let (status, v) = base_trim(&repo, id, json!([0])).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["removed_indexes"], json!([0]));
    let row = repo.rows.lock().unwrap()[0].clone();
    assert_eq!(count_of(&row.template), 5);
    assert_eq!(repo.base_trims.lock().unwrap()[0].1, original);
    let (_, v) = list_as_admin(&repo, "approved").await;
    assert_eq!(v[0]["base_trim"]["removed_indexes"], json!([0]));

    // 元に戻す: 退避した元の記録に戻り、updated_at が進み、跡が消える。もう一度は 404
    let before = row.updated_at;
    let (status, _) = base_revert(&repo, id).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let row = repo.rows.lock().unwrap()[0].clone();
    assert_eq!(row.template, original);
    assert!(row.updated_at > before);
    assert!(repo.base_trims.lock().unwrap().is_empty());
    assert_eq!(
        error_of(base_revert(&repo, id).await),
        (StatusCode::NOT_FOUND, json!("base_trim_not_found"))
    );
    let (_, v) = list_as_admin(&repo, "approved").await;
    assert_eq!(v[0].get("base_trim"), None);
}

#[tokio::test]
async fn base_trim_enforces_the_limits_and_reports_errors() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(&repo, "山田", &contaminated_6(), Some("kiosk-1"));
    let five = approved_module(&repo, "鈴木", &template_of_seeds(&[1, 2, 3, 4, 5]), None);
    let junk = approved_module(&repo, "読めない", &record(4), None);
    let nobody = Uuid::new_v4();
    let unprocessable = StatusCode::UNPROCESSABLE_ENTITY;
    let cases = [
        (id, json!([0, 1, 2]), unprocessable, "too_many_removed"),
        (id, json!([]), unprocessable, "invalid_remove_indexes"),
        (id, json!([6]), unprocessable, "invalid_remove_indexes"),
        // 5 本から 2 本抜くと 3 本しか残らない
        (five, json!([0, 1]), unprocessable, "too_few_remaining"),
        (junk, json!([0]), unprocessable, "unreadable_record"),
        (
            nobody,
            json!([0]),
            StatusCode::NOT_FOUND,
            "no_approved_module_record",
        ),
    ];
    for (who, remove, status, code) in cases {
        assert_eq!(
            error_of(base_trim(&repo, who, remove.clone()).await),
            (status, json!(code)),
            "{remove}"
        );
    }
    assert!(repo.base_trims.lock().unwrap().is_empty());
    // 5 本から 1 本なら 4 本残るので通る
    assert_eq!(base_trim(&repo, five, json!([0])).await.0, StatusCode::OK);
    // 承認待ちの行は対象外
    repo.pending.lock().unwrap().push(id);
    assert_eq!(
        error_of(base_trim(&repo, id, json!([4])).await),
        (StatusCode::NOT_FOUND, json!("no_approved_module_record"))
    );
    repo.pending.lock().unwrap().clear();
    // 読んだ後に登録し直された・他で抜かれた (版が変わった): 409 で何も書かない
    let original = repo.template_of(id);
    repo.conflict.store(true, Ordering::SeqCst);
    assert_eq!(
        error_of(base_trim(&repo, id, json!([4])).await),
        (StatusCode::CONFLICT, json!("base_changed"))
    );
    repo.conflict.store(false, Ordering::SeqCst);
    assert_eq!(repo.template_of(id), original);
    // DB エラーは 500
    for method in ["base_record", "base_trim"] {
        repo.fail_exclusion_methods.lock().unwrap().push(method);
        assert_eq!(
            base_trim(&repo, id, json!([4])).await.0,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{method}"
        );
        repo.fail_exclusion_methods.lock().unwrap().clear();
    }
    repo.fail_exclusion_methods
        .lock()
        .unwrap()
        .push("base_trim_revert");
    assert_eq!(
        base_revert(&repo, id).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    repo.fail_exclusion_methods.lock().unwrap().clear();
}

#[tokio::test]
async fn base_candidates_score_the_original_books_and_show_the_trim() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(&repo, "山田", &contaminated_6(), Some("kiosk-1"));
    let partner = approved_module(&repo, "佐藤", &template_of_seeds(&[8, 8, 8]), None);

    let (status, v) = base_candidates(&repo, id, "").await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (&v["record_kind"], &v["base_trim"], &v["partner_source"]),
        (&json!("base"), &Value::Null, &Value::Null)
    );
    assert_eq!(v["templates"].as_array().unwrap().len(), 6);
    assert_eq!(v["templates"][4].get("partner"), Some(&Value::Null));

    // 相手 (佐藤の基の記録) との点数: 他の人の指 (位置 4・5) だけが相手に合う
    let (_, v) = base_candidates(&repo, id, &format!("partner_id={partner}")).await;
    assert_eq!(v["partner_source"], "record");
    let matches_partner: Vec<bool> = v["templates"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["partner"]["pass"].as_bool().unwrap())
        .collect();
    assert_eq!(
        matches_partner,
        [false, false, false, false, true, true],
        "{v}"
    );

    // 抜いた後も、候補は退避した元の記録の 6 本 (位置は元の中での順) で、抜いている本が base_trim に出る
    assert_eq!(base_trim(&repo, id, json!([4, 5])).await.0, StatusCode::OK);
    let (_, v) = base_candidates(&repo, id, "").await;
    assert_eq!(v["templates"].as_array().unwrap().len(), 6);
    assert_eq!(v["base_trim"]["removed_indexes"], json!([4, 5]));
    assert!(v["base_trim"]["trimmed_at"].is_string());
    assert_eq!(v["base_trim"]["trimmed_by_user_id"], json!(ADMIN_ID));

    // 相手の基の記録が無ければ、重複の通知で撮った 1 本
    let nobody = Uuid::new_v4();
    repo.captures
        .lock()
        .unwrap()
        .push(((nobody, id, String::new()), template_of_seeds(&[8])));
    let (_, v) = base_candidates(&repo, id, &format!("partner_id={nobody}")).await;
    assert_eq!(v["partner_source"], "capture");

    // 失敗
    assert_eq!(
        error_of(base_candidates(&repo, id, &format!("partner_id={id}")).await),
        (StatusCode::BAD_REQUEST, json!("same_employee"))
    );
    assert_eq!(
        error_of(base_candidates(&repo, nobody, "").await),
        (StatusCode::NOT_FOUND, json!("no_approved_module_record"))
    );
    let junk = approved_module(&repo, "読めない", &record(4), None);
    assert_eq!(
        error_of(base_candidates(&repo, junk, "").await),
        (StatusCode::UNPROCESSABLE_ENTITY, json!("unreadable_record"))
    );
    for method in ["base_record", "enrolling_capture"] {
        repo.fail_exclusion_methods.lock().unwrap().push(method);
        assert_eq!(
            base_candidates(&repo, id, &format!("partner_id={nobody}"))
                .await
                .0,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{method}"
        );
        repo.fail_exclusion_methods.lock().unwrap().clear();
    }
    repo.fail.store(true, Ordering::SeqCst);
    assert_eq!(
        base_candidates(&repo, id, "").await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

/// 基を書き換えたときの影響 (1): 自動承認の「他の人」の見比べは、書き換え後の基の記録で照らす。
#[tokio::test]
async fn auto_approval_checks_others_against_their_rewritten_base() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    // 佐藤の基の記録に、山田の指 (種 7) が 2 本紛れている
    let other = approved_module(&repo, "佐藤", &template_of_seeds(&[8, 8, 8, 8, 7, 7]), None);
    let own = template_of_seeds(&[7, 7, 7, 7, 7, 7]);
    let (_, v) = register_from(&repo, id, b"bp-1", &own).await;
    assert_eq!(
        (&v["auto_approved"], &v["auto_approve_blocked"]),
        (&json!(false), &json!("near_other")),
        "{v}"
    );
    // 佐藤の基から紛れた指を抜くと、同じ登録が自動で承認される
    assert_eq!(
        base_trim(&repo, other, json!([4, 5])).await.0,
        StatusCode::OK
    );
    let (_, v) = register_from(&repo, id, b"bp-2", &own).await;
    assert_eq!(v["auto_approved"], true, "{v}");
    assert_eq!(v.get("others_people"), None);
}

/// 基を書き換えたときの影響 (2): 本人の側 (承認済みの記録と合う件の数) も、書き換え後の基の記録で数える。
#[tokio::test]
async fn auto_approval_counts_the_owners_matches_against_the_rewritten_base() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(&repo, "山田", &template_of_seeds(&[8, 8, 7, 7, 7, 7]), None);
    let own = template_of_seeds(&[8, 8, 8, 8, 7, 7]);
    // 本人の基は 2 本が種 8・4 本が種 7。登録した記録 (種 8 が 4 本・種 7 が 2 本) は 6 件とも基のどれかに合う
    let (_, v) = register_from(&repo, id, b"bp-1", &own).await;
    assert_eq!(v["matched"], 6, "{v}");
    // 基の種 8 の 2 本を抜くと、種 8 の 4 件は基に合わなくなる (合うのは種 7 の 2 件)。比べるのは書き換え後の基の記録
    // (前の登録の端末ごとの記録は外して、基だけで数える)
    repo.device_records.lock().unwrap().clear();
    assert_eq!(base_trim(&repo, id, json!([0, 1])).await.0, StatusCode::OK);
    let (_, v) = register_from(&repo, id, b"bp-2", &own).await;
    assert_eq!(
        (
            &v["matched"],
            &v["auto_approved"],
            &v["auto_approve_blocked"]
        ),
        (&json!(2), &json!(false), &json!("too_few_matches")),
        "{v}"
    );
}

/// 基を書き換えたときの影響 (3): 端末ごとの本を抜いた記録が効いている端末では、そちらが優先 (今と同じ)。
#[tokio::test]
async fn a_per_device_trim_wins_over_the_trimmed_base_on_that_device() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(&repo, "山田", &contaminated_6(), Some("kiosk-1"));
    assert_eq!(
        trim(&repo, id, "kiosk-1", json!([5])).await.0,
        StatusCode::OK
    );
    let per_device = repo.trims.lock().unwrap()[0].trimmed_record.clone();
    assert_eq!(base_trim(&repo, id, json!([4, 5])).await.0, StatusCode::OK);
    let base = repo.template_of(id);
    assert_ne!(per_device, base);
    let served = |v: &Value| v["templates"][0].clone();
    let (_, v) = get_modules_as(&repo, b"kiosk-1").await;
    assert_eq!(
        (&served(&v)["record"], &served(&v)["record_kind"]),
        (&json!(per_device), &json!("trimmed"))
    );
    let (_, v) = get_modules_as(&repo, b"kiosk-2").await;
    assert_eq!(served(&v)["record"], json!(base));
}

/// 登録し直すと基の記録は新しい記録になり、抜いた跡と退避は消える。
#[tokio::test]
async fn re_registering_the_base_clears_the_base_trim() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(&repo, "山田", &contaminated_6(), Some("kiosk-1"));
    assert_eq!(base_trim(&repo, id, json!([4, 5])).await.0, StatusCode::OK);
    let (status, _) = put_module(&repo, id, &record(3)).await;
    assert_eq!(status, StatusCode::OK);
    assert!(repo.base_trims.lock().unwrap().is_empty());
}

// --- 端末 ID の表記ゆれ (alarm-<16 進> → alarm:<16 進>) ---

#[test]
fn normalize_device_id_turns_the_hyphen_form_of_an_alarm_id_into_the_colon_form() {
    for (input, expected) in [
        ("alarm-0123abcdEF", "alarm:0123abcdEF"),
        ("alarm:0123abcd", "alarm:0123abcd"),
        // 16 進でない・空・別の接頭辞はそのまま
        ("alarm-xyz", "alarm-xyz"),
        ("alarm-", "alarm-"),
        ("kiosk-1", "kiosk-1"),
        ("bp-1", "bp-1"),
    ] {
        assert_eq!(super::normalize_device_id(input), expected, "{input}");
    }
}

/// 新しく受け取る端末 ID だけをコロン形にそろえる: 本を抜く・外す印・候補・X-Device-Id。保存済みのハイフン形の行は、
/// 完全一致のまま (正規化で急に効かない)。
#[tokio::test]
async fn new_device_ids_are_stored_in_the_colon_form_and_old_hyphen_rows_stay_inert() {
    let repo = Arc::new(FakeRepo::default());
    let (b_record, _) = mixed_b_and_a();
    let b = approved_module(&repo, "鈴木", &b_record, Some("alarm:0123abcd"));
    // 以前に保存されたハイフン形の行 (正規化しても、読む側は完全一致なので当たらない)
    repo.trims.lock().unwrap().push(RecordTrimRow {
        id: Uuid::new_v4(),
        employee_id: b,
        device_id: "alarm-0123abcd".into(),
        removed_indexes: vec![0],
        trimmed_record: template_of_seeds(&[99]),
        created_at: ts(50),
        created_by_user_id: None,
    });
    let (_, v) = get_modules_as(&repo, b"alarm:0123abcd").await;
    assert_eq!(v["templates"][0]["record"], json!(b_record));
    assert_eq!(v["trimmed_employee_ids"], json!([]));
    // ハイフン形の X-Device-Id も、コロン形として読む (保存済みの行には当たらない)
    let (_, v) = get_modules_as(&repo, b"alarm-0123abcd").await;
    assert_eq!(v["templates"][0]["record"], json!(b_record));

    // 管理者が送るハイフン形は、コロン形で保存される (本を抜く・候補・外す印)
    let (status, v) = trim(&repo, b, "alarm-0123abcd", json!([2])).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["device_id"], "alarm:0123abcd");
    let (_, v) = candidates(&repo, &format!("employee_id={b}&device_id=alarm-0123abcd")).await;
    assert_eq!(v["device_id"], "alarm:0123abcd");
    assert_eq!(v["active_trim"]["removed_indexes"], json!([2]));
    let (_, v) = get_modules_as(&repo, b"alarm:0123abcd").await;
    assert_eq!(v["trimmed_employee_ids"], json!([b]));
    let body = json!({ "employee_id": b, "device_id": "alarm-0123abcd" });
    let (status, v) = call_as(
        &repo,
        Some("admin"),
        "POST",
        "/vein/device-exclusions",
        body,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["device_id"], "alarm:0123abcd");
    assert_eq!(
        repo.exclusions.lock().unwrap()[0].device_id,
        "alarm:0123abcd"
    );
    // 保存済みのハイフン形の行は、そのまま残る
    let trims = repo.trims.lock().unwrap();
    assert!(trims.iter().any(|t| t.device_id == "alarm-0123abcd"));
}

// --- 端末へ配っている記録と、端末が書き直した報告 (Refs ippoan/alc-app#745) ---

/// 管理者として `GET /vein/templates/{id}/served-devices` (`query` は `?` の後ろ)。
async fn served(repo: &Arc<FakeRepo>, id: Uuid, query: &str) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{id}/served-devices?{query}");
    call_as(repo, Some("admin"), "GET", &uri, Value::Null).await
}

/// 端末 `device` の鍵で `POST /vein/device-sync-reports`。
async fn post_sync(
    repo: &Arc<FakeRepo>,
    device: Option<&[u8]>,
    body: Value,
) -> (StatusCode, Value) {
    let headers: Vec<(&str, &[u8])> = device.map(|d| ("x-device-id", d)).into_iter().collect();
    call_full(
        repo,
        None,
        &headers,
        "POST",
        "/vein/device-sync-reports",
        body,
    )
    .await
}

fn sync_body(id: Uuid, hash: &str, updated_at: DateTime<Utc>) -> Value {
    json!({
        "employee_id": id,
        "slot": 12,
        "record_hash": hash,
        "record_updated_at": updated_at,
        "written_at": ts(500),
    })
}

fn device_of<'a>(v: &'a Value, id: &str) -> &'a Value {
    v["devices"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["device_id"] == id)
        .unwrap_or_else(|| panic!("{id} が無い: {v}"))
}

#[test]
fn record_hash_is_the_first_six_bytes_of_sha256_in_hex() {
    // SHA-256("abc") = ba7816bf8f01cfea...
    assert_eq!(super::record_hash("abc"), "ba7816bf8f01");
}

#[tokio::test]
async fn served_devices_is_admin_only_and_validates_the_query() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(
        &repo,
        "山田",
        &template_of_seeds(&[7, 7, 7, 7]),
        Some("kiosk-1"),
    );
    let uri = format!("/vein/templates/{id}/served-devices");
    for role in [None, Some("user")] {
        let (status, _) = call_as(&repo, role, "GET", &uri, Value::Null).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{role:?}");
    }
    // 古いアプリの pick は読んで捨てる
    assert_eq!(served(&repo, id, "pick=mix").await.0, StatusCode::OK);
    assert_eq!(
        error_of(served(&repo, id, "device_ids=kiosk-2,bad%20id").await),
        (StatusCode::UNPROCESSABLE_ENTITY, json!("invalid_device_id"))
    );
    // 承認済みの記録が無い乗務員
    assert_eq!(
        error_of(served(&repo, Uuid::new_v4(), "").await),
        (StatusCode::NOT_FOUND, json!("no_approved_module_record"))
    );
}

#[tokio::test]
async fn served_devices_shows_what_each_device_gets_and_whether_the_base_trim_took_effect() {
    let repo = Arc::new(FakeRepo::default());
    let original = contaminated_6();
    let id = approved_module(&repo, "山田", &original, Some("kiosk-1"));
    let other = approved_module(&repo, "鈴木", &template_of_seeds(&[1, 2, 3, 4]), None);

    // 基は抜いていない: 登録した端末と、一覧で渡した端末は基のまま (6 枚)。報告はまだ無い
    let (status, v) = served(&repo, id, "device_ids=kiosk-2,,alarm-0123abcd").await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["employee_id"], json!(id));
    assert_eq!(v["base"]["record_count"], json!(6));
    assert_eq!(v["base"]["base_trim"], Value::Null);
    let ids: Vec<&str> = v["devices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["device_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["alarm:0123abcd", "kiosk-1", "kiosk-2"]);
    let d = device_of(&v, "kiosk-2");
    assert_eq!(d["record_kind"], "base");
    assert_eq!(d["record_count"], json!(6));
    assert_eq!(d["removed_indexes"], json!([]));
    assert_eq!(d["base_trim"], Value::Null);
    assert_eq!(d["record_hash"], json!(super::record_hash(&original)));
    assert_eq!(d["sync"]["state"], "none");
    assert_eq!(d["sync"]["written_at"], Value::Null);

    // kiosk-4: 端末ごとの印 (抜いた記録) が優先 = 効いていない (基を抜く前の 6 本から 1 本抜く)
    let (status, v) = trim(&repo, id, "kiosk-4", json!([0])).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    // 基から 5・6 本目 (位置 4・5) を抜く。端末ごとの記録・印が無い端末は基のまま効いている
    let (status, _) = base_trim(&repo, id, json!([4, 5])).await;
    assert_eq!(status, StatusCode::OK);
    let trimmed_base = repo.template_of(id);
    let base_updated = repo.rows.lock().unwrap()[0].updated_at;
    // kiosk-5: この乗務員を一時的に外している = 何も配らない
    let body = json!({ "employee_id": id, "device_id": "kiosk-5" });
    let (status, v) = call_as(
        &repo,
        Some("admin"),
        "POST",
        "/vein/device-exclusions",
        body,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v}");
    // 他の乗務員の印は混ざらない
    repo.exclusions.lock().unwrap().push(DeviceExclusionItem {
        id: Uuid::new_v4(),
        employee_id: other,
        name: "鈴木".into(),
        device_id: "kiosk-6".into(),
        excluded_at: ts(1),
        excluded_by_user_id: None,
        reason: None,
    });
    // kiosk-2 は、基の版を書いたと報告済み。kiosk-1 は古い版の報告
    let (status, _) = post_sync(
        &repo,
        Some(b"kiosk-2"),
        sync_body(id, &super::record_hash(&trimmed_base), base_updated),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, _) = post_sync(
        &repo,
        Some(b"kiosk-1"),
        sync_body(id, "0123456789ab", ts(1)),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    let (status, v) = served(&repo, id, "device_ids=kiosk-2,kiosk-4,kiosk-5,kiosk-6").await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["base"]["record_count"], json!(4));
    assert_eq!(v["base"]["base_trim"]["removed_indexes"], json!([4, 5]));
    // 基のまま (抜いた後の 4 枚)。効いている。報告は配っている版と同じ
    let d = device_of(&v, "kiosk-2");
    assert_eq!(d["record_kind"], "base");
    assert_eq!(d["record_count"], json!(4));
    assert_eq!(d["removed_indexes"], json!([4, 5]));
    assert_eq!(
        d["base_trim"],
        json!({ "removed_indexes": [4, 5], "effective": true })
    );
    assert_eq!(d["sync"]["state"], "synced");
    assert_eq!(d["sync"]["slot"], json!(12));
    assert_eq!(d["sync"]["written_at"], json!(ts(500)));
    // 報告の hash が違う = 古い版
    let d = device_of(&v, "kiosk-1");
    assert_eq!(d["record_kind"], "base");
    assert_eq!(d["sync"]["state"], "stale");
    assert_eq!(d["sync"]["record_hash"], "0123456789ab");
    // 端末ごとの印が優先
    let d = device_of(&v, "kiosk-4");
    assert_eq!(d["record_kind"], "trimmed");
    assert_eq!(d["removed_indexes"], json!([0]));
    assert_eq!(d["record_count"], json!(5));
    assert_eq!(
        d["base_trim"],
        json!({ "removed_indexes": [4, 5], "effective": false, "overridden_by": "device_trim" })
    );
    // 外している端末は何も配らない
    let d = device_of(&v, "kiosk-5");
    assert_eq!(d["record_kind"], "excluded");
    assert_eq!(d["record_count"], Value::Null);
    assert_eq!(d["record_hash"], Value::Null);
    assert_eq!(d["base_trim"]["effective"], Value::Null);
    assert_eq!(d["sync"]["state"], "none");
    // 他の乗務員の印は出ない (基のまま)
    assert_eq!(device_of(&v, "kiosk-6")["record_kind"], "base");

    // 端末ごとの記録 (kiosk-3 が基を抜く前に撮った 4 枚。基より新しい) が在ると、kiosk-3 はそれ (own)、
    // 印の無い他の端末へはそれを引き継いで配る = 基の外しは効かない
    add_device_record(
        &repo,
        id,
        "kiosk-3",
        &template_of_seeds(&[7, 7, 8, 8]),
        200_000_000,
    );
    let (_, v) = served(&repo, id, "device_ids=kiosk-3").await;
    let d = device_of(&v, "kiosk-3");
    assert_eq!(d["record_kind"], "own");
    assert_eq!(d["source_device_id"], Value::Null);
    let d = device_of(&v, "kiosk-2");
    assert_eq!(d["record_kind"], "other");
    assert_eq!(d["source_device_id"], "kiosk-3");
    assert_eq!(d["record_count"], json!(4));
    for kiosk in ["kiosk-2", "kiosk-3"] {
        let d = device_of(&v, kiosk);
        assert_eq!(d["removed_indexes"], json!([]));
        assert_eq!(
            d["base_trim"],
            json!({ "removed_indexes": [4, 5], "effective": false, "overridden_by": "device_record" }),
            "{kiosk}"
        );
    }
    // kiosk-1 は基を撮った端末 = 自分の記録 (基) をそのまま配る (他の端末の記録は引き継がない)
    let d = device_of(&v, "kiosk-1");
    assert_eq!(d["record_kind"], "base");
    assert_eq!(d["source_device_id"], Value::Null);
    // 印の端末は変わらない
    assert_eq!(device_of(&v, "kiosk-4")["record_kind"], "trimmed");
}

#[tokio::test]
async fn served_devices_names_the_device_the_record_is_inherited_from() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(
        &repo,
        "山田",
        &template_of_seeds(&[7, 7, 7, 7]),
        Some("kiosk-1"),
    );
    // kiosk-2 の端末ごとの記録 (自分のもの) と、kiosk-3 が撮った新しい記録 (kiosk-4 から見れば他の端末の最新)
    add_device_record(&repo, id, "kiosk-2", &template_of_seeds(&[7, 7, 7]), 150);
    add_device_record(&repo, id, "kiosk-3", &template_of_seeds(&[7, 7]), 200);
    let (_, v) = served(&repo, id, "device_ids=kiosk-4").await;
    assert_eq!(device_of(&v, "kiosk-1")["record_kind"], "base");
    assert_eq!(device_of(&v, "kiosk-2")["record_kind"], "own");
    assert_eq!(device_of(&v, "kiosk-2")["record_count"], json!(3));
    assert_eq!(device_of(&v, "kiosk-4")["record_kind"], "other");
    assert_eq!(device_of(&v, "kiosk-4")["record_count"], json!(2));
    // 引き継ぎのときだけ、撮った端末を返す
    assert_eq!(device_of(&v, "kiosk-4")["source_device_id"], "kiosk-3");
    assert!(device_of(&v, "kiosk-2").get("source_device_id").is_none());
    assert!(device_of(&v, "kiosk-1").get("source_device_id").is_none());
    // 古いアプリの pick は読んで捨てる
    let (_, with_pick) = served(&repo, id, "pick=own&device_ids=kiosk-4").await;
    assert_eq!(with_pick, v);
    // 基を抜いていなければ base_trim は null
    assert_eq!(device_of(&v, "kiosk-4")["base_trim"], Value::Null);
}

#[tokio::test]
async fn served_devices_db_errors_are_500() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(
        &repo,
        "山田",
        &template_of_seeds(&[7, 7, 7, 7]),
        Some("kiosk-1"),
    );
    assert_eq!(served(&repo, id, "").await.0, StatusCode::OK);
    for method in [
        "base_record",
        "record_trims_of_employee",
        "list_device_exclusions",
        "sync_reports_of_employee",
    ] {
        repo.fail_exclusion_methods.lock().unwrap().push(method);
        assert_eq!(
            served(&repo, id, "").await.0,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{method}"
        );
        repo.fail_exclusion_methods.lock().unwrap().clear();
    }
    for what in ["list", "list_device_records"] {
        repo.fail_device_list
            .store(what == "list_device_records", Ordering::SeqCst);
        repo.fail.store(what == "list", Ordering::SeqCst);
        assert_eq!(
            served(&repo, id, "").await.0,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{what}"
        );
    }
}

#[tokio::test]
async fn sync_report_is_saved_once_per_device_and_employee_and_overwritten() {
    let repo = Arc::new(FakeRepo::default());
    let id = repo.add_employee("山田");
    let (status, v) = post_sync(&repo, Some(b"kiosk-1"), sync_body(id, "aaaa", ts(1))).await;
    assert_eq!((status, v), (StatusCode::CREATED, json!({})));
    // 同じ (端末, 乗務員) は上書き。端末の id はハイフン形でもコロン形にそろえる
    let (status, _) = post_sync(&repo, Some(b"kiosk-1"), sync_body(id, "bbbb", ts(2))).await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, _) = post_sync(&repo, Some(b"alarm-0123abcd"), sync_body(id, "cccc", ts(3))).await;
    assert_eq!(status, StatusCode::CREATED);
    let rows = repo.sync_reports.lock().unwrap().clone();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        (
            rows[0].1.device_id.as_str(),
            rows[0].1.record_hash.as_str(),
            rows[0].1.record_updated_at
        ),
        ("kiosk-1", "bbbb", ts(2))
    );
    assert_eq!(rows[1].1.device_id, "alarm:0123abcd");
    assert_eq!(rows[1].1.slot, 12);
    assert_eq!(rows[1].1.written_at, ts(500));
}

#[tokio::test]
async fn sync_report_checks_the_input() {
    let repo = Arc::new(FakeRepo::default());
    let id = repo.add_employee("山田");
    assert_eq!(
        error_of(post_sync(&repo, None, sync_body(id, "aaaa", ts(1))).await),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!("device_id_required")
        )
    );
    assert_eq!(
        error_of(post_sync(&repo, Some(b"bad id"), sync_body(id, "aaaa", ts(1))).await),
        (StatusCode::UNPROCESSABLE_ENTITY, json!("invalid_device_id"))
    );
    let long = "a".repeat(65);
    for (slot, hash) in [
        (-1, "aaaa"),
        (1001, "aaaa"),
        (12, ""),
        (12, "a b"),
        (12, long.as_str()),
    ] {
        let mut body = sync_body(id, hash, ts(1));
        body["slot"] = json!(slot);
        assert_eq!(
            error_of(post_sync(&repo, Some(b"kiosk-1"), body).await),
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                json!("invalid_sync_report")
            ),
            "{slot} {hash}"
        );
    }
    // 居ない乗務員
    assert_eq!(
        error_of(
            post_sync(
                &repo,
                Some(b"kiosk-1"),
                sync_body(Uuid::new_v4(), "aaaa", ts(1))
            )
            .await
        ),
        (StatusCode::NOT_FOUND, json!("employee_not_found"))
    );
    assert!(repo.sync_reports.lock().unwrap().is_empty());
    // DB エラー
    repo.fail_exclusion_methods
        .lock()
        .unwrap()
        .push("upsert_sync_report");
    assert_eq!(
        post_sync(&repo, Some(b"kiosk-1"), sync_body(id, "aaaa", ts(1)))
            .await
            .0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

/// 引き継ぎ元の端末の印 (本を抜いた記録) は、引き継いでいる端末にも抜いた後の形で配る。
/// 印が revert されれば元の記録に戻り、引き継ぎ先自身の印はそちらが優先
#[tokio::test]
async fn an_inherited_record_follows_the_trim_of_the_source_device() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(
        &repo,
        "山田",
        &template_of_seeds(&[7, 7, 7, 7, 7, 7]),
        Some("kiosk-1"),
    );
    // kiosk-3 が撮った新しい記録 (6 本) を、kiosk-9 は引き継ぐ。kiosk-2 の古い記録は引き継ぎ元にならない
    add_device_record(
        &repo,
        id,
        "kiosk-2",
        &template_of_seeds(&[7, 7, 7, 7, 7]),
        150,
    );
    add_device_record(
        &repo,
        id,
        "kiosk-3",
        &template_of_seeds(&[7, 7, 7, 7, 7, 8]),
        200,
    );
    let raw = template_of_seeds(&[7, 7, 7, 7, 7, 8]);
    let record_of = |v: &Value| v["templates"][0]["record"].clone();

    // 印が無い間は元の記録のまま引き継ぐ。served-devices の欄は出さない
    let (_, v) = get_modules_as(&repo, b"kiosk-9").await;
    assert_eq!(record_of(&v), json!(raw));
    let (_, sv) = served(&repo, id, "device_ids=kiosk-9").await;
    assert!(device_of(&sv, "kiosk-9").get("source_trimmed").is_none());

    // kiosk-3 で 6 本目を抜く。引き継ぎ元が印を持つので、kiosk-9 にも抜いた後の記録が配られる
    let (status, t) = trim(&repo, id, "kiosk-3", json!([5])).await;
    assert_eq!(status, StatusCode::OK, "{t}");
    let trimmed = repo.trims.lock().unwrap()[0].trimmed_record.clone();
    assert_eq!(count_of(&trimmed), 5);
    let (_, v) = get_modules_as(&repo, b"kiosk-9").await;
    assert_eq!(record_of(&v), json!(trimmed));
    // 引き継ぎ (other) のまま。印の端末のように trimmed とは言わない
    assert_eq!(v["templates"][0]["source"], "other");
    assert_eq!(v["templates"][0]["source_device_id"], "kiosk-3");
    assert_eq!(v["templates"][0].get("record_kind"), None);
    // その端末で抜いた記録にしている一覧には、引き継ぎ先は入れない
    assert_eq!(v["trimmed_employee_ids"], json!([]));
    let (_, one) = get_modules_query(&repo, b"kiosk-9", &format!("employee_id={id}")).await;
    assert_eq!(one["trimmed"], json!(false));
    // 印を持つ端末自身は印 (trimmed)
    let (_, v3) = get_modules_as(&repo, b"kiosk-3").await;
    assert_eq!(v3["templates"][0]["record_kind"], "trimmed");
    // 印の無い自分の記録を持つ端末 (kiosk-2) は影響を受けない
    let (_, v2) = get_modules_as(&repo, b"kiosk-2").await;
    assert_eq!(v2["templates"][0]["source"], "own");
    assert_eq!(
        v2["templates"][0]["record"],
        template_of_seeds(&[7, 7, 7, 7, 7])
    );

    // served-devices: 引き継ぎ先は other のまま、引き継ぎ元の印が効いていると分かる (外した本・枚数)
    let (_, sv) = served(&repo, id, "device_ids=kiosk-9").await;
    let d = device_of(&sv, "kiosk-9");
    assert_eq!(d["record_kind"], "other");
    assert_eq!(d["source_device_id"], "kiosk-3");
    assert_eq!(d["source_trimmed"], json!(true));
    assert_eq!(d["removed_indexes"], json!([5]));
    assert_eq!(d["record_count"], json!(5));
    assert_eq!(device_of(&sv, "kiosk-3")["record_kind"], "trimmed");
    assert!(device_of(&sv, "kiosk-3").get("source_trimmed").is_none());

    // 引き継ぎ先自身の印が優先 (kiosk-9 で 1 本目を抜く。元は引き継ぎ元の元の記録 6 本)
    let (status, t) = trim(&repo, id, "kiosk-9", json!([0])).await;
    assert_eq!(status, StatusCode::OK, "{t}");
    let (_, v) = get_modules_as(&repo, b"kiosk-9").await;
    assert_eq!(v["templates"][0]["record_kind"], "trimmed");
    assert_ne!(record_of(&v), json!(trimmed));
    let (_, sv) = served(&repo, id, "device_ids=kiosk-9").await;
    assert_eq!(device_of(&sv, "kiosk-9")["record_kind"], "trimmed");
    assert!(device_of(&sv, "kiosk-9").get("source_trimmed").is_none());

    // 印を戻す (revert) と元の記録に戻る
    repo.trims.lock().unwrap().clear();
    let (_, v) = get_modules_as(&repo, b"kiosk-9").await;
    assert_eq!(record_of(&v), json!(raw));
    let (_, sv) = served(&repo, id, "device_ids=kiosk-9").await;
    assert!(device_of(&sv, "kiosk-9").get("source_trimmed").is_none());
    assert_eq!(device_of(&sv, "kiosk-9")["removed_indexes"], json!([]));
}
