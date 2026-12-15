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
use crate::auth_log::{AuthLogEntry, AUTH_LOG_MAX};
use crate::auth_shots::{
    self, AuthShotStatus, Judgment, NewAuthShot, StoredJudgment, StoredShot, REJUDGE_LIMIT,
};
use crate::matcher::{self, synth, MAX_TEMPLATES};
use crate::mismatch_alert::{Decision, Hit, Source};
use crate::repo::{
    ApprovalItem, ApproveByEmployee, Approver, BaseTrimInfo, BiometricConsentItem, CollisionNotice,
    ConsentExclusionItem, CreatedGeneration, DeviceExclusionItem, GenApproval, GenSelector,
    GenerationNote, GenerationRow, GenerationTrim, NewFaceEvent, NewGeneration, NewMatchEvent,
    NewStudyCheckEvent, NewSyncReport, NoteCount, NoteSearch, PendingModuleItem, RecordTrimItem,
    RevokeOutcome, SyncReportRow, VeinTemplateRow, VeinTemplatesRepository, APPROVAL_ADMIN,
    APPROVAL_MANAGER, FORMAT_MODULE, GEN_APPROVED, GEN_PENDING, GEN_REVOKED, ORIGIN_REGISTER,
};
use crate::VeinState;

/// fake の repo。`employees` に居る乗務員だけ登録でき、`fail` で全メソッドが DB エラー、
/// `conflict` で書き戻しが競合 (0 行) になる。登録は承認待ち (`pending`) で入り、`list` は承認済みだけを返す。
/// 偽の DB が照合の記録 (`match_events` の `i` 番目) に付ける行の id
fn fake_match_event_id(i: usize) -> Uuid {
    Uuid::from_u128(i as u128 + 1)
}

#[derive(Default)]
struct FakeRepo {
    employees: Mutex<Vec<(Uuid, String)>>,
    rows: Mutex<Vec<VeinTemplateRow>>,
    /// 承認待ちの乗務員 (`rows` のうち `list` に出さないもの)。
    pending: Mutex<Vec<Uuid>>,
    /// 承認した管理者の user_id (承認した順)。
    approved_by: Mutex<Vec<Uuid>>,
    /// role に manager か admin を持つ乗務員。
    managers: Mutex<Vec<Uuid>>,
    /// 運行管理者として承認された (対象, 承認者)。
    approved_by_employee: Mutex<Vec<(Uuid, Uuid)>>,
    /// module の世代 (全員分)。
    gens: Mutex<Vec<GenerationRow>>,
    /// 世代の備考 (足した順)。
    notes: Mutex<Vec<GenerationNote>>,
    /// 世代のメソッドのうち、DB エラーにするもの (メソッド名)。
    fail_gen: Mutex<Vec<&'static str>>,
    /// 登録の履歴 (`vein_enroll_events`) に足した行 (乗務員, 端末)。
    enroll_events: Mutex<Vec<(Uuid, Option<String>)>>,
    /// 世代を読むメソッド (一覧・承認済み) だけを DB エラーにする。
    fail_device_list: AtomicBool,
    /// 世代を作る (`create_generation`) だけを DB エラーにする。
    fail_device_upsert: AtomicBool,
    /// 配る世代の読み出し (`servable_generations`) が空を返す (読み出しの間に取り消された)。
    servable_empty: AtomicBool,
    /// 世代を作る (`create_generation`) が「乗務員が居ない」(None) を返す。
    create_none: AtomicBool,
    /// 世代の時刻を進める数 ([`FakeRepo::tick`])。
    clock: std::sync::atomic::AtomicI64,
    fail: AtomicBool,
    /// upsert だけを DB エラーにする (人数の数えは通す)。
    fail_upsert: AtomicBool,
    conflict: AtomicBool,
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
    /// 保存した登録の結果 (テナント, 端末, 報告, 保存時刻)
    enroll_reports: Mutex<Vec<EnrollReportRow>>,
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
    /// 端末が預けた書き直しの報告 (乗務員, 報告)。(端末, 乗務員) ごとに 1 行
    sync_reports: Mutex<Vec<(Uuid, SyncReportRow)>>,
    /// 重複の通知の行に残した A の 1 本 ((A, B, 端末), 記録)
    captures: Mutex<Vec<(CaptureKey, String)>>,
    /// 同意の記録 (乗務員, 文面の版, 端末)。足した順
    consents: Mutex<Vec<(Uuid, String, Option<String>)>>,
    /// 「同意がまだの人」から外した社員 (乗務員, 外した管理者)。外した順
    consent_exclusions: Mutex<Vec<(Uuid, Uuid)>>,
    /// 登録の失敗の跡の置き場 (R2 の偽物。無ければ置かない)
    trail: Mutex<Option<crate::enroll_trail::SharedTrailStore>>,
    /// 保存した顔認証 (テナント・行の id・中身)
    face_events: Mutex<Vec<(Uuid, Uuid, NewFaceEvent)>>,
}

/// 保存した登録の結果の行 (テナント, 端末, 報告, 保存時刻)
type EnrollReportRow = (
    Uuid,
    Option<String>,
    crate::enroll_report::Report,
    DateTime<Utc>,
);

/// 重複の通知の行の鍵 (登録しようとした人, 一致した相手, 端末)
type CaptureKey = (Uuid, Uuid, String);

impl FakeRepo {
    /// 世代の時刻 (呼ぶたびに 1 秒進む)。
    fn tick(&self) -> DateTime<Utc> {
        // 1 時間前から 1 秒ずつ進む (点検の `since` の既定 = 直近 24 時間に入る)
        Utc::now() - chrono::Duration::hours(1)
            + chrono::Duration::seconds(self.clock.fetch_add(1, Ordering::SeqCst))
    }

    fn is_live(&self, employee_id: Uuid) -> bool {
        self.employees
            .lock()
            .unwrap()
            .iter()
            .any(|(id, _)| *id == employee_id)
    }

    fn gen_check(&self, method: &'static str) -> Result<(), DbError> {
        self.check()?;
        let reads = matches!(
            method,
            "servable_generations" | "approved_generations" | "generations_since"
        );
        if (reads && self.fail_device_list.load(Ordering::SeqCst))
            || (method == "create_generation" && self.fail_device_upsert.load(Ordering::SeqCst))
        {
            return Err(DbError::Other("pool timed out".into()));
        }
        if self.fail_gen.lock().unwrap().contains(&method) {
            return Err(DbError::Other("pool timed out".into()));
        }
        Ok(())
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

    /// 乗務員の世代 (番号の小さい順)。
    fn gens_of(&self, employee_id: Uuid) -> Vec<GenerationRow> {
        let mut gens: Vec<GenerationRow> = self
            .gens
            .lock()
            .unwrap()
            .iter()
            .filter(|g| g.employee_id == employee_id)
            .cloned()
            .collect();
        gens.sort_by_key(|g| g.generation);
        gens
    }

    /// 乗務員の一番新しい世代 (番号が最大。取り消しも含む)。
    fn latest_gen(&self, employee_id: Uuid) -> GenerationRow {
        self.gens_of(employee_id).pop().unwrap()
    }
}

#[async_trait]
impl VeinTemplatesRepository for FakeRepo {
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
                employee_name: None,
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

    async fn list_auth_log(
        &self,
        tenant_id: Uuid,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        device_id: Option<String>,
        limit: i64,
    ) -> Result<Vec<AuthLogEntry>, DbError> {
        self.check_shots("list_auth_log")?;
        let employees = self.employees.lock().unwrap();
        let name = |id: Option<Uuid>| {
            employees
                .iter()
                .find(|(e, _)| Some(*e) == id)
                .map(|(_, n)| n.clone())
        };
        let in_range = |at: DateTime<Utc>, device: Option<&String>| {
            at >= from && at < to && device_id.as_ref().is_none_or(|d| Some(d) == device)
        };
        let auth = self
            .match_events
            .lock()
            .unwrap()
            .iter()
            .enumerate()
            .filter(|(_, (t, m))| *t == tenant_id && in_range(m.captured_at, Some(&m.device_id)))
            .map(|(i, (_, m))| {
                let employee_id = m.expected_employee_id.or(m.slot_employee_id);
                AuthLogEntry {
                    id: fake_match_event_id(i),
                    at: m.captured_at,
                    device_id: Some(m.device_id.clone()),
                    device_name: String::new(),
                    employee_id,
                    employee_name: name(employee_id),
                    module_result: m.result.clone(),
                    kind: "auth".into(),
                    mode: Some(m.mode.clone()),
                    via: m.via.clone(),
                    hit_employee_id: m.slot_employee_id,
                    hit_employee_name: name(m.slot_employee_id),
                    reason: None,
                    outcome: None,
                    shots: None,
                    kept: None,
                    page_url: m.page_url.clone(),
                    screen: m.screen.clone(),
                    method: "vein".into(),
                    best_similarity: None,
                    photo_url: m.photo_url.clone(),
                }
            })
            .collect::<Vec<_>>();
        let enroll = self
            .enroll_reports
            .lock()
            .unwrap()
            .iter()
            .enumerate()
            .filter(|(_, (t, d, _, at))| *t == tenant_id && in_range(*at, d.as_ref()))
            .map(|(i, (_, d, r, at))| AuthLogEntry {
                id: Uuid::from_u128((1 << 64) + i as u128),
                at: *at,
                device_id: d.clone(),
                device_name: String::new(),
                employee_id: Some(r.employee_id),
                employee_name: name(Some(r.employee_id)),
                module_result: r.result.clone(),
                kind: "enroll".into(),
                mode: None,
                via: None,
                hit_employee_id: None,
                hit_employee_name: None,
                reason: r.reason.clone(),
                outcome: r.outcome.clone(),
                shots: r.shots,
                kept: r.kept,
                page_url: None,
                screen: None,
                method: "vein".into(),
                best_similarity: None,
                photo_url: None,
            })
            .collect::<Vec<_>>();
        let face = self
            .face_events
            .lock()
            .unwrap()
            .iter()
            .filter(|(t, _, f)| *t == tenant_id && in_range(f.captured_at, f.device_id.as_ref()))
            .map(|(_, id, f)| AuthLogEntry {
                id: *id,
                at: f.captured_at,
                device_id: f.device_id.clone(),
                device_name: String::new(),
                employee_id: f.employee_id,
                employee_name: name(f.employee_id),
                module_result: f.result.clone(),
                kind: f.kind.clone(),
                mode: None,
                via: None,
                hit_employee_id: None,
                hit_employee_name: None,
                reason: f.reason.clone(),
                outcome: None,
                shots: None,
                kept: None,
                page_url: f.page_url.clone(),
                screen: f.screen.clone(),
                method: "face".into(),
                best_similarity: f.best_similarity,
                photo_url: f.photo_url.clone(),
            })
            .collect::<Vec<_>>();
        let mut all = [auth, enroll, face].concat();
        all.sort_by_key(|e| e.at);
        all.truncate(limit as usize);
        Ok(all)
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
        type Found = (DateTime<Utc>, Option<Uuid>, Option<String>, Option<i32>);
        let mut found: Vec<Found> = match source {
            Source::MatchEvents => events
                .iter()
                .filter(|(t, e)| {
                    *t == tenant_id && e.device_id == device_id && e.result == "NOMATCH"
                })
                .map(|(_, e)| (e.captured_at, e.expected_employee_id, None, None))
                .collect(),
            Source::AuthShots => self
                .shots
                .lock()
                .unwrap()
                .iter()
                .filter(|(s, _)| s.device_id == device_id && s.module_result == "NOMATCH")
                .map(|(s, _)| (s.captured_at, Some(s.employee_id), None, None))
                .collect(),
            Source::Face => self
                .face_events
                .lock()
                .unwrap()
                .iter()
                .filter(|(t, _, f)| {
                    *t == tenant_id
                        && f.device_id.as_deref() == Some(device_id)
                        && f.kind == "auth"
                        && f.result == "nomatch"
                })
                .map(|(_, _, f)| {
                    let pct = f.best_similarity.map(|s| (s * 100.0).round() as i32);
                    (f.captured_at, f.employee_id, f.reason.clone(), pct)
                })
                .collect(),
        };
        found.retain(|(at, ..)| *at >= from && *at <= anchor);
        found.sort();
        let sends_events = events.iter().any(|(_, e)| e.device_id == device_id);
        let emails = self.recipients.lock().unwrap().clone();
        if found.len() < 2 || (source == Source::AuthShots && sends_events) || emails.is_empty() {
            return Ok(Decision::Quiet);
        }
        let hits = found
            .into_iter()
            .map(|(at, id, reason, similarity)| Hit {
                at,
                name: id.map(|id| self.name_of(id)).filter(|n| !n.is_empty()),
                reason,
                similarity,
            })
            .collect();
        Ok(Decision::Send { hits, emails })
    }

    async fn capture_mark_decision(
        &self,
        _tenant_id: Uuid,
    ) -> Result<crate::capture_mark_alert::Decision, DbError> {
        self.check_shots("capture_mark_decision")?;
        let emails = self.recipients.lock().unwrap().clone();
        if emails.is_empty() {
            return Ok(crate::capture_mark_alert::Decision::Quiet);
        }
        Ok(crate::capture_mark_alert::Decision::Send { emails })
    }

    async fn insert_enroll_report(
        &self,
        tenant_id: Uuid,
        device_id: Option<String>,
        report: &crate::enroll_report::Report,
    ) -> Result<(), DbError> {
        self.check_shots("insert_enroll_report")?;
        self.enroll_reports.lock().unwrap().push((
            tenant_id,
            device_id,
            report.clone(),
            Utc::now(),
        ));
        Ok(())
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

    async fn insert_face_event(
        &self,
        tenant_id: Uuid,
        event: &NewFaceEvent,
    ) -> Result<Uuid, DbError> {
        self.check_shots("insert_face_event")?;
        let id = Uuid::new_v4();
        self.face_events
            .lock()
            .unwrap()
            .push((tenant_id, id, event.clone()));
        Ok(id)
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

    async fn upsert(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
        template: &str,
        _format: &str,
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
        // 登録は上書きも承認待ち
        let mut pending = self.pending.lock().unwrap();
        pending.retain(|e| *e != employee_id);
        pending.push(employee_id);
        Ok(Some(now))
    }

    /// chara の承認済みの行だけ (module は世代で持つので、`FORMAT_MODULE` は空)。
    async fn list(&self, _tenant_id: Uuid, format: &str) -> Result<Vec<VeinTemplateRow>, DbError> {
        self.check()?;
        if format == FORMAT_MODULE {
            return Ok(vec![]);
        }
        let pending = self.pending.lock().unwrap();
        let rows = self.rows.lock().unwrap();
        Ok(rows
            .iter()
            .filter(|r| !pending.contains(&r.employee_id))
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
        let mut out: Vec<ApprovalItem> = rows
            .iter()
            .filter(|r| pending.contains(&r.employee_id) != approved)
            .map(|r| ApprovalItem {
                employee_id: r.employee_id,
                updated_at: r.updated_at,
                base_trim: None,
            })
            .collect();
        let gens = self.gens.lock().unwrap();
        for g in gens.iter().filter(|g| self.is_live(g.employee_id)) {
            let latest = gens
                .iter()
                .filter(|o| o.employee_id == g.employee_id && o.is_approved())
                .map(|o| o.generation)
                .max();
            let listed = if approved {
                g.is_approved() && Some(g.generation) == latest
            } else {
                g.status == GEN_PENDING
            };
            if listed {
                out.push(ApprovalItem {
                    employee_id: g.employee_id,
                    updated_at: g.content_version,
                    base_trim: g.trim.as_ref().map(|t| BaseTrimInfo {
                        removed_indexes: t.removed_indexes.clone(),
                        trimmed_at: t.created_at,
                        trimmed_by_user_id: t.created_by_user_id,
                    }),
                });
            }
        }
        Ok(out)
    }

    async fn approve(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
        approved_by: Uuid,
        updated_at: DateTime<Utc>,
    ) -> Result<bool, DbError> {
        self.check()?;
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
        self.gen_check("list_pending_modules")?;
        let mut out: Vec<PendingModuleItem> = self
            .gens
            .lock()
            .unwrap()
            .iter()
            .filter(|g| g.status == GEN_PENDING && self.is_live(g.employee_id))
            .map(|g| PendingModuleItem {
                employee_id: g.employee_id,
                name: self.name_of(g.employee_id),
                updated_at: g.content_version,
                registered_device_id: g.registered_device_id.clone(),
                device_id: g.registered_device_id.clone(),
                generation_id: g.id,
                generation: g.generation,
            })
            .collect();
        out.sort_by_key(|p| (p.updated_at, p.employee_id));
        Ok(out)
    }

    async fn registration_count(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<(i64, bool), DbError> {
        self.check()?;
        let rows = self.rows.lock().unwrap();
        let enrolled = rows.iter().any(|r| r.employee_id == employee_id);
        Ok((rows.len() as i64, enrolled))
    }

    async fn module_registration_count(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<(i64, bool), DbError> {
        self.gen_check("module_registration_count")?;
        let gens = self.gens.lock().unwrap();
        let mut people: Vec<Uuid> = gens
            .iter()
            .filter(|g| g.status != GEN_REVOKED && self.is_live(g.employee_id))
            .map(|g| g.employee_id)
            .collect();
        people.sort();
        people.dedup();
        Ok((people.len() as i64, people.contains(&employee_id)))
    }

    async fn servable_generations(
        &self,
        _tenant_id: Uuid,
        employee_id: Option<Uuid>,
        device_id: Option<&str>,
    ) -> Result<Vec<GenerationRow>, DbError> {
        self.gen_check("servable_generations")?;
        if self.servable_empty.load(Ordering::SeqCst) {
            return Ok(vec![]);
        }
        let gens = self.gens.lock().unwrap();
        // 乗務員ごと・(端末ごと) の承認済みの一番新しい番号 (SQL の l と pd)
        let latest = |e: Uuid, device: Option<&str>| {
            gens.iter()
                .filter(|o| {
                    o.employee_id == e
                        && o.is_approved()
                        && device.is_none_or(|d| o.registered_device_id.as_deref() == Some(d))
                })
                .map(|o| o.generation)
                .max()
        };
        let mut out: Vec<GenerationRow> = gens
            .iter()
            .filter(|g| {
                self.is_live(g.employee_id) && employee_id.is_none_or(|e| e == g.employee_id)
            })
            .filter(|g| {
                let all = latest(g.employee_id, None);
                let own = g
                    .registered_device_id
                    .as_deref()
                    .filter(|d| device_id.is_none_or(|want| want == *d))
                    .and_then(|d| latest(g.employee_id, Some(d)));
                (g.is_approved() && (Some(g.generation) == all || Some(g.generation) == own))
                    || (g.status == GEN_PENDING && g.generation > own.or(all).unwrap_or(0))
            })
            .cloned()
            .collect();
        out.sort_by_key(|g| (g.employee_id, g.generation));
        Ok(out)
    }

    async fn approved_generations(&self, _tenant_id: Uuid) -> Result<Vec<GenerationRow>, DbError> {
        self.gen_check("approved_generations")?;
        let mut out: Vec<GenerationRow> = self
            .gens
            .lock()
            .unwrap()
            .iter()
            .filter(|g| g.is_approved() && self.is_live(g.employee_id))
            .cloned()
            .collect();
        out.sort_by_key(|g| (g.employee_id, g.generation));
        Ok(out)
    }

    async fn generations_of_employee(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Vec<GenerationRow>, DbError> {
        self.gen_check("generations_of_employee")?;
        let mut out: Vec<GenerationRow> = self
            .gens
            .lock()
            .unwrap()
            .iter()
            .filter(|g| g.employee_id == employee_id && self.is_live(employee_id))
            .cloned()
            .collect();
        out.sort_by_key(|g| std::cmp::Reverse(g.generation));
        Ok(out)
    }

    async fn generation_by_id(
        &self,
        _tenant_id: Uuid,
        generation_id: Uuid,
    ) -> Result<Option<GenerationRow>, DbError> {
        self.gen_check("generation_by_id")?;
        Ok(self
            .gens
            .lock()
            .unwrap()
            .iter()
            .find(|g| g.id == generation_id && self.is_live(g.employee_id))
            .cloned())
    }

    async fn generations_since(
        &self,
        _tenant_id: Uuid,
        since: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<GenerationRow>, DbError> {
        self.gen_check("generations_since")?;
        let mut out: Vec<GenerationRow> = self
            .gens
            .lock()
            .unwrap()
            .iter()
            .filter(|g| g.created_at >= since && self.is_live(g.employee_id))
            .cloned()
            .collect();
        out.sort_by_key(|g| (g.created_at, g.id));
        out.truncate(limit as usize);
        Ok(out)
    }

    async fn create_generation(
        &self,
        _tenant_id: Uuid,
        new: &NewGeneration,
    ) -> Result<Option<CreatedGeneration>, DbError> {
        self.gen_check("create_generation")?;
        if !self.is_live(new.employee_id) || self.create_none.load(Ordering::SeqCst) {
            return Ok(None);
        }
        let mut gens = self.gens.lock().unwrap();
        let at = self.tick();
        if new.origin == ORIGIN_REGISTER {
            for g in gens.iter_mut().filter(|g| {
                g.employee_id == new.employee_id
                    && g.status == GEN_PENDING
                    && g.registered_device_id == new.device_id
            }) {
                g.status = GEN_REVOKED.to_owned();
                g.revoked_at = Some(at);
                g.revoke_reason = Some("replaced".to_owned());
            }
            self.enroll_events
                .lock()
                .unwrap()
                .push((new.employee_id, new.device_id.clone()));
        }
        let generation = gens
            .iter()
            .filter(|g| g.employee_id == new.employee_id)
            .map(|g| g.generation)
            .max()
            .unwrap_or(0)
            + 1;
        let (status, kind) = match new.approval {
            GenApproval::Pending => (GEN_PENDING, None),
            GenApproval::Approved(kind) => (GEN_APPROVED, Some(kind.to_owned())),
        };
        let id = Uuid::new_v4();
        gens.push(GenerationRow {
            id,
            employee_id: new.employee_id,
            generation,
            record: new.record.clone(),
            entry_count: crate::routes::record_count(&new.record).map_or(0, |n| n as i32),
            registered_device_id: new.device_id.clone(),
            status: status.to_owned(),
            origin: new.origin.to_owned(),
            approval_kind: kind,
            approved_at: (status == GEN_APPROVED).then_some(at),
            revoked_at: None,
            revoke_reason: None,
            created_at: at,
            content_version: at,
            trim: None,
        });
        Ok(Some(CreatedGeneration {
            id,
            generation,
            content_version: at,
        }))
    }

    async fn approve_generation(
        &self,
        _tenant_id: Uuid,
        selector: &GenSelector,
        approver: Approver,
    ) -> Result<ApproveByEmployee, DbError> {
        self.gen_check("approve_generation")?;
        let mut gens = self.gens.lock().unwrap();
        let kind = match approver {
            Approver::User(_) => APPROVAL_ADMIN,
            Approver::Employee(e) => {
                if !self.managers.lock().unwrap().contains(&e) {
                    return Ok(ApproveByEmployee::ApproverNotManager);
                }
                if !gens.iter().any(|g| g.employee_id == e && g.is_approved()) {
                    return Ok(ApproveByEmployee::ApproverNotEnrolled);
                }
                APPROVAL_MANAGER
            }
        };
        let at = self.tick();
        let Some(g) = gens.iter_mut().find(|g| match selector {
            GenSelector::Id(id) => {
                g.id == *id && (g.status == GEN_PENDING || g.status == GEN_REVOKED)
            }
            GenSelector::Version {
                employee_id,
                version,
                device_id,
            } => {
                g.employee_id == *employee_id
                    && g.content_version == *version
                    && g.status == GEN_PENDING
                    && device_id
                        .as_ref()
                        .is_none_or(|d| g.registered_device_id.as_ref() == Some(d))
            }
        }) else {
            return Ok(ApproveByEmployee::Conflict);
        };
        g.status = GEN_APPROVED.to_owned();
        g.approval_kind = Some(kind.to_owned());
        g.approved_at = Some(at);
        g.revoked_at = None;
        g.revoke_reason = None;
        match approver {
            Approver::User(u) => self.approved_by.lock().unwrap().push(u),
            Approver::Employee(e) => self
                .approved_by_employee
                .lock()
                .unwrap()
                .push((g.employee_id, e)),
        }
        Ok(ApproveByEmployee::Approved)
    }

    async fn revoke_generation(
        &self,
        _tenant_id: Uuid,
        generation_id: Uuid,
        _revoked_by: Uuid,
        reason: &'static str,
        allow_empty: bool,
    ) -> Result<RevokeOutcome, DbError> {
        self.gen_check("revoke_generation")?;
        let mut gens = self.gens.lock().unwrap();
        let Some(target) = gens.iter().find(|g| g.id == generation_id).cloned() else {
            return Ok(RevokeOutcome::NotFound);
        };
        if target.status == GEN_REVOKED {
            return Ok(RevokeOutcome::NotFound);
        }
        let other = gens
            .iter()
            .any(|g| g.employee_id == target.employee_id && g.is_approved() && g.id != target.id);
        if target.is_approved() && !other && !allow_empty {
            return Ok(RevokeOutcome::WouldEmpty);
        }
        let at = self.tick();
        let g = gens.iter_mut().find(|g| g.id == generation_id).unwrap();
        g.status = GEN_REVOKED.to_owned();
        g.revoked_at = Some(at);
        g.revoke_reason = Some(reason.to_owned());
        Ok(RevokeOutcome::Revoked)
    }

    async fn set_generation_trim(
        &self,
        _tenant_id: Uuid,
        generation_id: Uuid,
        removed_indexes: &[i32],
        trimmed_record: &str,
        created_by: Uuid,
    ) -> Result<Option<GenerationTrim>, DbError> {
        self.gen_check("set_generation_trim")?;
        let mut gens = self.gens.lock().unwrap();
        let at = self.tick();
        let Some(g) = gens
            .iter_mut()
            .find(|g| g.id == generation_id && g.status != GEN_REVOKED)
        else {
            return Ok(None);
        };
        let trim = GenerationTrim {
            id: Uuid::new_v4(),
            removed_indexes: removed_indexes.to_vec(),
            trimmed_record: trimmed_record.to_owned(),
            created_at: at,
            created_by_user_id: Some(created_by),
        };
        g.trim = Some(trim.clone());
        g.content_version = at;
        Ok(Some(trim))
    }

    async fn revert_generation_trim(
        &self,
        _tenant_id: Uuid,
        trim_id: Uuid,
        _reverted_by: Uuid,
    ) -> Result<bool, DbError> {
        self.gen_check("revert_generation_trim")?;
        let mut gens = self.gens.lock().unwrap();
        let at = self.tick();
        let Some(g) = gens
            .iter_mut()
            .find(|g| g.trim.as_ref().is_some_and(|t| t.id == trim_id))
        else {
            return Ok(false);
        };
        g.trim = None;
        g.content_version = at;
        Ok(true)
    }

    async fn list_generation_trims(
        &self,
        _tenant_id: Uuid,
    ) -> Result<Vec<RecordTrimItem>, DbError> {
        self.gen_check("list_generation_trims")?;
        let mut out: Vec<RecordTrimItem> = self
            .gens
            .lock()
            .unwrap()
            .iter()
            .filter(|g| g.status != GEN_REVOKED && self.is_live(g.employee_id))
            .filter_map(|g| {
                g.trim.as_ref().map(|t| RecordTrimItem {
                    id: t.id,
                    employee_id: g.employee_id,
                    name: self.name_of(g.employee_id),
                    generation_id: g.id,
                    generation: g.generation,
                    device_id: g.registered_device_id.clone(),
                    removed_indexes: t.removed_indexes.clone(),
                    created_at: t.created_at,
                    created_by_user_id: t.created_by_user_id,
                })
            })
            .collect();
        out.sort_by_key(|t| std::cmp::Reverse(t.created_at));
        Ok(out)
    }

    async fn add_generation_note(
        &self,
        _tenant_id: Uuid,
        generation_id: Uuid,
        body: &str,
        tags: &[String],
        author_user_id: Uuid,
    ) -> Result<Option<GenerationNote>, DbError> {
        self.gen_check("add_generation_note")?;
        let gens = self.gens.lock().unwrap();
        let Some(g) = gens
            .iter()
            .find(|g| g.id == generation_id && self.is_live(g.employee_id))
        else {
            return Ok(None);
        };
        let note = GenerationNote {
            id: Uuid::new_v4(),
            generation_id,
            employee_id: g.employee_id,
            generation: g.generation,
            body: body.to_owned(),
            tags: tags.to_vec(),
            author_user_id,
            created_at: self.tick(),
            retracted_at: None,
            retracted_by_user_id: None,
        };
        self.notes.lock().unwrap().push(note.clone());
        Ok(Some(note))
    }

    async fn generation_notes(
        &self,
        _tenant_id: Uuid,
        generation_id: Uuid,
    ) -> Result<Vec<GenerationNote>, DbError> {
        self.gen_check("generation_notes")?;
        Ok(self
            .notes
            .lock()
            .unwrap()
            .iter()
            .filter(|n| n.generation_id == generation_id)
            .cloned()
            .collect())
    }

    async fn search_generation_notes(
        &self,
        _tenant_id: Uuid,
        search: &NoteSearch,
    ) -> Result<Vec<GenerationNote>, DbError> {
        self.gen_check("search_generation_notes")?;
        let mut out: Vec<GenerationNote> = self
            .notes
            .lock()
            .unwrap()
            .iter()
            .filter(|n| n.retracted_at.is_none())
            .filter(|n| {
                search
                    .query
                    .as_ref()
                    .is_none_or(|q| n.body.to_lowercase().contains(&q.to_lowercase()))
            })
            .filter(|n| search.tag.as_ref().is_none_or(|t| n.tags.contains(t)))
            .filter(|n| search.employee_id.is_none_or(|e| n.employee_id == e))
            .cloned()
            .collect();
        out.sort_by_key(|n| std::cmp::Reverse(n.created_at));
        out.truncate(search.limit as usize);
        Ok(out)
    }

    async fn retract_generation_note(
        &self,
        _tenant_id: Uuid,
        note_id: Uuid,
        retracted_by: Uuid,
    ) -> Result<bool, DbError> {
        self.gen_check("retract_generation_note")?;
        let at = self.tick();
        let mut notes = self.notes.lock().unwrap();
        let Some(n) = notes
            .iter_mut()
            .find(|n| n.id == note_id && n.retracted_at.is_none())
        else {
            return Ok(false);
        };
        n.retracted_at = Some(at);
        n.retracted_by_user_id = Some(retracted_by);
        Ok(true)
    }

    async fn generation_note_counts(
        &self,
        _tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Vec<NoteCount>, DbError> {
        self.gen_check("generation_note_counts")?;
        let notes = self.notes.lock().unwrap();
        let mut out: Vec<NoteCount> = Vec::new();
        for n in notes
            .iter()
            .filter(|n| n.employee_id == employee_id && n.retracted_at.is_none())
        {
            match out.iter_mut().find(|c| c.generation_id == n.generation_id) {
                Some(c) => c.count += 1,
                None => out.push(NoteCount {
                    generation_id: n.generation_id,
                    count: 1,
                }),
            }
        }
        Ok(out)
    }

    async fn delete(&self, _tenant_id: Uuid, employee_id: Uuid) -> Result<bool, DbError> {
        self.check()?;
        let mut gens = self.gens.lock().unwrap();
        let gens_before = gens.len();
        gens.retain(|g| g.employee_id != employee_id);
        self.notes
            .lock()
            .unwrap()
            .retain(|n| n.employee_id != employee_id);
        let mut rows = self.rows.lock().unwrap();
        let before = rows.len();
        rows.retain(|r| r.employee_id != employee_id);
        Ok(rows.len() < before || gens.len() < gens_before)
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
        enroll_trail: repo.trail.lock().unwrap().clone(),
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

/// `X-Device-Id` を付けて `PUT /vein/templates/{id}/module` を叩く。
async fn put_module_from(repo: &Arc<FakeRepo>, id: Uuid, device: &[u8]) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{id}/module");
    let body = json!({ "record": record(4), "consent_version": CONSENT });
    call_full(repo, None, &[("x-device-id", device)], "PUT", &uri, body).await
}

fn stored_device(repo: &FakeRepo, id: Uuid) -> Option<String> {
    repo.latest_gen(id).registered_device_id
}

#[tokio::test]
async fn put_module_saves_x_device_id_and_get_returns_it() {
    let repo = Arc::new(FakeRepo::default());
    let id = repo.add_employee("山田");
    let other = repo.add_employee("鈴木");
    let max = "a".repeat(64);
    // ヘッダ無し = NULL。ヘッダ有りは保存され、登録し直すと新しい世代になる (ヘッダ無しなら NULL)
    assert_eq!(put_module(&repo, id, &record(4)).await.0, StatusCode::OK);
    assert_eq!(stored_device(&repo, id), None);
    for device in ["alarm:0123456789abcdef", "dev-1_X", "a", max.as_str()] {
        let (status, _) = put_module_from(&repo, id, device.as_bytes()).await;
        assert_eq!(status, StatusCode::OK, "{device}");
        assert_eq!(stored_device(&repo, id).as_deref(), Some(device));
    }
    assert_eq!(put_module(&repo, id, &record(4)).await.0, StatusCode::OK);
    assert_eq!(stored_device(&repo, id), None);
    // 登録のたびに世代が増える (端末ごとの承認待ちは置き換わって取り消される)
    assert_eq!(repo.latest_gen(id).generation, 6);
    // chara の PUT は世代を作らない
    let (status, _) = call(
        &repo,
        "PUT",
        &format!("/vein/templates/{other}"),
        json!({ "consent_version": CONSENT, "charas": [hex(1)] }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(repo.gens_of(other).is_empty());

    // 承認済みの世代の一覧は registered_device_id を null か文字列で返す
    assert_eq!(
        put_module_from(&repo, id, b"alarm:0123456789abcdef")
            .await
            .0,
        StatusCode::OK
    );
    let latest = repo.latest_gen(id);
    approve_gen(&repo, latest.id).await;
    let (_, v) = call(&repo, "GET", "/vein/module-templates", Value::Null).await;
    assert_eq!(
        v["templates"][0]["registered_device_id"],
        "alarm:0123456789abcdef"
    );
    assert_eq!(put_module(&repo, id, &record(4)).await.0, StatusCode::OK);
    approve_gen(&repo, repo.latest_gen(id).id).await;
    let (_, v) = call(&repo, "GET", "/vein/module-templates", Value::Null).await;
    assert!(v["templates"][0]["registered_device_id"].is_null());
}

/// 管理者として世代を承認する (`POST /vein/generations/{id}/approve`)。
async fn approve_gen(repo: &Arc<FakeRepo>, generation_id: Uuid) {
    let uri = format!("/vein/generations/{generation_id}/approve");
    let (status, v) = call_as(repo, Some("admin"), "POST", &uri, Value::Null).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{v}");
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
    assert!(repo.gens.lock().unwrap().is_empty());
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
    assert!(repo.gens.lock().unwrap().is_empty());
}

#[tokio::test]
async fn put_module_unknown_employee_is_404_and_db_error_is_500() {
    let repo = Arc::new(FakeRepo::default());
    let id = Uuid::new_v4();
    let (status, v) = put_module(&repo, id, &record(8)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(v["error"], "employee_not_found");
    // 同意の記録は社員の居ることを先に確かめるので、世代を作る失敗は居る社員で見る
    let known = repo.add_employee("山田");
    repo.fail_device_upsert.store(true, Ordering::SeqCst);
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
    let g = repo.latest_gen(target);
    assert_eq!(
        v,
        json!({ "templates": [{
            "employee_id": target,
            "name": "山田",
            "updated_at": updated_at,
            "registered_device_id": null,
            "generation_id": g.id,
            "generation": 1,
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
    assert_eq!(
        repo.latest_gen(target).approval_kind.as_deref(),
        Some("manager")
    );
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

/// 世代を直接足す (テストの準備)。`at` があればその時刻 (秒) で作った世代にする。
fn add_gen_at(
    repo: &FakeRepo,
    id: Uuid,
    device: Option<&str>,
    record: &str,
    status: &str,
    kind: Option<&str>,
    at: Option<i64>,
) -> GenerationRow {
    let mut gens = repo.gens.lock().unwrap();
    let generation = gens
        .iter()
        .filter(|g| g.employee_id == id)
        .map(|g| g.generation)
        .max()
        .unwrap_or(0)
        + 1;
    let at = at.map_or_else(|| repo.tick(), ts);
    let row = GenerationRow {
        id: Uuid::new_v4(),
        employee_id: id,
        generation,
        record: record.to_string(),
        entry_count: crate::routes::record_count(record).map_or(0, |n| n as i32),
        registered_device_id: device.map(str::to_owned),
        status: status.to_owned(),
        origin: "register".to_owned(),
        approval_kind: kind.map(str::to_owned),
        approved_at: (status == GEN_APPROVED).then_some(at),
        revoked_at: (status == GEN_REVOKED).then_some(at),
        revoke_reason: (status == GEN_REVOKED).then(|| "manual".to_owned()),
        created_at: at,
        content_version: at,
        trim: None,
    };
    gens.push(row.clone());
    row
}

fn add_gen(
    repo: &FakeRepo,
    id: Uuid,
    device: Option<&str>,
    record: &str,
    status: &str,
) -> GenerationRow {
    let kind = (status == GEN_APPROVED).then_some(APPROVAL_ADMIN);
    add_gen_at(repo, id, device, record, status, kind, None)
}

/// 承認済みの世代を持つ乗務員を作る (`device` はその世代を登録した端末)。
fn approved_module(repo: &FakeRepo, name: &str, record: &str, device: Option<&str>) -> Uuid {
    let id = repo.add_employee(name);
    // 初めの世代は、あとから足す世代・点検の `since` より古い時刻にしておく
    add_gen_at(
        repo,
        id,
        device,
        record,
        GEN_APPROVED,
        Some(APPROVAL_ADMIN),
        Some(100),
    );
    id
}

/// 基準の時刻から `n` 秒後。
fn ts(n: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_700_000_000 + n, 0).unwrap()
}

/// 承認済みの世代を、時刻 (秒) を指定して直接足す。
fn add_device_record(repo: &FakeRepo, id: Uuid, device: &str, record: &str, at: i64) {
    add_gen_at(
        repo,
        id,
        Some(device),
        record,
        GEN_APPROVED,
        Some(APPROVAL_ADMIN),
        Some(at),
    );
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
async fn module_list_serves_the_newest_approved_generation_to_every_device() {
    let repo = Arc::new(FakeRepo::default());
    let base = template_of_seed(1, 3);
    let id = approved_module(&repo, "山田", &base, Some("kiosk-1"));
    let g1 = repo.latest_gen(id);
    let item = |g: &GenerationRow, record: &str, device: &str, n: i32| {
        json!({
            "employee_id": id, "record": record, "updated_at": g.content_version,
            "registered_device_id": device, "composed": false,
            "generation": n, "generation_id": g.id, "generation_state": "approved",
        })
    };
    let before = json!({ "templates": [item(&g1, &base, "kiosk-1", 1)] });
    // ヘッダ無し (管理者のログイン)
    let (_, v) = call(&repo, "GET", "/vein/module-templates", Value::Null).await;
    assert_eq!(v, before);
    // 端末の一括同期には、外している人・印が効いている人の一覧 (ここでは空) が足される。どの端末にも同じ世代
    let mut for_device = before.clone();
    for_device["excluded_employee_ids"] = json!([]);
    for_device["trimmed_employee_ids"] = json!([]);
    assert_eq!(get_modules_as(&repo, b"kiosk-1").await.1, for_device);
    assert_eq!(get_modules_as(&repo, b"kiosk-2").await.1, for_device);
    // 別の端末 (kiosk-2) で足した承認済みの世代が一番新しい。ヘッダ無しと、その世代を登録した端末・登録した世代を持たない端末は
    // それを配られる。世代 1 を登録した端末 (kiosk-1) は、その端末で撮った世代 1 のまま (端末ごとに配る)
    let newer = template_of_seed(2, 3);
    add_device_record(&repo, id, "kiosk-2", &newer, 5000);
    let g2 = repo.latest_gen(id);
    let after = json!({ "templates": [item(&g2, &newer, "kiosk-2", 2)] });
    let (_, v) = call(&repo, "GET", "/vein/module-templates", Value::Null).await;
    assert_eq!(v, after);
    assert_eq!(
        get_modules_as(&repo, b"kiosk-2").await.1["templates"],
        after["templates"]
    );
    assert_eq!(
        get_modules_as(&repo, b"kiosk-9").await.1["templates"],
        after["templates"]
    );
    assert_eq!(
        get_modules_as(&repo, b"kiosk-1").await.1["templates"],
        before["templates"]
    );
    // 古い `pick` は読んで捨てる
    let (_, v) = get_modules_query(&repo, b"kiosk-1", "pick=own").await;
    assert_eq!(v["templates"], before["templates"]);
}

#[tokio::test]
async fn a_pending_generation_is_served_only_to_the_device_that_registered_it() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    let g1 = repo.latest_gen(id);
    let fresh = template_of_seeds(&[7, 7, 7, 8, 9, 10]);
    let (status, v) = register_from(&repo, id, b"bp-1", &fresh).await;
    assert_eq!(
        (status, &v["approved"]),
        (StatusCode::OK, &json!(false)),
        "{v}"
    );
    let g2 = repo.latest_gen(id);
    assert_eq!((g2.generation, g2.status.as_str()), (2, "pending"));
    // 古い画面 (generations=1 無し) は承認待ちを知らない: どの端末も承認済みの世代 1
    for device in [&b"bp-1"[..], b"kiosk-9"] {
        let (_, v) = get_modules_as(&repo, device).await;
        assert_eq!(v["templates"][0]["generation"], 1);
        assert_eq!(v["templates"][0]["record"], g1.record);
    }
    // 新しい画面: 登録した端末だけ承認待ちの世代 (その端末のモジュールの記録のまま)
    let (_, v) = get_modules_query(&repo, b"bp-1", "generations=1").await;
    let t = &v["templates"][0];
    assert_eq!(
        (&t["generation"], &t["generation_state"], &t["record"]),
        (&json!(2), &json!("pending_own"), &json!(fresh)),
        "{v}"
    );
    let (_, v) = get_modules_query(&repo, b"kiosk-9", "generations=1").await;
    let t = &v["templates"][0];
    assert_eq!(
        (&t["generation"], &t["generation_state"]),
        (&json!(1), &json!("approved"))
    );
    // 承認すると全端末が新しい世代に切り替わる
    approve_gen(&repo, g2.id).await;
    for device in [&b"bp-1"[..], b"kiosk-9"] {
        let (_, v) = get_modules_query(&repo, device, "generations=1").await;
        let t = &v["templates"][0];
        assert_eq!(
            (&t["generation"], &t["generation_state"], &t["record"]),
            (&json!(2), &json!("approved"), &json!(fresh))
        );
    }
    // 承認済みが 1 つも無い人の承認待ちは、登録した端末だけに配る (ほかには何も配らない)
    let alone = repo.add_employee("新人");
    let (_, v) = register_from(&repo, alone, b"bp-1", &record(8)).await;
    assert_eq!(v["approved"], false, "{v}");
    let ids = |v: &Value| -> Vec<String> {
        v["templates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["employee_id"].as_str().unwrap().to_owned())
            .collect()
    };
    let (_, v) = get_modules_query(&repo, b"bp-1", "generations=1").await;
    assert!(ids(&v).contains(&alone.to_string()));
    let (_, v) = get_modules_query(&repo, b"kiosk-9", "generations=1").await;
    assert!(!ids(&v).contains(&alone.to_string()));
    let (_, v) = get_modules_as(&repo, b"bp-1").await;
    assert!(!ids(&v).contains(&alone.to_string()));
    // 承認済みより古い承認待ちは、承認されても配られない (一番新しい承認済みのまま)
    let old = repo.latest_gen(alone);
    let (_, _) = put_module(&repo, alone, &record(8)).await;
    approve_gen(&repo, repo.latest_gen(alone).id).await;
    approve_gen(&repo, old.id).await;
    let (_, v) = get_modules_as(&repo, b"bp-1").await;
    let t = v["templates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["employee_id"] == alone.to_string())
        .unwrap();
    // 登録した端末 (bp-1) には、そこで登録した承認済みの世代 (古い方)。それ以外の端末には一番新しい承認済み
    assert_eq!(t["generation"], old.generation);
    let (_, v) = get_modules_as(&repo, b"kiosk-9").await;
    assert_eq!(
        item_of(&v, alone)["generation"],
        repo.latest_gen(alone).generation
    );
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
async fn study_check_keep_drops_the_oldest_past_six() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(
        &repo,
        "山田",
        &template_of_seeds(&[1, 2, 3, 4, 5, 6]),
        Some("kiosk-1"),
    );
    // 配っている世代 (一番新しい) は本が満杯 (6 件)。満杯なら育てず、覚えに残す
    add_device_record(
        &repo,
        id,
        "kiosk-2",
        &template_of_seeds(&[7, 7, 7, 7, 7, 7]),
        100,
    );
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
    for method in ["list_device_record_history", "append_device_record_history"] {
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
        ("POST", "/vein/enroll-reports", true),
        ("POST", "/api/vein/enroll-reports", true),
        ("GET", "/api/vein/enroll-reports", false),
        ("POST", "/vein/diagnosis-reports", true),
        ("POST", "/api/vein/diagnosis-reports", true),
        ("GET", "/api/vein/diagnosis-reports", true),
        ("DELETE", "/api/vein/diagnosis-reports", false),
        ("POST", "/vein/diagnosis-reports/replace", true),
        ("POST", "/api/vein/diagnosis-reports/replace", true),
        ("GET", "/api/vein/diagnosis-reports/replace", false),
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

/// 認証の一覧の 1 行の元にする照合 1 回 (必須の欄だけ。今の時刻から `ms` ミリ秒後)
fn log_event(device: &str, mode: &str, result: &str, ms: i64) -> NewMatchEvent {
    NewMatchEvent {
        device_id: device.into(),
        firmware: None,
        mode: mode.into(),
        expected_employee_id: None,
        result: result.into(),
        slot: None,
        slot_employee_id: None,
        via: None,
        rule: None,
        score: None,
        threshold: None,
        thresholds: None,
        fv_slot: None,
        fp_slot: None,
        fv_score: None,
        learned_slot: None,
        gray: None,
        ir: None,
        frames: None,
        xg: None,
        ident_ms: None,
        error: None,
        bh: None,
        bl: None,
        captured_at: Utc::now() - chrono::Duration::seconds(5) + chrono::Duration::milliseconds(ms),
        page_url: None,
        screen: None,
        photo_url: None,
    }
}

#[tokio::test]
async fn auth_log_lists_match_events_and_enroll_reports_per_device_for_admins_and_developers() {
    let repo = Arc::new(FakeRepo::default());
    let id = repo.add_employee("山田");
    let stranger = Uuid::new_v4();
    let tenant = Uuid::nil();
    // 照合の記録: 1:1 で FV、1:N で FP (撮影の無い回・指紋互換の層の回も載る)、1:N の不一致 (乗務員なし)、名簿に無い人
    let events = [
        NewMatchEvent {
            expected_employee_id: Some(id),
            slot_employee_id: Some(id),
            via: Some("FV".into()),
            page_url: Some("/tenko/start?step=2".into()),
            screen: Some("tenko-start".into()),
            ..log_event("kiosk-1", "verify", "IDENTIFIED", 0)
        },
        NewMatchEvent {
            slot_employee_id: Some(id),
            via: Some("FP".into()),
            ..log_event("alarm:0a1b", "identify", "IDENTIFIED", 1)
        },
        log_event("kiosk-1", "identify", "NOMATCH", 2),
        NewMatchEvent {
            expected_employee_id: Some(stranger),
            ..log_event("kiosk-1", "verify", "NOMATCH", 4)
        },
    ];
    repo.match_events
        .lock()
        .unwrap()
        .extend(events.into_iter().map(|e| (tenant, e)));
    // 別のテナントの行は出ない
    repo.match_events.lock().unwrap().push((
        Uuid::new_v4(),
        log_event("kiosk-1", "verify", "IDENTIFIED", 3),
    ));
    // 登録の結果 (口で保存したもの。端末つきと端末なし)
    let body = json!({ "result": "failure", "employee_id": id, "reason": "not_enough", "shots": 10, "kept": 4 });
    let (status, _) = post_enroll_report(&repo, Some(b"kiosk-1"), body).await;
    assert_eq!(status, StatusCode::OK);
    let body = json!({ "result": "success", "employee_id": id, "shots": 7, "kept": 6, "outcome": "pending" });
    let (status, _) = post_enroll_report(&repo, None, body).await;
    assert_eq!(status, StatusCode::OK);

    // 管理者でも開発者でもなければ 403
    for role in [None, Some("viewer")] {
        let (status, _) = call_full(&repo, role, &[], "GET", "/vein/auth-log", Value::Null).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{role:?}");
    }
    // 開発者 (MCP) は role が無くても見られる
    let (status, v) = call_full(&repo, None, &[DEV], "GET", "/vein/auth-log", Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["entries"].as_array().unwrap().len(), 6);

    // 管理者 (画面)。日付を省くと今日、古い順、端末名は引けなければ id の先頭 (端末が無ければ空)
    let (status, v) = call_full(
        &repo,
        Some("admin"),
        &[],
        "GET",
        "/vein/auth-log",
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let today = crate::report::today(Utc::now()).to_string();
    assert_eq!(v["day"], json!(today));
    assert_eq!(v["device_id"], Value::Null);
    assert_eq!(v["more"], json!(false));
    let entries = v["entries"].as_array().unwrap();
    let kinds: Vec<(&str, Option<&str>)> = entries
        .iter()
        .map(|e| (e["kind"].as_str().unwrap(), e["device_id"].as_str()))
        .collect();
    assert_eq!(
        kinds,
        [
            ("auth", Some("kiosk-1")),
            ("auth", Some("alarm:0a1b")),
            ("auth", Some("kiosk-1")),
            ("auth", Some("kiosk-1")),
            ("enroll", Some("kiosk-1")),
            ("enroll", None),
        ]
    );
    assert_eq!(
        entries[0],
        json!({
            "id": entries[0]["id"], "at": entries[0]["at"], "device_id": "kiosk-1", "device_name": "kiosk-1",
            "employee_id": id, "employee_name": "山田", "module_result": "IDENTIFIED",
            "kind": "auth", "mode": "verify", "via": "FV",
            "hit_employee_id": id, "hit_employee_name": "山田",
            "reason": null, "outcome": null, "shots": null, "kept": null,
            "page_url": "/tenko/start?step=2", "screen": "tenko-start",
            "method": "vein", "best_similarity": null, "photo_url": null,
        })
    );
    // 1:N は当たった人を本人とし、FP の回も出す
    assert_eq!(
        (
            entries[1]["employee_id"].clone(),
            entries[1]["via"].as_str(),
            entries[1]["mode"].as_str()
        ),
        (json!(id), Some("FP"), Some("identify"))
    );
    // 1:N の不一致は乗務員なし (null)
    assert_eq!(
        (
            entries[2]["employee_id"].clone(),
            entries[2]["employee_name"].clone(),
            entries[2]["module_result"].as_str()
        ),
        (Value::Null, Value::Null, Some("NOMATCH"))
    );
    // 名簿に無い人は名前が null
    assert_eq!(
        (
            entries[3]["employee_id"].clone(),
            entries[3]["employee_name"].clone()
        ),
        (json!(stranger), Value::Null)
    );
    assert_eq!(
        entries[4],
        json!({
            "id": entries[4]["id"], "at": entries[4]["at"], "device_id": "kiosk-1", "device_name": "kiosk-1",
            "employee_id": id, "employee_name": "山田", "module_result": "failure",
            "kind": "enroll", "mode": null, "via": null,
            "hit_employee_id": null, "hit_employee_name": null,
            "reason": "not_enough", "outcome": null, "shots": 10, "kept": 4,
            "page_url": null, "screen": null,
            "method": "vein", "best_similarity": null, "photo_url": null,
        })
    );
    assert_eq!(
        (
            entries[5]["device_name"].as_str(),
            entries[5]["outcome"].as_str(),
            entries[5]["module_result"].as_str()
        ),
        (Some(""), Some("pending"), Some("success"))
    );

    // 端末で絞る (ハイフンの形も保存の形にそろえる)。端末名は引き手の名前。端末の無い登録の結果は出ない
    let labels = Arc::new(FakeLabels {
        names: Some(vec![("alarm:0a1b", "事務所の端末")]),
        ..Default::default()
    });
    let shared_labels: SharedDeviceLabels = labels.clone();
    *repo.labels.lock().unwrap() = Some(shared_labels);
    let uri = format!("/vein/auth-log?day={today}&device_id=alarm-0a1b");
    let (status, v) = as_developer(&repo, "GET", &uri, Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["device_id"], "alarm:0a1b");
    let entries = v["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["device_name"], "事務所の端末");
    assert_eq!(labels.calls.lock().unwrap().len(), 1);
    let (_, v) = as_developer(
        &repo,
        "GET",
        "/vein/auth-log?device_id=kiosk-1",
        Value::Null,
    )
    .await;
    assert_eq!(v["entries"].as_array().unwrap().len(), 4);

    // 前の日は 0 件 (端末名は引かない)。明日・読めない日・形の違う端末は 400
    let (status, v) =
        as_developer(&repo, "GET", "/vein/auth-log?day=2026-01-01", Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["entries"], json!([]));
    assert_eq!(labels.calls.lock().unwrap().len(), 2);
    let tomorrow = (crate::report::today(Utc::now()) + chrono::Duration::days(1)).to_string();
    for (query, word) in [
        (format!("day={tomorrow}"), "bad_day"),
        ("day=x".to_string(), "bad_day"),
        ("device_id=a%20b".to_string(), "bad_device_id"),
    ] {
        let uri = format!("/vein/auth-log?{query}");
        let (status, v) = as_developer(&repo, "GET", &uri, Value::Null).await;
        assert_eq!(
            (status, v["error"].as_str()),
            (StatusCode::BAD_REQUEST, Some(word)),
            "{query}"
        );
    }

    // 上限を超えたら先頭から上限まで + more
    let first = repo.match_events.lock().unwrap()[0].clone();
    repo.match_events
        .lock()
        .unwrap()
        .extend(std::iter::repeat_n(first, AUTH_LOG_MAX));
    let (_, v) = as_developer(&repo, "GET", "/vein/auth-log", Value::Null).await;
    assert_eq!(v["entries"].as_array().unwrap().len(), AUTH_LOG_MAX);
    assert_eq!(v["more"], json!(true));

    repo.fail_shot_methods.lock().unwrap().push("list_auth_log");
    let (status, _) = as_developer(&repo, "GET", "/vein/auth-log", Value::Null).await;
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

fn replace_current_record(repo: &FakeRepo, id: Uuid, seed: u64) {
    let mut gens = repo.gens.lock().unwrap();
    gens.iter_mut()
        .filter(|g| g.employee_id == id)
        .max_by_key(|g| g.generation)
        .unwrap()
        .record = template_of_seeds(&[seed, seed, seed]);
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
    repo.gens
        .lock()
        .unwrap()
        .retain(|g| g.employee_id != ids[0]);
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
    // 承認済みの世代 1 は動かさず、新しい世代 2 が自動承認 (承認待ちの一覧は空)
    let gens = repo.gens_of(id);
    assert_eq!(gens.len(), 2);
    assert_eq!(
        (
            gens[0].generation,
            gens[0].status.as_str(),
            gens[0].record.clone()
        ),
        (1, "approved", template_of_seeds(&[7, 7, 7]))
    );
    assert_eq!(
        (
            gens[1].generation,
            gens[1].approval_kind.as_deref(),
            gens[1].origin.as_str()
        ),
        (2, Some("auto"), "register")
    );
    assert_eq!(v["generation"], 2);
    assert_eq!(repo.enroll_events.lock().unwrap().len(), 1);
    let (_, pending) = call(&repo, "GET", "/vein/module-templates/pending", Value::Null).await;
    assert_eq!(
        pending["templates"].as_array().unwrap().len(),
        0,
        "{pending}"
    );
    // どの端末にも、新しい世代 (承認済みの一番新しい 1 つ) を配る
    for device in [&b"bp-1"[..], b"kiosk-9"] {
        let (_, served) = get_modules_query(&repo, device, "pick=own").await;
        assert_eq!(
            served["templates"][0]["record"],
            template_of_seeds(&[7, 7, 7, 7, 7, 7])
        );
        assert_eq!(served["templates"][0]["generation"], 2);
    }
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
        item_of(&served, id)["record"],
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
    assert_eq!(item_of(&served, id)["record"], fresh);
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
    // 別の端末では承認できない
    let (status, _) = call_as(&repo, Some("admin"), "POST", &uri, body("kiosk-9")).await;
    assert_eq!(status, StatusCode::CONFLICT);
    // 登録した端末を指すと承認され、全端末にその世代を配る
    let (status, v) = call_as(&repo, Some("admin"), "POST", &uri, body("bp-1")).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{v}");
    let (_, pending) = call(&repo, "GET", "/vein/module-templates/pending", Value::Null).await;
    assert_eq!(pending["templates"].as_array().unwrap().len(), 0);
    let (_, served) = get_modules_query(&repo, b"kiosk-9", "pick=own").await;
    assert_eq!(served["templates"][0]["record"], fresh);
    assert_eq!(repo.latest_gen(id).approval_kind.as_deref(), Some("admin"));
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
    assert_eq!(repo.latest_gen(id).status, "pending");
    assert_eq!(v["approved"], false);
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
    assert_eq!(repo.latest_gen(alone).status, "pending");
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

/// `POST /vein/verify-shot` を本体 `body` と追加のヘッダーで叩く。
async fn verify_shot_body(
    repo: &Arc<FakeRepo>,
    headers: &[(&str, &[u8])],
    body: Value,
) -> (StatusCode, Value) {
    call_full(repo, None, headers, "POST", "/vein/verify-shot", body).await
}

#[tokio::test]
async fn verify_shot_without_detail_answers_exactly_as_before() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    approved_module(
        &repo,
        "他人",
        &template_of_seeds(&[99, 99, 99]),
        Some("kiosk-1"),
    );
    for shot in [chara_shot(7), chara_shot(99), record_shot(7)] {
        let (_, plain) = verify_shot(&repo, id, &shot).await;
        // 欄は今までの 4 つだけ
        let mut keys: Vec<&String> = plain.as_object().unwrap().keys().collect();
        keys.sort();
        assert_eq!(keys, ["coarse", "matched", "rule", "scores"], "{plain}");
        // detail: false も省略と 1 バイトも違わない。端末の印は読まない (壊れた印でも 422 にしない)
        for headers in [
            &[][..],
            &[KIOSK][..],
            &[("x-device-id", &b"bad id!"[..])][..],
        ] {
            let (status, v) = verify_shot_body(
                &repo,
                headers,
                json!({ "employee_id": id, "shot": shot, "detail": false }),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(v.to_string(), plain.to_string());
        }
    }
    assert!(repo.shots.lock().unwrap().is_empty());
    assert!(repo.judgments.lock().unwrap().is_empty());
}

#[tokio::test]
async fn verify_shot_detail_breaks_down_each_entry_and_the_top10_without_saving() {
    let repo = Arc::new(FakeRepo::default());
    // 本人の記録の 3 枚目だけ別の指 (99)。他人は誰とも重ならない 55 の指 (本人の記録に 55 の枚を入れない:
    // 入れると 55 の撮影で本人と他人が同点になり、順位が乗務員の ID (乱数) の順で決まってしまう)
    let me = approved_module(
        &repo,
        "山田",
        &template_of_seeds(&[7, 7, 99]),
        Some("kiosk-1"),
    );
    let other = approved_module(
        &repo,
        "他人",
        &template_of_seeds(&[55, 55, 55]),
        Some("kiosk-1"),
    );
    let gens_before = repo.gens.lock().unwrap().len();
    let detail = |shot: String, headers: &'static [(&'static str, &'static [u8])]| {
        let repo = repo.clone();
        async move {
            verify_shot_body(
                &repo,
                headers,
                json!({ "employee_id": me, "shot": shot, "detail": true }),
            )
            .await
        }
    };

    // 本人の指: 3 枚に分けた結果。1・2 枚目は合格、3 枚目 (別の指) は落ちる。top10 の 1 位は本人
    let (status, v) = detail(chara_shot(7), &[KIOSK]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["matched"], true);
    assert_eq!(v["logic_version"], auth_shots::logic_version());
    let entries = v["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 3, "{v}");
    let pass: Vec<&Value> = entries.iter().map(|e| &e["pass"]).collect();
    assert_eq!(pass, [&json!(true), &json!(true), &json!(false)]);
    for (i, e) in entries.iter().enumerate() {
        assert_eq!(e["index"], i);
        assert_eq!(e["scores"].as_array().unwrap().len(), 3);
        assert!(e["verified"].is_boolean());
        let shift = e["shift"].as_object().unwrap();
        let mut keys: Vec<&String> = shift.keys().collect();
        keys.sort();
        assert_eq!(keys, ["dx", "dy", "overlap", "overlap0"]);
    }
    assert_eq!(
        (&entries[0]["rule"], &entries[0]["coarse"]),
        (&json!("A"), &json!(0))
    );
    let top10 = &v["top10"];
    assert_eq!(top10["result"], "match");
    assert_eq!(top10["error"], Value::Null);
    assert_eq!(top10["logic_version"], auth_shots::logic_version_top10());
    let first = &top10["candidates"][0];
    assert_eq!(
        (
            &first["rank"],
            &first["employee_id"],
            &first["is_self"],
            &first["matched"]
        ),
        (&json!(1), &json!(me), &json!(true), &json!(true))
    );
    assert!(first["scores"].is_array() && first["coarse"].is_number() && first["rule"].is_string());

    // 他人の記録しか近くない撮影: 1 位が他人 (is_self: false) に入れ替わり、本人は 2 位
    let (_, v) = detail(chara_shot(55), &[KIOSK]).await;
    assert_eq!(v["top10"]["result"], "match", "{v}");
    let candidates = v["top10"]["candidates"].as_array().unwrap();
    assert_eq!(
        (
            &candidates[0]["employee_id"],
            &candidates[0]["is_self"],
            &candidates[0]["matched"]
        ),
        (&json!(other), &json!(false), &json!(true)),
        "{v}"
    );
    let mine = candidates.iter().find(|c| c["is_self"] == true).unwrap();
    assert_eq!(
        (&mine["employee_id"], &mine["rank"], &mine["matched"]),
        (&json!(me), &json!(2), &json!(false))
    );
    // 同点ではない (順位が乗務員の ID の順に頼らない)
    assert!(
        mine["coarse"].as_u64() > candidates[0]["coarse"].as_u64(),
        "{v}"
    );
    assert_eq!(
        candidates.iter().filter(|c| c["is_self"] == true).count(),
        1
    );

    // 端末が分からない (ブラウザ): 全体の最新の記録で同じように分ける
    let (status, v) = detail(chara_shot(7), &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["entries"].as_array().unwrap().len(), 3);
    assert_eq!(v["top10"]["candidates"].as_array().unwrap().len(), 2);

    // 氏名・撮影・記録は返さない
    let text = v.to_string();
    assert!(!text.contains("山田") && !text.contains("他人"), "{text}");
    assert!(!text.contains(&chara_shot(7)) && !text.contains(&template_of_seeds(&[7, 7, 99])));

    // 読めない撮影: 枚ごとの点数は null、top10 は error
    let mut chara_like = vec![0xbd, 0xbd];
    chara_like.resize(0x448, 0);
    let (status, v) = detail(STANDARD.encode(chara_like), &[KIOSK]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["matched"], false);
    let entries = v["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 3);
    assert_eq!(
        (
            &entries[0]["scores"],
            &entries[0]["pass"],
            &entries[0]["shift"]
        ),
        (&Value::Null, &json!(false), &Value::Null)
    );
    assert_eq!(
        (&v["top10"]["result"], &v["top10"]["error"]),
        (&json!("error"), &json!("unreadable_shot"))
    );

    // 何も書かない (認証ログの撮影・判定・世代)
    assert!(repo.shots.lock().unwrap().is_empty());
    assert!(repo.judgments.lock().unwrap().is_empty());
    assert_eq!(repo.gens.lock().unwrap().len(), gens_before);
}

#[tokio::test]
async fn verify_shot_detail_without_records_and_its_errors() {
    let repo = Arc::new(FakeRepo::default());
    // 誰も記録を持たない: 枚は無く、top10 は no_approved_record
    let nobody = Uuid::new_v4();
    let body = json!({ "employee_id": nobody, "shot": chara_shot(7), "detail": true });
    let (status, v) = verify_shot_body(&repo, &[KIOSK], body.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["entries"], json!([]));
    assert_eq!(
        v["top10"],
        json!({
            "result": "error",
            "error": "no_approved_record",
            "logic_version": auth_shots::logic_version_top10(),
            "candidates": [],
        })
    );
    // 本人の記録が無くても、他の人は並ぶ (is_self は無い)
    enrolled_7(&repo);
    let (_, v) = verify_shot_body(&repo, &[KIOSK], body.clone()).await;
    assert_eq!(v["entries"], json!([]));
    assert_eq!(v["top10"]["candidates"][0]["is_self"], false);
    // detail のときだけ端末の印を読む: 壊れた印は 422
    let (status, v) = verify_shot_body(&repo, &[("x-device-id", b"bad id!")], body.clone()).await;
    assert_eq!(
        (status, v["error"].as_str()),
        (StatusCode::UNPROCESSABLE_ENTITY, Some("invalid_device_id"))
    );
    // 配る世代の読み込みの失敗は 500
    repo.fail_gen.lock().unwrap().push("servable_generations");
    let (status, _) = verify_shot_body(&repo, &[KIOSK], body).await;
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
        enroll_trail: repo.trail.lock().unwrap().clone(),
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

/// `templates` の一覧のうち、乗務員 `id` の 1 件。
fn item_of(v: &Value, id: Uuid) -> &Value {
    v["templates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["employee_id"] == id.to_string())
        .unwrap()
}

const CHECK_URI: &str = "/vein/devices/approval-check";

/// 点検の `since` (初めの世代 `approved_module` = 100 秒より後。足した世代は 150 秒から)。
fn since_after_first_generations() -> String {
    ts(120).format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

/// 自動で承認された端末ごとの記録を、時刻を指定して直接置く。
fn add_auto_approved(repo: &FakeRepo, id: Uuid, device: &str, record: &str, at: i64) {
    add_gen_at(
        repo,
        id,
        Some(device),
        record,
        GEN_APPROVED,
        Some("auto"),
        Some(at),
    );
}

/// 承認待ちの世代を、時刻を指定して直接置く。
fn add_pending(repo: &FakeRepo, id: Uuid, device: &str, record: &str, at: i64) {
    add_gen_at(repo, id, Some(device), record, GEN_PENDING, None, Some(at));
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

    let uri = format!("{CHECK_URI}?since={}", since_after_first_generations());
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
    let uri = format!("{CHECK_URI}?since={}", since_after_first_generations());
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
    repo.gens.lock().unwrap().retain(|g| g.employee_id != other);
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
    let id = repo.add_employee("山田");
    let record = template_of_seeds(&[7]);
    // 自動承認・承認待ち・それ以外の承認済みを混ぜても、預かった時刻の順に 1 本の列で送る
    for n in 0..=crate::generations::APPROVAL_CHECK_LIMIT as i64 {
        let add = [add_auto_approved, add_pending, add_device_record][n as usize % 3];
        add(&repo, id, &format!("bp-{n}"), &record, 200 + n);
    }
    let uri = format!("{CHECK_URI}?since=2020-01-01T00:00:00Z");
    let (_, v) = as_developer(&repo, "GET", &uri, Value::Null).await;
    assert_eq!(
        v["records"].as_array().unwrap().len(),
        crate::generations::APPROVAL_CHECK_LIMIT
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
        format!("bp-{}", crate::generations::APPROVAL_CHECK_LIMIT)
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
        "bh": 7,
        "bl": 0,
        "firmware": "v1.2.3",
        "captured_at": "2026-11-09T01:02:03Z",
        "page_url": "  /tenko/start?step=2  ",
        "screen": "tenko-start",
        "photo_url": "  https://photos.example/vein/1.jpg  ",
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
            bh: Some(7),
            bl: Some(0),
            captured_at: "2026-11-09T01:02:03Z".parse().unwrap(),
            page_url: Some("/tenko/start?step=2".into()),
            screen: Some("tenko-start".into()),
            photo_url: Some("https://photos.example/vein/1.jpg".into()),
        }
    );
}

#[tokio::test]
async fn match_event_drops_a_blank_or_too_long_photo_url_and_still_saves() {
    let repo = Arc::new(FakeRepo::default());
    let too_long = "a".repeat(crate::face_events::PHOTO_URL_MAX + 1);
    for (i, photo_url) in [json!("   "), json!(too_long), json!(null)]
        .into_iter()
        .enumerate()
    {
        let body = json!({
            "mode": "identify", "result": "NOMATCH", "captured_at": "2026-11-09T01:02:03Z",
            "photo_url": photo_url,
        });
        let (status, v) = post_match_event(&repo, Some(b"kiosk-1"), body).await;
        assert_eq!((status, v), (StatusCode::CREATED, json!({})), "case {i}");
        let saved = repo.match_events.lock().unwrap();
        assert_eq!(saved.last().unwrap().1.photo_url, None, "case {i}");
    }
}

#[tokio::test]
async fn auth_log_shows_the_photo_of_a_vein_match_and_is_readable_by_a_device_key() {
    let repo = Arc::new(FakeRepo::default());
    let yamada = repo.add_employee("山田");
    // 本人の回も不一致の回も写真が載る
    for (result, url) in [
        ("IDENTIFIED", "https://photos.example/vein/ok.jpg"),
        ("NOMATCH", "https://photos.example/vein/ng.jpg"),
    ] {
        let body = json!({
            "mode": "verify", "result": result, "expected_employee_id": yamada,
            "captured_at": Utc::now().to_rfc3339(), "photo_url": url,
        });
        let (status, _) = post_match_event(&repo, Some(b"kiosk-1"), body).await;
        assert_eq!(status, StatusCode::CREATED);
    }
    // 端末の鍵 (ログイン無し + X-Device-Id。運行管理者の席) は読める
    let (status, v) = call_full(&repo, None, &[KIOSK], "GET", "/vein/auth-log", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    // 行の id (写真を引く口の鍵) が返る
    let ids: Vec<&Value> = v["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| &e["id"])
        .collect();
    assert_eq!(
        ids,
        [
            &json!(fake_match_event_id(0)),
            &json!(fake_match_event_id(1))
        ]
    );
    let got: Vec<(&Value, &Value, &Value)> = v["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| (&e["method"], &e["module_result"], &e["photo_url"]))
        .collect();
    assert_eq!(
        got,
        [
            (
                &json!("vein"),
                &json!("IDENTIFIED"),
                &json!("https://photos.example/vein/ok.jpg")
            ),
            (
                &json!("vein"),
                &json!("NOMATCH"),
                &json!("https://photos.example/vein/ng.jpg")
            ),
        ]
    );
    // 管理者でも開発者でも端末の鍵でもなければ 403 (ログインした管理者でない人は X-Device-Id を付けても通らない)
    type Case<'a> = (Option<&'a str>, &'a [(&'a str, &'a [u8])]);
    let cases: [Case; 3] = [
        (None, &[]),
        (Some("viewer"), &[]),
        (Some("viewer"), &[KIOSK]),
    ];
    for (role, headers) in cases {
        let (status, _) =
            call_full(&repo, role, headers, "GET", "/vein/auth-log", Value::Null).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{role:?}");
    }
}

#[tokio::test]
async fn match_event_drops_a_bad_screen_or_url_and_still_saves() {
    let repo = Arc::new(FakeRepo::default());
    let url_300 = format!("/{}", "あ".repeat(299));
    let cases: Vec<(Value, Value, Option<String>, Option<String>)> = vec![
        // `/` で始まらない URL・使えない文字のある画面名は捨てる (記録は残す)
        (
            json!("http://example.com/tenko"),
            json!("Kiosk!"),
            None,
            None,
        ),
        (json!("tenko/start"), json!(""), None, None),
        (json!("   "), json!("a".repeat(33)), None, None),
        (json!(null), json!("TENKO"), None, None),
        // 301 文字の URL は 300 文字に切る・32 文字の画面名は採る
        (
            json!(format!("{url_300}x")),
            json!("a".repeat(32)),
            Some(url_300.clone()),
            Some("a".repeat(32)),
        ),
        (
            json!(url_300),
            json!("vein-2"),
            Some(url_300.clone()),
            Some("vein-2".into()),
        ),
    ];
    for (i, (page_url, screen, want_url, want_screen)) in cases.into_iter().enumerate() {
        let body = json!({
            "mode": "identify", "result": "NOMATCH", "captured_at": "2026-11-09T01:02:03Z",
            "page_url": page_url, "screen": screen,
        });
        let (status, v) = post_match_event(&repo, Some(b"kiosk-1"), body).await;
        assert_eq!((status, v), (StatusCode::CREATED, json!({})), "case {i}");
        let saved = repo.match_events.lock().unwrap();
        let last = &saved.last().unwrap().1;
        assert_eq!(
            (last.page_url.clone(), last.screen.clone()),
            (want_url, want_screen),
            "case {i}"
        );
        assert_eq!(saved.len(), i + 1);
    }
    // 送らなければ None
    let body =
        json!({ "mode": "identify", "result": "NOMATCH", "captured_at": "2026-11-09T01:02:03Z" });
    post_match_event(&repo, Some(b"kiosk-1"), body).await;
    let saved = repo.match_events.lock().unwrap();
    let last = &saved.last().unwrap().1;
    assert_eq!(
        (last.page_url.as_deref(), last.screen.as_deref()),
        (None, None)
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
        ("bh", json!(-1)),
        ("bl", json!(100_001)),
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

/// 撮影の印 bH / bL つきの照合の記録を送る (`bh`・`bl` は無ければ省く)
async fn post_marked_event(
    repo: &Arc<FakeRepo>,
    device: &str,
    at: &str,
    bh: Option<i64>,
    bl: Option<i64>,
) -> StatusCode {
    let mut body = json!({
        "mode": "identify",
        "result": "IDENTIFIED",
        "gray": 61,
        "ir": 20,
        "frames": 4,
        "firmware": "v1.2.3\nx",
        "captured_at": at,
    });
    body["bh"] = json!(bh);
    body["bl"] = json!(bl);
    post_match_event(repo, Some(device.as_bytes()), body)
        .await
        .0
}

#[tokio::test]
async fn capture_mark_alert_mails_every_marked_event() {
    let (repo, mailer) = alert_repo();
    let labels: SharedDeviceLabels = Arc::new(FakeLabels {
        names: Some(vec![("kiosk-1", "事務所\n一階")]),
        ..Default::default()
    });
    *repo.labels.lock().unwrap() = Some(labels);
    // 印が無い記録は送らない (bh・bl とも省略 / null)
    post_marked_event(&repo, "kiosk-1", "2026-11-09T01:00:00Z", None, None).await;
    assert!(mailer.sent.lock().unwrap().is_empty());
    // bl だけ入っていても 1 通 (JST 10:01:00)
    assert_eq!(
        post_marked_event(&repo, "kiosk-1", "2026-11-09T01:01:00Z", None, Some(3)).await,
        StatusCode::CREATED
    );
    {
        let sent = mailer.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].to, "a@example.com");
        assert_eq!(
            sent[0].subject,
            "指静脈: 撮影の印 bH/bL が出ました (事務所 一階)"
        );
        assert_eq!(
            sent[0].body,
            "端末 事務所 一階 で、指静脈の撮影に印 (bH / bL) が出ました。\n\n\
             時刻 (JST): 2026-11-09 10:01:00\n\
             bH: -\n\
             bL: 3\n\
             結果: IDENTIFIED\n\
             明るさ (gray): 61\n\
             赤外 (ir): 20\n\
             枚数 (frames): 4\n\
             firmware: v1.2.3 x\n\n\
             印の意味は確定していません (明るすぎ・暗すぎの印と推定)。\n"
        );
    }
    // 同じ端末の同じ日の 2 回目・3 回目も、そのたびに 1 通 (端末・日で絞らない)
    post_marked_event(&repo, "kiosk-1", "2026-11-09T01:02:00Z", Some(5), None).await;
    assert_eq!(mailer.sent.lock().unwrap().len(), 2);
    post_marked_event(&repo, "kiosk-1", "2026-11-09T14:59:00Z", Some(5), None).await;
    assert_eq!(mailer.sent.lock().unwrap().len(), 3);
    // 別の端末も 1 通
    post_marked_event(&repo, "kiosk-2", "2026-11-09T02:00:00Z", Some(5), Some(1)).await;
    assert_eq!(mailer.sent.lock().unwrap().len(), 4);
    // 印の無い記録はその後も送らない
    post_marked_event(&repo, "kiosk-1", "2026-11-09T03:00:00Z", None, None).await;
    assert_eq!(mailer.sent.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn capture_mark_alert_never_fails_the_endpoint() {
    let at = "2026-11-09T01:00:00Z";
    // 送り手が無い: 保存して成功
    let repo = Arc::new(FakeRepo::default());
    assert_eq!(
        post_marked_event(&repo, "kiosk-1", at, Some(1), None).await,
        StatusCode::CREATED
    );
    assert_eq!(repo.match_events.lock().unwrap().len(), 1);
    // 宛先が無い: 送らない
    let (repo, mailer) = alert_repo();
    repo.recipients.lock().unwrap().clear();
    post_marked_event(&repo, "kiosk-1", at, Some(1), None).await;
    assert!(mailer.sent.lock().unwrap().is_empty());
    // 判定が DB エラー: 保存して成功
    let (repo, mailer) = alert_repo();
    repo.fail_shot_methods
        .lock()
        .unwrap()
        .push("capture_mark_decision");
    assert_eq!(
        post_marked_event(&repo, "kiosk-1", at, Some(1), None).await,
        StatusCode::CREATED
    );
    assert!(mailer.sent.lock().unwrap().is_empty());
    // メールの失敗: 保存して成功
    let (repo, _) = alert_repo();
    let failing: SharedMailer = Arc::new(FakeMailer {
        fail_to: Some("a@example.com"),
        ..Default::default()
    });
    *repo.mailer.lock().unwrap() = Some(failing);
    assert_eq!(
        post_marked_event(&repo, "kiosk-1", at, Some(1), None).await,
        StatusCode::CREATED
    );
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
async fn enroll_report_is_saved_before_the_mail_and_a_save_failure_still_mails() {
    let (repo, mailer) = alert_repo();
    let me = repo.add_employee("山田 太郎");
    let body = json!({
        "result": "success", "employee_id": me, "shots": 7, "kept": 6, "line": "A",
        "outcome": "auto_approved", "others_skipped": 2,
    });
    let (status, _) = post_enroll_report(&repo, Some(b"alarm-0a1b"), body.clone()).await;
    assert_eq!(status, StatusCode::OK);
    {
        let saved = repo.enroll_reports.lock().unwrap();
        assert_eq!(saved.len(), 1);
        let (tenant, device, report, _) = &saved[0];
        assert_eq!(
            (*tenant, device.as_deref()),
            (Uuid::nil(), Some("alarm:0a1b"))
        );
        assert_eq!(
            (
                report.employee_id,
                report.result.as_str(),
                report.shots,
                report.kept,
                report.line.as_deref(),
                report.outcome.as_deref(),
                report.others_skipped,
            ),
            (
                me,
                "success",
                Some(7),
                Some(6),
                Some("A"),
                Some("auto_approved"),
                Some(2)
            )
        );
    }
    // 形の違う報告は保存しない
    let bad = json!({ "result": "maybe", "employee_id": me });
    let (status, _) = post_enroll_report(&repo, None, bad).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(repo.enroll_reports.lock().unwrap().len(), 1);
    // 保存に失敗してもメールは送り、応答は変わらない
    repo.fail_shot_methods
        .lock()
        .unwrap()
        .push("insert_enroll_report");
    let (status, v) = post_enroll_report(&repo, None, body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v, json!({ "sent": true, "delivered": 1, "failed": 0 }));
    assert_eq!(repo.enroll_reports.lock().unwrap().len(), 1);
    assert_eq!(mailer.sent.lock().unwrap().len(), 2);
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

// ============================================================================================
// 世代 (generations): 指を足す・rotate (止めてある)・覚えの確かめ・承認・取り消し・戻す・印・備考・端末の見え方
// ============================================================================================

/// 管理者として世代の一覧 (`GET /vein/templates/{id}/generations`)。
async fn generations_of(repo: &Arc<FakeRepo>, id: Uuid) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{id}/generations");
    call_as(repo, Some("admin"), "GET", &uri, Value::Null).await
}

/// 管理者として世代に `POST` (`action` は承認・取り消し・印など。`body` は本文)。
async fn gen_post(
    repo: &Arc<FakeRepo>,
    role: Option<&str>,
    generation_id: Uuid,
    action: &str,
    body: Value,
) -> (StatusCode, Value) {
    let uri = format!("/vein/generations/{generation_id}/{action}");
    call_as(repo, role, "POST", &uri, body).await
}

#[tokio::test]
async fn add_finger_makes_an_approved_generation_without_the_approval_check() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    // 厳しい線を通っている枚を足す: 本人の記録と合わなくても (判定は通さない) 承認済みの新しい世代にする
    let fresh = template_of_seeds(&[99, 99, 99, 99]);
    let (status, v) = put_device(&repo, id, Some(b"kiosk-2"), &fresh).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["generation"], 2);
    assert!(v["near"].is_array() && v["updated_at"].is_string());
    let g = repo.latest_gen(id);
    assert_eq!(
        (
            g.status.as_str(),
            g.approval_kind.as_deref(),
            g.origin.as_str()
        ),
        ("approved", Some("strict_line"), "add_finger")
    );
    assert_eq!(g.registered_device_id.as_deref(), Some("kiosk-2"));
    // 登録の履歴 (拠点カメラ用) には足さない
    assert!(repo.enroll_events.lock().unwrap().is_empty());
    // 端末ごとに配る: 足した端末と、登録した世代を持たない端末には新しい世代。世代 1 を登録した端末 (kiosk-1) は今までの世代 1
    for (device, generation) in [(&b"kiosk-1"[..], 1), (b"kiosk-2", 2), (b"kiosk-9", 2)] {
        let (_, v) = get_modules_as(&repo, device).await;
        assert_eq!(item_of(&v, id)["generation"], generation, "{device:?}");
    }
    let (_, v) = get_modules_as(&repo, b"kiosk-9").await;
    assert_eq!(item_of(&v, id)["record"], fresh);
    // この端末で外していた印は、足すと消える
    let uri = "/vein/device-exclusions";
    let body = json!({ "employee_id": id, "device_id": "kiosk-2" });
    assert_eq!(
        call_as(&repo, Some("admin"), "POST", uri, body).await.0,
        StatusCode::OK
    );
    assert_eq!(repo.exclusions.lock().unwrap().len(), 1);
    assert_eq!(
        put_device(&repo, id, Some(b"kiosk-2"), &fresh).await.0,
        StatusCode::OK
    );
    assert!(repo.exclusions.lock().unwrap().is_empty());
}

#[tokio::test]
async fn add_finger_checks_the_input_and_the_approved_generation_and_reports_errors() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    let rec = template_of_seeds(&[7, 7, 7, 7]);
    // X-Device-Id 無し・読めない記録
    assert_eq!(
        error_of(put_device(&repo, id, None, &rec).await),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!("device_id_required")
        )
    );
    assert_eq!(
        error_of(put_device(&repo, id, Some(b"kiosk-2"), "not base64!").await),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!("invalid_module_record")
        )
    );
    // 承認済みの世代が無い人 (承認待ちだけ・世代なし) には足せない
    let waiting = repo.add_employee("待ち");
    add_gen(&repo, waiting, None, &rec, GEN_PENDING);
    let none = repo.add_employee("未登録");
    for who in [waiting, none] {
        assert_eq!(
            error_of(put_device(&repo, who, Some(b"kiosk-2"), &rec).await),
            (StatusCode::CONFLICT, json!("no_approved_module_record"))
        );
    }
    assert_eq!(repo.gens_of(none).len(), 0);
    // 世代を作る間に乗務員が消えた
    repo.create_none.store(true, Ordering::SeqCst);
    assert_eq!(
        error_of(put_device(&repo, id, Some(b"kiosk-2"), &rec).await),
        (StatusCode::NOT_FOUND, json!("employee_not_found"))
    );
    repo.create_none.store(false, Ordering::SeqCst);
    // DB エラー: 承認済みの世代の読み出し・世代を作る
    repo.fail_device_list.store(true, Ordering::SeqCst);
    assert_eq!(
        put_device(&repo, id, Some(b"kiosk-2"), &rec).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    repo.fail_device_list.store(false, Ordering::SeqCst);
    repo.fail_device_upsert.store(true, Ordering::SeqCst);
    assert_eq!(
        put_device(&repo, id, Some(b"kiosk-2"), &rec).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(repo.gens_of(id).len(), 1);
}

#[tokio::test]
async fn rotate_is_stopped_and_only_returns_the_record_being_served() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    let g1 = repo.latest_gen(id);
    let fresh = template_of_seeds(&[7, 7, 7, 7, 7, 7]);
    // 入力の検査は今までどおり
    assert_eq!(
        error_of(rotate(&repo, id, None, json!({ "record": fresh })).await),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!("device_id_required")
        )
    );
    assert_eq!(
        error_of(rotate(&repo, id, Some(b"kiosk-2"), json!({})).await),
        (StatusCode::BAD_REQUEST, json!("record_required"))
    );
    assert_eq!(
        error_of(
            rotate(
                &repo,
                id,
                Some(b"kiosk-2"),
                json!({ "record": "not base64!" })
            )
            .await
        ),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!("invalid_module_record")
        )
    );
    assert_eq!(
        error_of(
            rotate(
                &repo,
                id,
                Some(b"kiosk-2"),
                json!({ "study_record": "not base64!" })
            )
            .await
        ),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!("invalid_module_record")
        )
    );
    // 承認済みの世代が無い乗務員
    let none = repo.add_employee("未登録");
    assert_eq!(
        error_of(rotate(&repo, none, Some(b"kiosk-2"), json!({ "record": fresh })).await),
        (StatusCode::CONFLICT, json!("no_approved_module_record"))
    );
    // 記録は書き換えない。配っている世代をそのまま返す (record でも study_record でも)
    for body in [json!({ "record": fresh }), json!({ "study_record": fresh })] {
        let (status, v) = rotate(&repo, id, Some(b"kiosk-2"), body).await;
        assert_eq!(status, StatusCode::OK, "{v}");
        assert_eq!(
            (
                &v["record"],
                &v["generation"],
                &v["rotated"],
                &v["updated_at"]
            ),
            (
                &json!(g1.record),
                &json!(1),
                &json!(false),
                &json!(g1.content_version)
            )
        );
    }
    assert_eq!(repo.gens_of(id).len(), 1);
    assert!(repo.history.lock().unwrap().is_empty());
    // この端末で登録した承認待ちの世代があれば、それを返す
    register_from(&repo, id, b"bp-1", &template_of_seeds(&[7, 7, 7, 8, 9, 10])).await;
    let (_, v) = rotate(&repo, id, Some(b"bp-1"), json!({ "record": fresh })).await;
    assert_eq!(v["generation"], 2);
    // DB エラー
    repo.fail_device_list.store(true, Ordering::SeqCst);
    assert_eq!(
        rotate(&repo, id, Some(b"kiosk-2"), json!({ "record": fresh }))
            .await
            .0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

#[tokio::test]
async fn study_check_reports_and_keeps_against_the_generation_being_served() {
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

    // 照らすだけ: 本人の承認済みの世代 (1 と 2) の本に当てた点数。何も書かない
    let (status, plain) = study_check(&repo, id, Some(b"kiosk-9"), &study).await;
    assert_eq!(status, StatusCode::OK, "{plain}");
    let base = template_of_seeds(&[8, 8, 8]);
    let ds = digests_and_scores(&study, &[&base, &served]);
    assert!(ds.iter().all(|(_, score)| score.is_some()), "{ds:?}");
    assert_eq!(ds[0], ds[3]);
    assert_eq!(
        plain,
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
    assert!(repo.history.lock().unwrap().is_empty());
    assert_eq!(repo.gens_of(id).len(), 2);
    // 覚えの無い記録は 0 件
    let empty = crate::refine::synthetic_study(&[1], &[]);
    let (_, v) = study_check(&repo, id, Some(b"kiosk-9"), &empty).await;
    assert_eq!(v, json!({ "learned": 0, "entries": [] }));

    // keep: 越えたのは 0 と 3 (同じ件) → 足すのは 1 行。登録部は配っている世代 (2) のまま
    let (status, v) = study_keep(&repo, id, b"kiosk-9", &study).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["kept"], 1);
    let kept = v["kept_study"].as_str().unwrap();
    let (hdr, _) = vein_match_search::parse_template(&STANDARD.decode(kept).unwrap()).unwrap();
    assert_eq!(hdr.mode, 0);
    assert_eq!(crate::refine::kept_charas(kept), vec![chara_of_seed(1)]);
    assert_eq!(charas_of(kept), charas_of(&served));
    assert_eq!(
        history_charas(&repo),
        vec![("kiosk-9".to_string(), "accepted", vec![chara_of_seed(1)])]
    );
    // 同じ件をもう一度送っても足さない。世代は変えない
    let (_, again) = study_keep(&repo, id, b"kiosk-9", &study).await;
    assert_eq!(again["kept_study"], v["kept_study"]);
    assert_eq!(repo.history.lock().unwrap().len(), 1);
    assert_eq!(repo.gens_of(id).len(), 2);
    // 別の端末の覚えは別に足す。配っている世代は同じ
    let (_, v3) = study_keep(&repo, id, b"kiosk-3", &study).await;
    assert_eq!(v3["kept"], 1);
    assert_eq!(
        charas_of(v3["kept_study"].as_str().unwrap()),
        charas_of(&served)
    );
    assert_eq!(repo.history.lock().unwrap().len(), 2);
    // 越えた件が無ければ null・0。承認済みの世代が無い人は 409
    let none = crate::refine::synthetic_study(&[1], &[Some(7), Some(8)]);
    assert_eq!(
        study_keep(&repo, Uuid::new_v4(), b"kiosk-9", &none).await.0,
        StatusCode::CONFLICT
    );
    let (status, v) = study_keep(&repo, id, b"kiosk-5", &none).await;
    assert_eq!(
        (status, &v["kept_study"], &v["kept"]),
        (StatusCode::OK, &Value::Null, &json!(0))
    );
    // 承認済みの世代があっても、keep で配る世代が選べなければ 409 (読み出しの間に取り消された)
    repo.servable_empty.store(true, Ordering::SeqCst);
    assert_eq!(
        study_keep(&repo, id, b"kiosk-9", &study).await.0,
        StatusCode::CONFLICT
    );
}

#[tokio::test]
async fn approving_by_generation_id_switches_every_device_and_can_be_redone_after_a_rollback() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    let g1 = repo.latest_gen(id);
    // 合わない登録 → 承認待ち (登録した端末だけ)
    let fresh = template_of_seeds(&[7, 7, 7, 8, 9, 10]);
    register_from(&repo, id, b"bp-1", &fresh).await;
    let g2 = repo.latest_gen(id);
    assert_eq!(g2.status, "pending");
    // 管理者でなければ承認できない・無い世代・承認済みの世代は 409
    assert_eq!(
        gen_post(&repo, None, g2.id, "approve", Value::Null).await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        error_of(gen_post(&repo, Some("admin"), Uuid::new_v4(), "approve", Value::Null).await),
        (StatusCode::CONFLICT, json!("approve_conflict"))
    );
    assert_eq!(
        gen_post(&repo, Some("admin"), g1.id, "approve", Value::Null)
            .await
            .0,
        StatusCode::CONFLICT
    );
    approve_gen(&repo, g2.id).await;
    let g = repo.latest_gen(id);
    assert_eq!(
        (g.status.as_str(), g.approval_kind.as_deref()),
        ("approved", Some("admin"))
    );
    // 承認では版を変えない (登録した端末が書き直さない)
    assert_eq!(g.content_version, g2.content_version);
    // 端末ごとに配る: 登録した端末 (bp-1) と、世代を持たない端末は新しい世代。世代 1 を登録した端末 (kiosk-1) は世代 1 のまま
    for (device, generation) in [(&b"bp-1"[..], 2), (b"kiosk-1", 1), (b"kiosk-9", 2)] {
        let (_, v) = get_modules_as(&repo, device).await;
        assert_eq!(item_of(&v, id)["generation"], generation, "{device:?}");
    }
    // 1 つ前に戻す: 最新の承認済み (2) を取り消し (rollback)、1 を配る
    let uri = format!("/vein/templates/{id}/rollback");
    assert_eq!(
        call(&repo, "POST", &uri, Value::Null).await.0,
        StatusCode::FORBIDDEN
    );
    let (status, v) = call_as(&repo, Some("admin"), "POST", &uri, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (&v["revoked_generation"], &v["serving_generation"]),
        (&json!(2), &json!(1))
    );
    let g2 = repo.gens_of(id).remove(1);
    assert_eq!(
        (g2.status.as_str(), g2.revoke_reason.as_deref()),
        ("revoked", Some("rollback"))
    );
    for device in [&b"bp-1"[..], b"kiosk-1"] {
        let (_, v) = get_modules_query(&repo, device, "generations=1").await;
        assert_eq!(item_of(&v, id)["generation"], 1);
    }
    // 戻す先が無いときは 409
    let (status, v) = call_as(&repo, Some("admin"), "POST", &uri, Value::Null).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::CONFLICT, &json!("no_previous_generation"))
    );
    // 取り消した世代は承認し直せる (戻したことを取り消す)
    approve_gen(&repo, g2.id).await;
    let (_, v) = get_modules_as(&repo, b"bp-1").await;
    assert_eq!(item_of(&v, id)["generation"], 2);
    let again = repo.gens_of(id).remove(1);
    assert_eq!((again.revoked_at, again.revoke_reason), (None, None));
    // DB エラー
    repo.fail_gen
        .lock()
        .unwrap()
        .push("generations_of_employee");
    let (status, _) = call_as(&repo, Some("admin"), "POST", &uri, Value::Null).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    repo.fail_gen.lock().unwrap().clear();
    repo.fail_gen.lock().unwrap().push("revoke_generation");
    let (status, _) = call_as(&repo, Some("admin"), "POST", &uri, Value::Null).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    repo.fail_gen.lock().unwrap().clear();
    repo.fail_gen.lock().unwrap().push("approve_generation");
    let (status, _) = gen_post(&repo, Some("admin"), g1.id, "approve", Value::Null).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn approving_a_generation_by_a_manager_checks_the_approver() {
    let repo = Arc::new(FakeRepo::default());
    let manager = approved_manager(&repo, "運行管理者").await;
    let target = repo.add_employee("山田");
    pending_module(&repo, target).await;
    let g = repo.latest_gen(target);
    let post = |approver: Uuid| {
        let repo = repo.clone();
        async move {
            let uri = format!("/vein/generations/{}/approve-by-employee", g.id);
            call(
                &repo,
                "POST",
                &uri,
                json!({ "approver_employee_id": approver }),
            )
            .await
        }
    };
    // 無い世代 (404)・自己承認・運行管理者でない・自分の記録が承認済みでない
    let (status, _) = call(
        &repo,
        "POST",
        &format!("/vein/generations/{}/approve-by-employee", Uuid::new_v4()),
        json!({ "approver_employee_id": manager }),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(
        error_of(post(target).await),
        (StatusCode::FORBIDDEN, json!("self_approval"))
    );
    let driver = approved_module(&repo, "乗務員", &record(8), None);
    assert_eq!(
        error_of(post(driver).await),
        (StatusCode::FORBIDDEN, json!("approver_not_manager"))
    );
    let waiting = repo.add_employee("待ち");
    repo.managers.lock().unwrap().push(waiting);
    assert_eq!(
        error_of(post(waiting).await),
        (StatusCode::FORBIDDEN, json!("approver_not_enrolled"))
    );
    assert_eq!(post(manager).await.0, StatusCode::NO_CONTENT);
    assert_eq!(
        repo.latest_gen(target).approval_kind.as_deref(),
        Some("manager")
    );
    assert_eq!(repo.approved_by_employee.lock().unwrap().len(), 1);
    // もう承認済み
    assert_eq!(
        error_of(post(manager).await),
        (StatusCode::CONFLICT, json!("approve_conflict"))
    );
    // DB エラー
    repo.fail_gen.lock().unwrap().push("generation_by_id");
    assert_eq!(post(manager).await.0, StatusCode::INTERNAL_SERVER_ERROR);
    repo.fail_gen.lock().unwrap().clear();
    repo.fail_gen.lock().unwrap().push("approve_generation");
    assert_eq!(post(manager).await.0, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn revoking_a_generation_keeps_the_last_approved_one_unless_told_to() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    let g1 = repo.latest_gen(id);
    // 最後の承認済みは取り消せない (全端末がその人の枠を消すため)
    assert_eq!(
        gen_post(&repo, None, g1.id, "revoke", json!({})).await.0,
        StatusCode::FORBIDDEN
    );
    let (status, v) = gen_post(&repo, Some("admin"), g1.id, "revoke", json!({})).await;
    assert_eq!(
        (status, &v["error"]),
        (
            StatusCode::CONFLICT,
            &json!("would_leave_no_approved_generation")
        )
    );
    assert_eq!(repo.latest_gen(id).status, "approved");
    // 無い世代は 404
    assert_eq!(
        error_of(gen_post(&repo, Some("admin"), Uuid::new_v4(), "revoke", json!({})).await),
        (StatusCode::NOT_FOUND, json!("generation_not_found"))
    );
    // 承認待ちは取り消せる。承認済みも、もう 1 つあれば取り消せて、前の世代が配られる
    register_from(&repo, id, b"bp-1", &template_of_seeds(&[7, 7, 7, 8, 9, 10])).await;
    let pending = repo.latest_gen(id);
    assert_eq!(
        gen_post(&repo, Some("admin"), pending.id, "revoke", json!({}))
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(repo.latest_gen(id).revoke_reason.as_deref(), Some("manual"));
    // もう取り消してある
    assert_eq!(
        gen_post(&repo, Some("admin"), pending.id, "revoke", json!({}))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    add_device_record(
        &repo,
        id,
        "kiosk-2",
        &template_of_seeds(&[7, 7, 7, 7]),
        5000,
    );
    let g3 = repo.latest_gen(id);
    assert_eq!(
        gen_post(
            &repo,
            Some("admin"),
            g3.id,
            "revoke",
            json!({ "allow_empty": false })
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    let (_, v) = get_modules_as(&repo, b"kiosk-9").await;
    assert_eq!(item_of(&v, id)["generation"], 1);
    // allow_empty なら最後の 1 つも取り消せる: その人は一覧から消える
    assert_eq!(
        gen_post(
            &repo,
            Some("admin"),
            g1.id,
            "revoke",
            json!({ "allow_empty": true })
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    let (_, v) = get_modules_as(&repo, b"kiosk-9").await;
    assert_eq!(v["templates"], json!([]));
    // DB エラー
    repo.fail_gen.lock().unwrap().push("revoke_generation");
    assert_eq!(
        gen_post(&repo, Some("admin"), g1.id, "revoke", json!({}))
            .await
            .0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

#[tokio::test]
async fn generations_are_listed_newest_first_with_note_counts_for_admins_only() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    register_from(&repo, id, b"bp-1", &template_of_seeds(&[7, 7, 7, 8, 9, 10])).await;
    let (g1, g2) = (repo.gens_of(id).remove(0), repo.latest_gen(id));
    assert_eq!(
        call(
            &repo,
            "GET",
            &format!("/vein/templates/{id}/generations"),
            Value::Null
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    // 備考を 2 件書き、1 件取り下げる
    let uri = format!("/vein/generations/{}/notes", g1.id);
    for text in ["中指は写らないので薬指", "光が通りにくい指"] {
        let (status, _) =
            call_as(&repo, Some("admin"), "POST", &uri, json!({ "body": text })).await;
        assert_eq!(status, StatusCode::OK);
    }
    let notes = repo.notes.lock().unwrap().clone();
    let retract = format!("/vein/generation-notes/{}/retract", notes[0].id);
    assert_eq!(
        call_as(&repo, Some("admin"), "POST", &retract, Value::Null)
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    let (status, v) = generations_of(&repo, id).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let list = v["generations"].as_array().unwrap();
    assert_eq!(list.len(), 2);
    // 新しい順。配っているのは承認済みの 1 (2 は承認待ちで、登録した端末だけが使う)
    assert_eq!(
        (
            &list[0]["generation"],
            &list[0]["status"],
            &list[0]["serving"]
        ),
        (&json!(2), &json!("pending"), &json!(false))
    );
    assert_eq!(
        (
            &list[1]["generation"],
            &list[1]["status"],
            &list[1]["serving"]
        ),
        (&json!(1), &json!("approved"), &json!(true))
    );
    assert_eq!(list[1]["note_count"], 1);
    assert_eq!(list[0]["note_count"], 0);
    assert_eq!(list[0]["id"], g2.id.to_string());
    assert_eq!(list[0]["registered_device_id"], "bp-1");
    assert_eq!(list[1]["served_count"], 3);
    assert_eq!(
        list[1]["record_hash"],
        crate::routes::record_hash(&g1.record)
    );
    assert_eq!(list[1]["trim"], Value::Null);
    // 記録そのものは返さない
    assert!(!v.to_string().contains(&g1.record));
    // DB エラー
    for method in ["generations_of_employee", "generation_note_counts"] {
        repo.fail_gen.lock().unwrap().push(method);
        assert_eq!(
            generations_of(&repo, id).await.0,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{method}"
        );
        repo.fail_gen.lock().unwrap().clear();
    }
}

/// 管理者として `POST /vein/generations/{id}/trim`。
async fn gen_trim(repo: &Arc<FakeRepo>, generation_id: Uuid, remove: Value) -> (StatusCode, Value) {
    let body = json!({ "removed_indexes": remove });
    gen_post(repo, Some("admin"), generation_id, "trim", body).await
}

#[tokio::test]
async fn trimming_a_generation_serves_the_rest_to_every_device_and_can_be_reverted() {
    let repo = Arc::new(FakeRepo::default());
    let (b_record, _) = mixed_b_and_a();
    let b = approved_module(&repo, "鈴木", &b_record, Some("kiosk-1"));
    let g = repo.latest_gen(b);
    // 管理者だけ。無い世代・読めない記録・外す位置・上限
    assert_eq!(
        gen_post(&repo, None, g.id, "trim", json!({ "removed_indexes": [2] }))
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        error_of(gen_trim(&repo, Uuid::new_v4(), json!([2])).await),
        (StatusCode::NOT_FOUND, json!("generation_not_found"))
    );
    assert_eq!(
        error_of(gen_trim(&repo, g.id, json!([])).await),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!("invalid_remove_indexes")
        )
    );
    assert_eq!(
        error_of(gen_trim(&repo, g.id, json!([9])).await),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!("invalid_remove_indexes")
        )
    );
    assert_eq!(
        error_of(gen_trim(&repo, g.id, json!([0, 1, 2])).await),
        (StatusCode::UNPROCESSABLE_ENTITY, json!("too_many_removed"))
    );
    assert_eq!(
        error_of(gen_trim(&repo, g.id, json!([0, 1, 2, 3, 4, 5])).await),
        (StatusCode::BAD_REQUEST, json!("cannot_remove_all"))
    );
    let short = approved_module(&repo, "短い", &template_of_seeds(&[1, 1, 1, 1, 1]), None);
    let short_gen = repo.latest_gen(short);
    assert_eq!(
        error_of(gen_trim(&repo, short_gen.id, json!([0, 1])).await),
        (StatusCode::UNPROCESSABLE_ENTITY, json!("too_few_remaining"))
    );
    let broken = approved_module(&repo, "壊れた", "AAEC", None);
    assert_eq!(
        error_of(gen_trim(&repo, repo.latest_gen(broken).id, json!([0])).await),
        (StatusCode::UNPROCESSABLE_ENTITY, json!("unreadable_record"))
    );
    assert!(repo.latest_gen(b).trim.is_none());

    // 位置 2 (A の指) を外す: 世代の版が進み、全端末が抜いた記録 (印つき) を配られる
    let (status, v) = gen_trim(&repo, g.id, json!([2, 2])).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (&v["generation"], &v["trim"]["removed_indexes"]),
        (&json!(1), &json!([2]))
    );
    let after = repo.latest_gen(b);
    assert_eq!(after.record, b_record);
    assert_ne!(after.content_version, g.content_version);
    let trim = after.trim.clone().unwrap();
    assert_eq!(count_of(&trim.trimmed_record), 5);
    for device in [&b"kiosk-1"[..], b"kiosk-2"] {
        let (_, v) = get_modules_as(&repo, device).await;
        let item = item_of(&v, b);
        assert_eq!(item["record"], trim.trimmed_record);
        assert_eq!(item["record_kind"], "trimmed");
        assert_eq!(item["updated_at"], json!(after.content_version));
        assert_eq!(
            v["trimmed_employee_ids"],
            json!([b,]).as_array().map(|a| json!(a)).unwrap()
        );
        let (_, one) = get_modules_query(&repo, device, &format!("employee_id={b}")).await;
        assert_eq!(one["trimmed"], true);
    }
    // 付け直すと前の印は戻る (効いているのは 1 つ)
    let (status, _) = gen_trim(&repo, g.id, json!([2, 0])).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(repo.latest_gen(b).trim.unwrap().removed_indexes, vec![0, 2]);
    // 印の一覧 (古い口)
    let (status, v) = call_as(
        &repo,
        Some("admin"),
        "GET",
        "/vein/record-trims",
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let trims = v["trims"].as_array().unwrap();
    assert_eq!(trims.len(), 1);
    assert_eq!(
        (
            &trims[0]["employee_id"],
            &trims[0]["name"],
            &trims[0]["generation"],
            &trims[0]["device_id"],
            &trims[0]["removed_indexes"]
        ),
        (
            &json!(b),
            &json!("鈴木"),
            &json!(1),
            &json!("kiosk-1"),
            &json!([0, 2])
        )
    );
    assert!(!v
        .to_string()
        .contains(&repo.latest_gen(b).trim.unwrap().trimmed_record));
    assert_eq!(
        call(&repo, "GET", "/vein/record-trims", Value::Null)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    // 戻す: 印が無ければ 404、あれば 204 で版がまた進み、元の記録に戻る
    let before_revert = repo.latest_gen(b).content_version;
    assert_eq!(
        gen_post(&repo, None, g.id, "trim/revert", Value::Null)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        gen_post(&repo, Some("admin"), g.id, "trim/revert", Value::Null)
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    assert_ne!(repo.latest_gen(b).content_version, before_revert);
    assert_eq!(
        error_of(gen_post(&repo, Some("admin"), g.id, "trim/revert", Value::Null).await),
        (StatusCode::NOT_FOUND, json!("trim_not_found"))
    );
    assert_eq!(
        error_of(
            gen_post(
                &repo,
                Some("admin"),
                Uuid::new_v4(),
                "trim/revert",
                Value::Null
            )
            .await
        ),
        (StatusCode::NOT_FOUND, json!("generation_not_found"))
    );
    let (_, v) = get_modules_as(&repo, b"kiosk-2").await;
    assert_eq!(item_of(&v, b)["record"], b_record);
    assert!(item_of(&v, b).get("record_kind").is_none());
    // 取り消した世代には印を付けられない
    add_device_record(
        &repo,
        b,
        "kiosk-2",
        &template_of_seeds(&[99, 99, 99, 99, 99, 99]),
        5000,
    );
    assert_eq!(
        gen_post(&repo, Some("admin"), g.id, "revoke", json!({}))
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        error_of(gen_trim(&repo, g.id, json!([2])).await),
        (StatusCode::NOT_FOUND, json!("generation_not_found"))
    );
    // DB エラー (印を付ける・戻す・一覧)
    let g2 = repo.latest_gen(b);
    for method in ["set_generation_trim", "generation_by_id"] {
        repo.fail_gen.lock().unwrap().push(method);
        assert_eq!(
            gen_trim(&repo, g2.id, json!([0])).await.0,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{method}"
        );
        repo.fail_gen.lock().unwrap().clear();
    }
    assert_eq!(gen_trim(&repo, g2.id, json!([0])).await.0, StatusCode::OK);
    repo.fail_gen.lock().unwrap().push("revert_generation_trim");
    assert_eq!(
        gen_post(&repo, Some("admin"), g2.id, "trim/revert", Value::Null)
            .await
            .0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    repo.fail_gen.lock().unwrap().clear();
    repo.fail_gen.lock().unwrap().push("list_generation_trims");
    assert_eq!(
        call_as(
            &repo,
            Some("admin"),
            "GET",
            "/vein/record-trims",
            Value::Null
        )
        .await
        .0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

#[tokio::test]
async fn the_old_trim_paths_are_pointed_at_generations() {
    let repo = Arc::new(FakeRepo::default());
    let (b_record, a_record) = mixed_b_and_a();
    let b = approved_module(&repo, "鈴木", &b_record, Some("kiosk-1"));
    let a = approved_module(&repo, "山田", &a_record, Some("kiosk-1"));
    // 管理者だけ
    assert_eq!(
        candidates(&repo, &format!("employee_id={b}&device_id=kiosk-1"))
            .await
            .0,
        StatusCode::OK
    );
    let (status, _) = call(
        &repo,
        "GET",
        &format!("/vein/record-trims/candidates?employee_id={b}&device_id=kiosk-1"),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // 候補: 本ごとの点数。A の記録を相手にすると、位置 2 が A の指に近い
    let (status, v) = candidates(
        &repo,
        &format!("employee_id={b}&device_id=kiosk-1&partner_id={a}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (&v["partner_source"], &v["record_kind"], &v["generation"]),
        (&json!("record"), &json!("generation"), &json!(1))
    );
    assert_eq!(v["templates"].as_array().unwrap().len(), 6);
    assert_eq!(v["active_trim"], Value::Null);
    // 相手を付けなければ自分の本どうしだけ
    let (_, v) = candidates(&repo, &format!("employee_id={b}&device_id=kiosk-1")).await;
    assert_eq!(v["partner_source"], Value::Null);
    // 相手の記録が無ければ、重複の通知で撮った 1 本・無ければ null
    let nobody = repo.add_employee("新人");
    let (_, v) = candidates(
        &repo,
        &format!("employee_id={b}&device_id=kiosk-1&partner_id={nobody}"),
    )
    .await;
    assert_eq!(v["partner_source"], Value::Null);
    repo.captures
        .lock()
        .unwrap()
        .push(((nobody, b, "kiosk-1".into()), a_record.clone()));
    let (_, v) = candidates(
        &repo,
        &format!("employee_id={b}&device_id=kiosk-1&partner_id={nobody}"),
    )
    .await;
    assert_eq!(v["partner_source"], "capture");
    // 入力の検査・無い世代・DB エラー
    assert_eq!(
        error_of(candidates(&repo, &format!("employee_id={b}&device_id=a%20b")).await),
        (StatusCode::UNPROCESSABLE_ENTITY, json!("invalid_device_id"))
    );
    assert_eq!(
        error_of(
            candidates(
                &repo,
                &format!("employee_id={b}&device_id=kiosk-1&partner_id={b}")
            )
            .await
        ),
        (StatusCode::BAD_REQUEST, json!("same_employee"))
    );
    assert_eq!(
        error_of(candidates(&repo, &format!("employee_id={nobody}&device_id=kiosk-1")).await),
        (StatusCode::NOT_FOUND, json!("no_approved_module_record"))
    );
    let broken = approved_module(&repo, "壊れた", "AAEC", None);
    assert_eq!(
        error_of(candidates(&repo, &format!("employee_id={broken}&device_id=kiosk-1")).await),
        (StatusCode::UNPROCESSABLE_ENTITY, json!("unreadable_record"))
    );
    repo.fail_gen.lock().unwrap().push("approved_generations");
    assert_eq!(
        candidates(
            &repo,
            &format!("employee_id={b}&device_id=kiosk-1&partner_id={a}")
        )
        .await
        .0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    repo.fail_gen.lock().unwrap().clear();
    repo.fail_exclusion_methods
        .lock()
        .unwrap()
        .push("enrolling_capture");
    // enrolling_capture は repo の別の口 (fake は fail_exclusion_methods で落とす)
    let (status, _) = candidates(
        &repo,
        &format!("employee_id={b}&device_id=kiosk-1&partner_id={nobody}"),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    repo.fail_exclusion_methods.lock().unwrap().clear();

    // 本を抜く: その端末へ配っている世代に印が付く (全端末に効く)。A の指 (位置 2) を外す
    assert_eq!(
        error_of(trim(&repo, b, "a b", json!([2])).await),
        (StatusCode::UNPROCESSABLE_ENTITY, json!("invalid_device_id"))
    );
    assert_eq!(
        error_of(trim(&repo, nobody, "kiosk-1", json!([2])).await),
        (StatusCode::NOT_FOUND, json!("no_approved_module_record"))
    );
    let (status, v) = trim(&repo, b, "alarm-0123abcd", json!([2])).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (
            &v["employee_id"],
            &v["device_id"],
            &v["generation"],
            &v["removed_indexes"]
        ),
        (&json!(b), &json!("alarm:0123abcd"), &json!(1), &json!([2]))
    );
    let trim_id = v["id"].as_str().unwrap().to_owned();
    let (_, listed) = get_modules_as(&repo, b"kiosk-9").await;
    assert_eq!(listed["trimmed_employee_ids"], json!([b]));
    // 候補には効いている印が出る
    let (_, v) = candidates(&repo, &format!("employee_id={b}&device_id=kiosk-1")).await;
    assert_eq!(v["active_trim"]["removed_indexes"], json!([2]));
    // 戻す (古い口): 無い印は 404
    let uri = format!("/vein/record-trims/{trim_id}/revert");
    assert_eq!(
        call(&repo, "POST", &uri, Value::Null).await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call_as(&repo, Some("admin"), "POST", &uri, Value::Null)
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        error_of(call_as(&repo, Some("admin"), "POST", &uri, Value::Null).await),
        (StatusCode::NOT_FOUND, json!("record_trim_not_found"))
    );

    // 基の記録の口 (承認済みの一番新しい世代)
    let base_uri = format!("/vein/templates/{b}/base-trim");
    assert_eq!(
        call(&repo, "GET", &base_uri, Value::Null).await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(&repo, "POST", &format!("{base_uri}/revert"), Value::Null)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    let (status, v) = base_candidates(&repo, b, &format!("partner_id={a}")).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["base_trim"], Value::Null);
    assert_eq!(
        error_of(base_candidates(&repo, b, &format!("partner_id={b}")).await),
        (StatusCode::BAD_REQUEST, json!("same_employee"))
    );
    assert_eq!(
        error_of(base_candidates(&repo, nobody, "").await),
        (StatusCode::NOT_FOUND, json!("no_approved_module_record"))
    );
    assert_eq!(
        error_of(base_revert(&repo, nobody).await),
        (StatusCode::NOT_FOUND, json!("no_approved_module_record"))
    );
    assert_eq!(
        error_of(base_revert(&repo, b).await),
        (StatusCode::NOT_FOUND, json!("base_trim_not_found"))
    );
    let (status, v) = base_trim(&repo, b, json!([2])).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (&v["removed_indexes"], &v["generation"]),
        (&json!([2]), &json!(1))
    );
    assert!(v["base_trimmed_at"].is_string() && v["updated_at"].is_string());
    let (_, v) = base_candidates(&repo, b, "").await;
    assert_eq!(v["base_trim"]["removed_indexes"], json!([2]));
    assert_eq!(
        error_of(base_trim(&repo, b, json!([0, 1, 2])).await),
        (StatusCode::UNPROCESSABLE_ENTITY, json!("too_many_removed"))
    );
    assert_eq!(base_revert(&repo, b).await.0, StatusCode::NO_CONTENT);
    assert!(repo.latest_gen(b).trim.is_none());
    assert_eq!(
        call_as(
            &repo,
            Some("admin"),
            "POST",
            &base_uri,
            json!({ "removed_indexes": [2] })
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        call(&repo, "POST", &base_uri, json!({ "removed_indexes": [2] }))
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    repo.fail_gen.lock().unwrap().push("servable_generations");
    assert_eq!(
        base_candidates(&repo, b, "").await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

#[tokio::test]
async fn served_devices_shows_the_generation_each_device_gets_and_whether_it_synced() {
    let repo = Arc::new(FakeRepo::default());
    // 管理者だけ・形の悪い端末・世代が 1 つも無い人
    let nobody = repo.add_employee("未登録");
    assert_eq!(
        call(
            &repo,
            "GET",
            &format!("/vein/templates/{nobody}/served-devices"),
            Value::Null
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        error_of(served(&repo, nobody, "").await),
        (StatusCode::NOT_FOUND, json!("no_approved_module_record"))
    );
    let (b_record, _) = mixed_b_and_a();
    let id = approved_module(&repo, "鈴木", &b_record, Some("kiosk-1"));
    assert_eq!(
        error_of(served(&repo, id, "device_ids=a%20b").await),
        (StatusCode::UNPROCESSABLE_ENTITY, json!("invalid_device_id"))
    );
    let g1 = repo.latest_gen(id);

    // 登録した端末だけが使う承認待ちの世代 2。端末を一時的に外す・報告のある端末
    register_from(&repo, id, b"bp-1", &template_of_seeds(&[7, 7, 7, 8, 9, 10])).await;
    let body = json!({ "employee_id": id, "device_id": "kiosk-2" });
    assert_eq!(
        call_as(
            &repo,
            Some("admin"),
            "POST",
            "/vein/device-exclusions",
            body
        )
        .await
        .0,
        StatusCode::OK
    );
    let h1 = crate::routes::record_hash(&g1.record);
    assert_eq!(
        post_sync(
            &repo,
            Some(b"kiosk-1"),
            sync_body(id, &h1, g1.content_version)
        )
        .await
        .0,
        StatusCode::CREATED
    );
    assert_eq!(
        post_sync(
            &repo,
            Some(b"kiosk-3"),
            sync_body(id, "ffffffffffff", ts(1))
        )
        .await
        .0,
        StatusCode::CREATED
    );
    // 一覧に無い端末 (alarm-形はコロン形にそろう) も device_ids で足せる
    let (status, v) = served(&repo, id, "device_ids=kiosk-9,,alarm-0123abcd").await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["base"]["generation"], 1);
    assert_eq!(v["base"]["record_hash"], h1);
    assert_eq!(v["base"]["base_trim"], Value::Null);
    let waiting = v["pending"].as_array().unwrap();
    assert_eq!(waiting.len(), 1);
    assert_eq!(
        (
            &waiting[0]["generation"],
            &waiting[0]["registered_device_id"],
            &waiting[0]["newer_than_serving"]
        ),
        (&json!(2), &json!("bp-1"), &json!(true))
    );
    let kiosk1 = device_of(&v, "kiosk-1");
    assert_eq!(
        (
            &kiosk1["record_kind"],
            &kiosk1["generation"],
            &kiosk1["generation_state"],
            &kiosk1["sync"]["state"]
        ),
        (
            &json!("base"),
            &json!(1),
            &json!("approved"),
            &json!("synced")
        )
    );
    assert_eq!(kiosk1["record_count"], 6);
    assert_eq!(kiosk1["record_hash"], h1);
    let bp1 = device_of(&v, "bp-1");
    assert_eq!(
        (
            &bp1["record_kind"],
            &bp1["generation"],
            &bp1["generation_state"],
            &bp1["sync"]["state"]
        ),
        (
            &json!("own"),
            &json!(2),
            &json!("pending_own"),
            &json!("none")
        )
    );
    assert_eq!(device_of(&v, "kiosk-2")["record_kind"], "excluded");
    assert_eq!(device_of(&v, "kiosk-2")["generation"], Value::Null);
    assert_eq!(device_of(&v, "kiosk-3")["sync"]["state"], "stale");
    assert_eq!(device_of(&v, "kiosk-9")["generation"], 1);
    assert_eq!(device_of(&v, "alarm:0123abcd")["generation"], 1);
    // 印が効いていれば trimmed と外した位置
    assert_eq!(gen_trim(&repo, g1.id, json!([2])).await.0, StatusCode::OK);
    let (_, v) = served(&repo, id, "").await;
    assert_eq!(v["base"]["base_trim"]["removed_indexes"], json!([2]));
    let kiosk1 = device_of(&v, "kiosk-1");
    assert_eq!(
        (
            &kiosk1["record_kind"],
            &kiosk1["removed_indexes"],
            &kiosk1["record_count"]
        ),
        (&json!("trimmed"), &json!([2]), &json!(5))
    );
    assert_eq!(kiosk1["sync"]["state"], "stale");
    // 承認済みの世代が 1 つも無く、承認待ちだけの人: 登録した端末にだけ配る
    let alone = repo.add_employee("新人");
    register_from(&repo, alone, b"bp-5", &record(8)).await;
    let (status, v) = served(&repo, alone, "device_ids=kiosk-9").await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["base"], Value::Null);
    assert_eq!(device_of(&v, "bp-5")["generation"], 1);
    assert_eq!(device_of(&v, "kiosk-9")["record_kind"], "none");
    assert_eq!(device_of(&v, "bp-5")["record_count"], Value::Null);
    // DB エラー
    for method in ["servable_generations"] {
        repo.fail_gen.lock().unwrap().push(method);
        assert_eq!(
            served(&repo, id, "").await.0,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{method}"
        );
        repo.fail_gen.lock().unwrap().clear();
    }
    for method in ["list_device_exclusions", "sync_reports_of_employee"] {
        repo.fail_exclusion_methods.lock().unwrap().push(method);
        assert_eq!(
            served(&repo, id, "").await.0,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{method}"
        );
        repo.fail_exclusion_methods.lock().unwrap().clear();
    }
}

/// 管理者として世代 `generation_id` に備考を書く。
async fn add_note(repo: &Arc<FakeRepo>, generation_id: Uuid, body: Value) -> (StatusCode, Value) {
    let uri = format!("/vein/generations/{generation_id}/notes");
    call_as(repo, Some("admin"), "POST", &uri, body).await
}

#[tokio::test]
async fn notes_are_written_only_by_admins_searched_and_retracted_never_deleted() {
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    let other = approved_module(&repo, "鈴木", &record(8), None);
    let (g1, g_other) = (repo.latest_gen(id), repo.latest_gen(other));
    let uri = format!("/vein/generations/{}/notes", g1.id);
    // 管理者だけ (端末の鍵では書けない・読めない)
    assert_eq!(
        call(&repo, "POST", &uri, json!({ "body": "x" })).await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(&repo, "GET", &uri, Value::Null).await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(&repo, "GET", "/vein/generation-notes", Value::Null)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    let retract_uri = format!("/vein/generation-notes/{}/retract", Uuid::new_v4());
    assert_eq!(
        call(&repo, "POST", &retract_uri, Value::Null).await.0,
        StatusCode::FORBIDDEN
    );
    // 入力の検査: 空・長すぎる本文・タグの数と長さ・空のタグ
    let bad = [
        json!({ "body": "   " }),
        json!({ "body": "あ".repeat(1001) }),
        json!({ "body": "x", "tags": (0..11).map(|n| format!("t{n}")).collect::<Vec<_>>() }),
        json!({ "body": "x", "tags": ["あ".repeat(33)] }),
        json!({ "body": "x", "tags": [" "] }),
    ];
    for body in bad {
        assert_eq!(
            error_of(add_note(&repo, g1.id, body).await),
            (StatusCode::UNPROCESSABLE_ENTITY, json!("invalid_note"))
        );
    }
    assert!(repo.notes.lock().unwrap().is_empty());
    assert_eq!(
        error_of(add_note(&repo, Uuid::new_v4(), json!({ "body": "x" })).await),
        (StatusCode::NOT_FOUND, json!("generation_not_found"))
    );
    // 書く: 前後の空白は除く。書いた人はログインした管理者
    let (status, v) = add_note(
        &repo,
        g1.id,
        json!({ "body": " 中指は写らないので薬指で登録 ", "tags": ["指", " 光 "] }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (
            &v["body"],
            &v["tags"],
            &v["author_user_id"],
            &v["generation"],
            &v["retracted_at"]
        ),
        (
            &json!("中指は写らないので薬指で登録"),
            &json!(["指", "光"]),
            &json!(ADMIN_ID),
            &json!(1),
            &Value::Null
        )
    );
    let first = v["id"].as_str().unwrap().to_owned();
    add_note(
        &repo,
        g1.id,
        json!({ "body": "16:46 は 0A で 3 回止まった" }),
    )
    .await;
    add_note(
        &repo,
        g_other.id,
        json!({ "body": "光が通りにくい指", "tags": ["光"] }),
    )
    .await;
    // 一覧 (世代ごと。古い順)
    let (status, v) = call_as(&repo, Some("admin"), "GET", &uri, Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    let bodies: Vec<&str> = v["notes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["body"].as_str().unwrap())
        .collect();
    assert_eq!(
        bodies,
        [
            "中指は写らないので薬指で登録",
            "16:46 は 0A で 3 回止まった"
        ]
    );
    // 検索: 本文の部分一致・タグ・乗務員・件数 (新しい順)
    let search = |q: &str| {
        let repo = repo.clone();
        let uri = format!("/vein/generation-notes?{q}");
        async move {
            call_as(&repo, Some("admin"), "GET", &uri, Value::Null)
                .await
                .1
        }
    };
    assert_eq!(search("").await["notes"].as_array().unwrap().len(), 3);
    assert_eq!(
        search("query=0A").await["notes"].as_array().unwrap().len(),
        1
    );
    assert_eq!(search("tag=光").await["notes"].as_array().unwrap().len(), 2);
    assert_eq!(
        search(&format!("employee_id={other}")).await["notes"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        search("query=&tag=%20").await["notes"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    let limited = search("limit=1").await;
    assert_eq!(limited["notes"].as_array().unwrap().len(), 1);
    assert_eq!(limited["notes"][0]["body"], "光が通りにくい指");
    assert_eq!(
        search("limit=0").await["notes"].as_array().unwrap().len(),
        1
    );
    // 取り下げ: 消さず、取り下げた印と人が付く。検索からは外れ、世代の一覧には残る。2 回目は 404
    let retract = format!("/vein/generation-notes/{first}/retract");
    assert_eq!(
        call_as(&repo, Some("admin"), "POST", &retract, Value::Null)
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        error_of(call_as(&repo, Some("admin"), "POST", &retract, Value::Null).await),
        (StatusCode::NOT_FOUND, json!("note_not_found"))
    );
    assert_eq!(search("").await["notes"].as_array().unwrap().len(), 2);
    let (_, v) = call_as(&repo, Some("admin"), "GET", &uri, Value::Null).await;
    assert_eq!(v["notes"].as_array().unwrap().len(), 2);
    assert!(v["notes"][0]["retracted_at"].is_string());
    assert_eq!(v["notes"][0]["retracted_by_user_id"], json!(ADMIN_ID));
    // 乗務員の登録を消すと、世代も備考も消える
    assert_eq!(
        call_as(
            &repo,
            Some("admin"),
            "DELETE",
            &format!("/vein/templates/{id}"),
            Value::Null
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    assert!(repo.gens_of(id).is_empty());
    assert_eq!(repo.notes.lock().unwrap().len(), 1);
    // DB エラー
    for (method, status) in [(
        "add_generation_note",
        add_note(&repo, g_other.id, json!({ "body": "x" })).await.0,
    )] {
        let _ = (method, status);
    }
    for method in [
        "add_generation_note",
        "generation_notes",
        "search_generation_notes",
        "retract_generation_note",
    ] {
        repo.fail_gen.lock().unwrap().push(method);
        let uri_other = format!("/vein/generations/{}/notes", g_other.id);
        let status = match method {
            "add_generation_note" => add_note(&repo, g_other.id, json!({ "body": "x" })).await.0,
            "generation_notes" => {
                call_as(&repo, Some("admin"), "GET", &uri_other, Value::Null)
                    .await
                    .0
            }
            "search_generation_notes" => {
                call_as(
                    &repo,
                    Some("admin"),
                    "GET",
                    "/vein/generation-notes",
                    Value::Null,
                )
                .await
                .0
            }
            _ => {
                call_as(&repo, Some("admin"), "POST", &retract, Value::Null)
                    .await
                    .0
            }
        };
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{method}");
        repo.fail_gen.lock().unwrap().clear();
    }
}

#[tokio::test]
async fn the_approval_lists_cover_generations_and_the_old_approve_route_picks_them_by_version() {
    let repo = Arc::new(FakeRepo::default());
    let id = approved_module(&repo, "山田", &template_of_seeds(&[7; 6]), Some("kiosk-1"));
    let g1 = repo.latest_gen(id);
    let (chara, chara_at) = enroll_pending(&repo, "chara", 3).await;
    register_from(&repo, id, b"bp-1", &template_of_seeds(&[7, 7, 7, 8, 9, 10])).await;
    let g2 = repo.latest_gen(id);
    let pending = call_as(
        &repo,
        Some("admin"),
        "GET",
        "/vein/templates/pending",
        Value::Null,
    )
    .await
    .1;
    let ids = |v: &Value| -> Vec<String> {
        v.as_array()
            .unwrap()
            .iter()
            .map(|i| i["employee_id"].as_str().unwrap().to_owned())
            .collect()
    };
    // 承認待ち: chara の行と、承認待ちの世代 (版 = その世代の版)
    assert_eq!(pending.as_array().unwrap().len(), 2, "{pending}");
    assert!(ids(&pending).contains(&chara.to_string()) && ids(&pending).contains(&id.to_string()));
    let item = pending
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["employee_id"] == id.to_string())
        .unwrap();
    assert_eq!(item["updated_at"], json!(g2.content_version));
    // 承認済み: 人ごとに配る世代 1 つ (印が効いていれば base_trim つき)
    assert_eq!(gen_trim(&repo, g1.id, json!([0])).await.0, StatusCode::OK);
    let approved = call_as(
        &repo,
        Some("admin"),
        "GET",
        "/vein/templates/approved",
        Value::Null,
    )
    .await
    .1;
    assert_eq!(approved.as_array().unwrap().len(), 1, "{approved}");
    assert_eq!(approved[0]["base_trim"]["removed_indexes"], json!([0]));
    // 古い承認の口: 人と版・端末で承認待ちの世代を選ぶ。無ければ chara の行
    let uri = format!("/vein/templates/{id}/approve");
    let stale = json!({ "updated_at": g1.content_version });
    assert_eq!(
        call_as(&repo, Some("admin"), "POST", &uri, stale).await.0,
        StatusCode::CONFLICT
    );
    let ok = json!({ "updated_at": g2.content_version, "device_id": "bp-1" });
    assert_eq!(
        call_as(&repo, Some("admin"), "POST", &uri, ok).await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        approve(&repo, chara, &chara_at).await,
        StatusCode::NO_CONTENT
    );
    // DB エラー
    repo.fail_gen.lock().unwrap().push("approve_generation");
    let (status, _) = call_as(
        &repo,
        Some("admin"),
        "POST",
        &uri,
        json!({ "updated_at": g2.content_version }),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn module_list_reports_excluded_and_trimmed_people_and_the_approval_check_names_revoked_ones()
{
    let repo = Arc::new(FakeRepo::default());
    let id = enrolled_7(&repo);
    let other = approved_module(&repo, "鈴木", &template_of_seeds(&[9, 9, 9, 9, 9, 9]), None);
    let body = json!({ "employee_id": id, "device_id": "kiosk-2" });
    assert_eq!(
        call_as(
            &repo,
            Some("admin"),
            "POST",
            "/vein/device-exclusions",
            body
        )
        .await
        .0,
        StatusCode::OK
    );
    // 外している端末には配らない。employee_id を付けると excluded が付く
    let (_, v) = get_modules_as(&repo, b"kiosk-2").await;
    assert_eq!(v["excluded_employee_ids"], json!([id]));
    assert_eq!(v["templates"].as_array().unwrap().len(), 1);
    let (_, v) = get_modules_query(&repo, b"kiosk-2", &format!("employee_id={id}")).await;
    assert_eq!(
        (&v["excluded"], &v["trimmed"], &v["templates"]),
        (&json!(true), &json!(false), &json!([]))
    );
    let (_, v) = get_modules_query(&repo, b"kiosk-1", &format!("employee_id={other}")).await;
    assert_eq!(
        (&v["excluded"], v["templates"].as_array().unwrap().len()),
        (&json!(false), 1)
    );
    // 取り消した世代は点検に revoked と出る
    register_from(&repo, id, b"bp-1", &template_of_seeds(&[7, 7, 7, 8, 9, 10])).await;
    let waiting = repo.latest_gen(id);
    assert_eq!(
        gen_post(&repo, Some("admin"), waiting.id, "revoke", json!({}))
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    let (_, v) = as_developer(&repo, "GET", CHECK_URI, Value::Null).await;
    assert_eq!(v["records"][0]["status"], "revoked", "{v}");
    // db エラー
    repo.fail_gen.lock().unwrap().push("excluded_on_device");
    repo.fail_exclusion_methods
        .lock()
        .unwrap()
        .push("excluded_on_device");
    assert_eq!(
        get_modules_as(&repo, b"kiosk-1").await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    repo.fail_exclusion_methods.lock().unwrap().clear();
    repo.fail_gen.lock().unwrap().clear();
    repo.fail_gen.lock().unwrap().push("servable_generations");
    assert_eq!(
        get_modules_as(&repo, b"kiosk-1").await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

#[tokio::test]
async fn rejudge_uses_the_saved_record_even_when_the_person_has_no_generation_now() {
    let repo = Arc::new(FakeRepo::default());
    let ids = enrolled_seeds(&repo, &[7, 21]);
    post_shot(&repo, shot_body(ids[0], &chara_shot(7))).await;
    // 承認済みの世代が今は無い人 (取り消された) と、ほかの端末で登録した承認待ちだけの人は、配る記録に入らない
    repo.gens
        .lock()
        .unwrap()
        .retain(|g| g.employee_id != ids[0]);
    let waiting = repo.add_employee("待ち");
    add_gen(
        &repo,
        waiting,
        Some("other-device"),
        &template_of_seeds(&[5, 5, 5]),
        GEN_PENDING,
    );
    let (status, v) = as_developer(&repo, "POST", "/vein/auth-shots/rejudge", json!({})).await;
    assert_eq!((status, &v["judged"]), (StatusCode::OK, &json!(1)), "{v}");
    // 撮影したときの本人の記録 (保存してある) で判定するので、通る
    assert_eq!(judged_by(&repo, "self").result, "match");
    assert_eq!(judged_by(&repo, "top10").result, "match");
}

// ---- 育てる: 越えた件を本へ移して、承認済みの新しい世代にする ----

/// 乗務員を作り、古い世代 (種 `older`) の次に、配る世代 (種 `served`) を足す。
fn employee_with_older_and_served(repo: &FakeRepo, older: &[u64], served: &[u64]) -> Uuid {
    let id = repo.add_employee("山田");
    add_gen_at(
        repo,
        id,
        Some("kiosk-1"),
        &template_of_seeds(older),
        GEN_APPROVED,
        Some(APPROVAL_ADMIN),
        Some(50),
    );
    add_gen_at(
        repo,
        id,
        Some("kiosk-1"),
        &template_of_seeds(served),
        GEN_APPROVED,
        Some(APPROVAL_ADMIN),
        Some(100),
    );
    id
}

#[tokio::test]
async fn study_check_keep_grows_the_book_into_a_new_approved_generation() {
    let repo = Arc::new(FakeRepo::default());
    let id = employee_with_older_and_served(&repo, &[4, 5, 6], &[1, 2, 3]);
    approved_module(&repo, "鈴木", &template_of_seeds(&[8, 8, 8]), None);
    // 覚え: 本人 (4・5・4 の同じ件)・他の人だけ (8)・どちらでもない (9)
    let study =
        crate::refine::synthetic_study(&[1], &[Some(4), Some(5), Some(4), Some(8), Some(9)]);
    let (status, v) = study_keep(&repo, id, b"kiosk-9", &study).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    // 本は 3 件 → 2 件足して 5 件。判定なしで承認済み (grow・strict_line)。移した件の位置は同じ件も両方
    let grown = &v["grown"];
    let g = repo.latest_gen(id);
    assert_eq!(
        (
            g.generation,
            g.status.as_str(),
            g.origin.as_str(),
            g.approval_kind.as_deref(),
            g.entry_count
        ),
        (3, "approved", "grow", Some("strict_line"), 5)
    );
    assert_eq!(g.registered_device_id.as_deref(), Some("kiosk-9"));
    assert!(g.trim.is_none());
    assert_eq!(
        (
            &grown["generation"],
            &grown["generation_id"],
            &grown["updated_at"],
            &grown["record"],
            &grown["moved"]
        ),
        (
            &json!(3),
            &json!(g.id),
            &json!(g.content_version),
            &json!(g.record),
            &json!([0, 1, 2])
        )
    );
    assert_eq!(count_of(&g.record), 5);
    // 登録の履歴 (拠点カメラ用) には足さない。移した件は覚えにも履歴にも残さない
    assert!(repo.enroll_events.lock().unwrap().is_empty());
    assert_eq!((&v["kept"], &v["kept_study"]), (&json!(0), &Value::Null));
    assert!(repo.history.lock().unwrap().is_empty());
    // 全端末にその世代を配る
    // 育てた端末 (kiosk-9) と世代を持たない端末にはその世代。世代 1・2 を登録した端末 (kiosk-1) は自分の最新 (2)
    for (device, generation) in [(&b"kiosk-9"[..], 3), (b"kiosk-5", 3), (b"kiosk-1", 2)] {
        let (_, listed) = get_modules_as(&repo, device).await;
        assert_eq!(item_of(&listed, id)["generation"], generation, "{device:?}");
    }
    // 次の確かめでは、本に入った件は新しく足せない (本は 5 件で、同じ件は足さない) ので育たない
    let (_, again) = study_keep(&repo, id, b"kiosk-9", &study).await;
    assert!(again.get("grown").is_none(), "{again}");
    assert_eq!(repo.gens_of(id).len(), 3);
    // keep: false (照らすだけ) では育てない
    let more = crate::refine::synthetic_study(&[1], &[Some(6)]);
    let (_, v) = study_check(&repo, id, Some(b"kiosk-9"), &more).await;
    assert!(v.get("grown").is_none());
    assert_eq!(repo.gens_of(id).len(), 3);
}

#[tokio::test]
async fn study_check_keep_grows_from_the_trimmed_record_and_never_when_the_book_is_full_or_not_approved(
) {
    let repo = Arc::new(FakeRepo::default());
    // 印の効いている記録 (6 件から 2 件外して 4 件) を元にする。新しい世代に印は引き継がない
    approved_module(&repo, "鈴木", &template_of_seeds(&[8, 8, 8]), None);
    let id = employee_with_older_and_served(&repo, &[5, 5, 5, 5], &[1, 2, 3, 4, 6, 7]);
    let served = repo.latest_gen(id);
    assert_eq!(
        gen_trim(&repo, served.id, json!([4, 5])).await.0,
        StatusCode::OK
    );
    let study = crate::refine::synthetic_study(&[1], &[Some(5)]);
    let (_, v) = study_keep(&repo, id, b"kiosk-9", &study).await;
    let g = repo.latest_gen(id);
    assert_eq!((g.generation, g.entry_count), (3, 5), "{v}");
    assert!(g.trim.is_none());
    assert_eq!(v["grown"]["moved"], json!([0]));
    // 満杯 (6 件) なら覚えに残す (別の人。種を分けて、ほかの人と合わないようにする)
    let full = employee_with_older_and_served(&repo, &[15, 15, 15, 15], &[11, 12, 13, 14, 16, 17]);
    let full_study = crate::refine::synthetic_study(&[11], &[Some(15)]);
    let (_, v) = study_keep(&repo, full, b"kiosk-9", &full_study).await;
    assert!(v.get("grown").is_none(), "{v}");
    assert_eq!(v["kept"], 1);
    assert_eq!(repo.gens_of(full).len(), 2);
    // この端末だけの承認待ちの世代 (pending_own) は育てない
    let waiting = employee_with_older_and_served(&repo, &[25, 25, 25, 25], &[21, 22, 23]);
    add_gen(
        &repo,
        waiting,
        Some("kiosk-9"),
        &template_of_seeds(&[21, 22, 23]),
        GEN_PENDING,
    );
    let waiting_study = crate::refine::synthetic_study(&[21], &[Some(25)]);
    let (_, v) = study_keep(&repo, waiting, b"kiosk-9", &waiting_study).await;
    assert!(v.get("grown").is_none(), "{v}");
    assert_eq!(repo.gens_of(waiting).len(), 3);
}

#[tokio::test]
async fn study_check_keep_grow_reports_errors() {
    let repo = Arc::new(FakeRepo::default());
    let id = employee_with_older_and_served(&repo, &[4, 5, 6], &[1, 2, 3]);
    let study = crate::refine::synthetic_study(&[1], &[Some(4)]);
    // 世代を作る間に乗務員が消えた
    repo.create_none.store(true, Ordering::SeqCst);
    assert_eq!(
        error_of(study_keep(&repo, id, b"kiosk-9", &study).await),
        (StatusCode::NOT_FOUND, json!("employee_not_found"))
    );
    repo.create_none.store(false, Ordering::SeqCst);
    repo.fail_device_upsert.store(true, Ordering::SeqCst);
    assert_eq!(
        study_keep(&repo, id, b"kiosk-9", &study).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(repo.gens_of(id).len(), 2);
}

// ---- 育ったときの知らせのメール ----

#[tokio::test]
async fn a_grown_generation_is_mailed_once_to_the_admins_without_biometric_data() {
    let (repo, mailer) = alert_repo();
    let id = employee_with_older_and_served(&repo, &[4, 5, 6], &[1, 2, 3]);
    approved_module(&repo, "鈴木", &template_of_seeds(&[8, 8, 8]), None);
    let labels = Arc::new(FakeLabels {
        names: Some(vec![("kiosk-9", "事務所 一階")]),
        ..Default::default()
    });
    let shared: SharedDeviceLabels = labels;
    *repo.labels.lock().unwrap() = Some(shared);
    let study = crate::refine::synthetic_study(&[1], &[Some(4), Some(5)]);
    let (status, v) = study_keep(&repo, id, b"kiosk-9", &study).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let g = repo.latest_gen(id);
    let sent = mailer.sent.lock().unwrap().clone();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].to, "a@example.com");
    assert_eq!(
        sent[0].subject,
        "指静脈の記録が育ちました: 山田 さん 3 世代目 (事務所 一階)"
    );
    let at = g
        .content_version
        .with_timezone(&crate::report::jst())
        .format("%Y-%m-%d %H:%M");
    assert_eq!(
        sent[0].body,
        format!(
            "山田 さんの指静脈の記録が育ちました (端末 事務所 一階 の照合で)。\n\n\
             世代: 3 世代目 (判定なしで承認済み。全端末へ配ります)\n\
             本の枚数: 3 枚 → 5 枚 (厳しい線を通った 2 枚を覚えから本へ移しました)\n\
             時刻: {at} (日本時間)\n\n\
             管理画面の「指静脈」の人ごとのタブで、世代の一覧を見られます。\n\
             おかしいと思ったら、同じ画面から 1 つ前の世代へ戻せます (戻した世代は、あとで承認し直せます)。\n"
        )
    );
    // 生体データ (記録) は載せない
    assert!(!sent[0].body.contains(&g.record) && !sent[0].subject.contains(&g.record));
    // 育たなかった回 (照らすだけ・同じ件) は送らない
    study_check(&repo, id, Some(b"kiosk-9"), &study).await;
    study_keep(&repo, id, b"kiosk-9", &study).await;
    assert_eq!(mailer.sent.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn grown_mails_are_one_per_person_per_hour_and_never_fail_the_growing() {
    let (repo, mailer) = alert_repo();
    let id = employee_with_older_and_served(&repo, &[4, 5, 6], &[1, 2, 3]);
    approved_module(&repo, "鈴木", &template_of_seeds(&[8, 8, 8]), None);
    let first = crate::refine::synthetic_study(&[1], &[Some(4)]);
    let second = crate::refine::synthetic_study(&[1], &[Some(5)]);
    let third = crate::refine::synthetic_study(&[1], &[Some(6)]);
    assert!(study_keep(&repo, id, b"kiosk-9", &first)
        .await
        .1
        .get("grown")
        .is_some());
    assert_eq!(mailer.sent.lock().unwrap().len(), 1);
    // 1 時間以内にまた育った: 育つが、メールは送らない
    assert!(study_keep(&repo, id, b"kiosk-9", &second)
        .await
        .1
        .get("grown")
        .is_some());
    assert_eq!(mailer.sent.lock().unwrap().len(), 1);
    // 前に育った世代が 1 時間より前なら、また送る
    {
        let mut gens = repo.gens.lock().unwrap();
        for g in gens.iter_mut().filter(|g| g.origin == "grow") {
            g.created_at -= chrono::Duration::hours(2);
        }
    }
    assert!(study_keep(&repo, id, b"kiosk-9", &third)
        .await
        .1
        .get("grown")
        .is_some());
    assert_eq!(mailer.sent.lock().unwrap().len(), 2);
    assert_eq!(
        mailer.sent.lock().unwrap()[1].subject,
        "指静脈の記録が育ちました: 山田 さん 5 世代目 (kiosk-9)"
    );

    // 世代の読み出し・宛先の引きが落ちても、育てるのは失敗にしない (メールだけ送らない)
    for method in ["generations_of_employee"] {
        let id2 = employee_with_older_and_served(&repo, &[14, 15, 16], &[11, 12, 13]);
        repo.fail_gen.lock().unwrap().push(method);
        let study = crate::refine::synthetic_study(&[11], &[Some(14)]);
        let (status, v) = study_keep(&repo, id2, b"kiosk-9", &study).await;
        assert_eq!(status, StatusCode::OK, "{v}");
        assert!(v.get("grown").is_some());
        repo.fail_gen.lock().unwrap().clear();
    }
    let id3 = employee_with_older_and_served(&repo, &[24, 25, 26], &[21, 22, 23]);
    repo.fail_shot_methods
        .lock()
        .unwrap()
        .push("enroll_report_context");
    let study = crate::refine::synthetic_study(&[21], &[Some(24)]);
    assert!(study_keep(&repo, id3, b"kiosk-9", &study)
        .await
        .1
        .get("grown")
        .is_some());
    repo.fail_shot_methods.lock().unwrap().clear();
    assert_eq!(mailer.sent.lock().unwrap().len(), 2);
    // 宛先が無い・送り手が無い: 送らずに育てる
    repo.recipients.lock().unwrap().clear();
    let id4 = employee_with_older_and_served(&repo, &[34, 35, 36], &[31, 32, 33]);
    let study = crate::refine::synthetic_study(&[31], &[Some(34)]);
    assert!(study_keep(&repo, id4, b"kiosk-9", &study)
        .await
        .1
        .get("grown")
        .is_some());
    *repo.mailer.lock().unwrap() = None;
    let id5 = employee_with_older_and_served(&repo, &[44, 45, 46], &[41, 42, 43]);
    let study = crate::refine::synthetic_study(&[41], &[Some(44)]);
    assert!(study_keep(&repo, id5, b"kiosk-9", &study)
        .await
        .1
        .get("grown")
        .is_some());
    assert_eq!(mailer.sent.lock().unwrap().len(), 2);
}

// ---- 端末ごとに配る: その端末で登録した世代のうち承認済みで一番新しいもの。無ければ全体の最新 ----

/// 端末 `device` に配っている世代の番号 (`generations=1` つき。配らなければ None)。
async fn generation_for(repo: &Arc<FakeRepo>, device: &[u8], id: Uuid) -> Option<i64> {
    let (_, v) = get_modules_query(repo, device, "generations=1").await;
    v["templates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["employee_id"] == id.to_string())
        .map(|t| t["generation"].as_i64().unwrap())
}

#[tokio::test]
async fn each_device_gets_the_newest_approved_generation_it_registered_else_the_newest_overall() {
    let repo = Arc::new(FakeRepo::default());
    let id = repo.add_employee("山田");
    let rec = |seed: u64| template_of_seeds(&[seed, seed, seed]);
    let a = |device: &str, seed: u64, at: i64| {
        add_gen_at(
            &repo,
            id,
            Some(device),
            &rec(seed),
            GEN_APPROVED,
            Some(APPROVAL_ADMIN),
            Some(at),
        )
    };
    let g1 = a("kiosk-1", 1, 100);
    a("kiosk-2", 2, 110);
    let g3 = a("kiosk-1", 3, 120);
    // 登録した端末が無い世代 (登録した端末が分からない移行の行) は、どの端末の「自分の世代」にもならない
    let g4 = add_gen_at(
        &repo,
        id,
        None,
        &rec(4),
        GEN_APPROVED,
        Some("migrated"),
        Some(130),
    );
    // 端末ごと: 自分で登録した世代の中で一番新しいもの。無い端末は全体の最新 (管理者のログインも)
    assert_eq!(generation_for(&repo, b"kiosk-1", id).await, Some(3));
    assert_eq!(generation_for(&repo, b"kiosk-2", id).await, Some(2));
    assert_eq!(generation_for(&repo, b"kiosk-9", id).await, Some(4));
    let (_, v) = call(&repo, "GET", "/vein/module-templates", Value::Null).await;
    assert_eq!(item_of(&v, id)["generation"], 4);
    // served-devices も端末ごとの番号を出す
    let (_, v) = served(&repo, id, "device_ids=kiosk-9").await;
    for (device, generation) in [("kiosk-1", 3), ("kiosk-2", 2), ("kiosk-9", 4)] {
        assert_eq!(device_of(&v, device)["generation"], generation, "{device}");
    }
    assert_eq!(v["base"]["generation"], 4);
    // 世代単位の操作: 一番新しい世代 (4) を取り消すと、登録した世代を持たない端末は 3 になる。kiosk-1・kiosk-2 は変わらない
    assert_eq!(
        gen_post(&repo, Some("admin"), g4.id, "revoke", json!({}))
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(generation_for(&repo, b"kiosk-9", id).await, Some(3));
    assert_eq!(generation_for(&repo, b"kiosk-2", id).await, Some(2));
    // 自分の世代 (3) を取り消すと、kiosk-1 は自分の 1 に戻る
    assert_eq!(
        gen_post(&repo, Some("admin"), g3.id, "revoke", json!({}))
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(generation_for(&repo, b"kiosk-1", id).await, Some(1));
    assert_eq!(generation_for(&repo, b"kiosk-9", id).await, Some(2));
    let _ = g1;
    // R で登録した承認待ちの世代は、今 R に配っている世代より新しければ R にだけ (generations=1)。古ければ配らない
    let pending = add_gen_at(
        &repo,
        id,
        Some("kiosk-2"),
        &rec(5),
        GEN_PENDING,
        None,
        Some(140),
    );
    assert_eq!(
        generation_for(&repo, b"kiosk-2", id).await,
        Some(pending.generation as i64)
    );
    assert_eq!(generation_for(&repo, b"kiosk-1", id).await, Some(1));
    // 古い画面 (generations=1 無し) は承認待ちを知らない
    let (_, v) = get_modules_as(&repo, b"kiosk-2").await;
    assert_eq!(item_of(&v, id)["generation"], 2);
    // kiosk-1 で登録した承認待ちが、その端末の承認済みより古い番号なら、配らない
    let stale = add_gen_at(
        &repo,
        repo.add_employee("鈴木"),
        Some("kiosk-1"),
        &rec(6),
        GEN_PENDING,
        None,
        Some(90),
    );
    let other = stale.employee_id;
    add_gen_at(
        &repo,
        other,
        Some("kiosk-1"),
        &rec(7),
        GEN_APPROVED,
        Some(APPROVAL_ADMIN),
        Some(150),
    );
    assert_eq!(generation_for(&repo, b"kiosk-1", other).await, Some(2));
}

#[tokio::test]
async fn growing_starts_from_the_generation_served_to_that_device() {
    let repo = Arc::new(FakeRepo::default());
    approved_module(&repo, "鈴木", &template_of_seeds(&[8, 8, 8]), None);
    let id = repo.add_employee("山田");
    let rec = |seeds: &[u64]| template_of_seeds(seeds);
    add_gen_at(
        &repo,
        id,
        Some("kiosk-1"),
        &rec(&[4, 5, 6]),
        GEN_APPROVED,
        Some(APPROVAL_ADMIN),
        Some(50),
    );
    add_gen_at(
        &repo,
        id,
        Some("kiosk-1"),
        &rec(&[1, 2, 3]),
        GEN_APPROVED,
        Some(APPROVAL_ADMIN),
        Some(100),
    );
    // ほかの端末の世代 (本が満杯で、全体の最新)。kiosk-1 にはこれを配らない
    add_gen_at(
        &repo,
        id,
        Some("kiosk-2"),
        &rec(&[1, 2, 3, 4, 5, 6]),
        GEN_APPROVED,
        Some(APPROVAL_ADMIN),
        Some(110),
    );
    let study = crate::refine::synthetic_study(&[1], &[Some(4), Some(5)]);
    // kiosk-1 の照合: kiosk-1 の世代 (3 枚の本) を元に 5 枚へ育ち、育った世代は kiosk-1 の世代になる
    let (_, v) = study_keep(&repo, id, b"kiosk-1", &study).await;
    let g = repo.latest_gen(id);
    assert_eq!(
        (
            g.generation,
            g.entry_count,
            g.registered_device_id.as_deref()
        ),
        (4, 5, Some("kiosk-1")),
        "{v}"
    );
    assert_eq!(generation_for(&repo, b"kiosk-1", id).await, Some(4));
    // kiosk-2 は自分の世代 (満杯) のまま。ほかの端末は全体の最新 (育った世代 4)
    assert_eq!(generation_for(&repo, b"kiosk-2", id).await, Some(3));
    assert_eq!(generation_for(&repo, b"kiosk-9", id).await, Some(4));
    // kiosk-2 の照合: 本が満杯なので育たない
    let (_, v) = study_keep(&repo, id, b"kiosk-2", &study).await;
    assert!(v.get("grown").is_none(), "{v}");
}

// ---- 登録の失敗の跡 (R2 に 24 時間。crate::enroll_trail、Refs ippoan/alc-app-s3#390) ----

/// R2 の偽物。`fail` に段の名前 (`put` / `list` / `get`) を入れるとその段が失敗する
#[derive(Default)]
struct FakeTrail {
    objects: Mutex<std::collections::BTreeMap<String, String>>,
    fail: Mutex<Vec<&'static str>>,
    /// list には出すが get では無い key (list と get の間に消えた)
    vanished: Mutex<Vec<String>>,
}

impl FakeTrail {
    fn check(&self, step: &'static str) -> Result<(), crate::enroll_trail::TrailError> {
        if self.fail.lock().unwrap().contains(&step) {
            Err(crate::enroll_trail::TrailError(step))
        } else {
            Ok(())
        }
    }
}

impl crate::enroll_trail::TrailStore for FakeTrail {
    fn put(
        &self,
        key: String,
        body: String,
    ) -> futures_util::future::BoxFuture<'_, Result<(), crate::enroll_trail::TrailError>> {
        Box::pin(async move {
            self.check("put")?;
            self.objects.lock().unwrap().insert(key, body);
            Ok(())
        })
    }

    fn list(
        &self,
        prefix: String,
    ) -> futures_util::future::BoxFuture<'_, Result<Vec<String>, crate::enroll_trail::TrailError>>
    {
        Box::pin(async move {
            self.check("list")?;
            let mut keys: Vec<String> = self
                .objects
                .lock()
                .unwrap()
                .keys()
                .filter(|k| k.starts_with(&prefix))
                .cloned()
                .collect();
            keys.extend(
                self.vanished
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|k| k.starts_with(&prefix))
                    .cloned(),
            );
            Ok(keys)
        })
    }

    fn get(
        &self,
        key: String,
    ) -> futures_util::future::BoxFuture<'_, Result<Option<String>, crate::enroll_trail::TrailError>>
    {
        Box::pin(async move {
            self.check("get")?;
            Ok(self.objects.lock().unwrap().get(&key).cloned())
        })
    }
}

fn trail_repo() -> (Arc<FakeRepo>, Arc<FakeTrail>) {
    let (repo, _) = alert_repo();
    let trail = Arc::new(FakeTrail::default());
    let shared: crate::enroll_trail::SharedTrailStore = trail.clone();
    *repo.trail.lock().unwrap() = Some(shared);
    (repo, trail)
}

/// 置いた跡 (key, 中身)。古い順
fn trails(trail: &FakeTrail) -> Vec<(String, Value)> {
    trail
        .objects
        .lock()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.clone(), serde_json::from_str(v).unwrap()))
        .collect()
}

fn failure_report(me: Uuid) -> Value {
    json!({
        "result": "failure", "employee_id": me, "reason": "not_enough", "shots": 10, "kept": 4,
        "line": "A",
        "shot_results": [
            { "n": 1, "verdict": "self" },
            { "n": 2, "verdict": "other", "rival": rival(me, [1, 2, 3], Some(4)) },
        ],
        "near": [{ "shot": 3, "employee_id": me, "scores": [5, 6, 7], "coarse": null }],
    })
}

#[tokio::test]
async fn enroll_report_failure_puts_one_encrypted_trail_in_r2() {
    let (repo, trail) = trail_repo();
    let me = repo.add_employee("山田");
    let run = Uuid::from_u128(0x5eed);
    let mut body = failure_report(me);
    body["run_id"] = json!(run);
    body["shot_images"] = json!([
        { "n": 1, "shot": record_shot(1) },
        { "n": 2, "shot": chara_shot(2) },
    ]);
    let before = Utc::now().timestamp_millis();
    let (status, v) = post_enroll_report(&repo, Some(b"alarm-0a1b"), body).await;
    assert_eq!((status, v["sent"].as_bool()), (StatusCode::OK, Some(true)));
    // DB とメールは今までどおり
    assert_eq!(repo.enroll_reports.lock().unwrap().len(), 1);
    let saved = trails(&trail);
    assert_eq!(saved.len(), 1);
    let (key, t) = &saved[0];
    let prefix = format!("vein-enroll-trail/{}/{me}/", Uuid::nil());
    let name = key.strip_prefix(&prefix).unwrap();
    assert_eq!(name.len(), 13 + 1 + 36 + 5, "{name}");
    assert!(name.ends_with(&format!("-{run}.json")), "{name}");
    let ms: i64 = name[..13].parse().unwrap();
    assert!(ms >= before && ms <= Utc::now().timestamp_millis());
    assert_eq!(t["created_at_ms"], json!(ms));
    assert_eq!(t["run_id"], json!(run));
    // 端末の id は保存する形 (alarm:) にそろえる
    assert_eq!(t["device_id"], json!("alarm:0a1b"));
    assert_eq!(
        (
            &t["reason"],
            &t["shots"],
            &t["kept"],
            &t["line"],
            &t["outcome"]
        ),
        (
            &json!("not_enough"),
            &json!(10),
            &json!(4),
            &json!("A"),
            &Value::Null
        )
    );
    assert_eq!(t["shot_results"][1]["rival"]["scores"], json!([1, 2, 3]));
    assert_eq!(t["near"][0]["shot"], json!(3));
    assert_eq!(t["near"][0]["employee_id"], json!(me));
    // 撮影は暗号文だけ。平文は R2 のどこにも無い
    let raw = trail
        .objects
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .clone();
    assert!(!raw.contains(&record_shot(1)) && !raw.contains(&chara_shot(2)));
    let enc = t["shot_images_encrypted"].as_str().unwrap();
    let plain = alc_worker_crypto::secret::decrypt_secret(enc, TEST_KEY).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&plain).unwrap(),
        json!([{ "n": 1, "shot": record_shot(1) }, { "n": 2, "shot": chara_shot(2) }])
    );
    assert!(t.get("shot_images").is_none());
}

#[tokio::test]
async fn enroll_report_without_run_id_or_images_still_leaves_a_trail() {
    // 古い端末の本文 (run_id も shot_images も無い)
    let (repo, trail) = trail_repo();
    let me = repo.add_employee("山田");
    let body = json!({ "result": "failure", "employee_id": me });
    assert_eq!(
        post_enroll_report(&repo, None, body).await.0,
        StatusCode::OK
    );
    let saved = trails(&trail);
    assert_eq!(saved.len(), 1);
    let (key, t) = &saved[0];
    let id = &key[key.len() - 36 - 5..key.len() - 5];
    assert!(Uuid::parse_str(id).is_ok(), "{key}");
    assert_eq!(t["run_id"], Value::Null);
    assert_eq!(t["device_id"], Value::Null);
    assert_eq!(t["shot_images_encrypted"], Value::Null);
    assert_eq!(t["shot_results"], json!([]));
}

#[tokio::test]
async fn enroll_report_success_leaves_no_trail_and_drops_the_images() {
    let (repo, trail) = trail_repo();
    let me = repo.add_employee("山田");
    let body = json!({
        "result": "success", "employee_id": me, "run_id": Uuid::new_v4(),
        "shot_images": [{ "n": 1, "shot": record_shot(1) }],
    });
    assert_eq!(
        post_enroll_report(&repo, Some(b"kiosk-1"), body).await.0,
        StatusCode::OK
    );
    assert!(trail.objects.lock().unwrap().is_empty());
    assert_eq!(repo.enroll_reports.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn enroll_report_without_the_key_drops_the_images_but_keeps_the_scores() {
    let (repo, trail) = trail_repo();
    repo.no_key.store(true, Ordering::SeqCst);
    let me = repo.add_employee("山田");
    let mut body = failure_report(me);
    body["shot_images"] = json!([{ "n": 1, "shot": record_shot(1) }]);
    assert_eq!(
        post_enroll_report(&repo, None, body).await.0,
        StatusCode::OK
    );
    let saved = trails(&trail);
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].1["shot_images_encrypted"], Value::Null);
    assert_eq!(saved[0].1["reason"], json!("not_enough"));
    assert!(!trail
        .objects
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .contains(&record_shot(1)));
}

#[tokio::test]
async fn enroll_report_drops_broken_images_and_those_over_the_limit() {
    let (repo, trail) = trail_repo();
    let me = repo.add_employee("山田");
    // 1 枚目は base64 でない・2 枚目は形が違う・3 枚目から 22 枚目は良い枚 (上限 20 を超えた 2 枚は捨てる)
    let mut images = vec![
        json!({ "n": 0, "shot": "not base64!" }),
        json!({ "n": 0, "shot": STANDARD.encode([1u8, 2, 3]) }),
    ];
    images.extend((0..20).map(|i| json!({ "n": i, "shot": chara_shot(i) })));
    let mut body = failure_report(me);
    body["shot_images"] = json!(images);
    assert_eq!(
        post_enroll_report(&repo, None, body).await.0,
        StatusCode::OK
    );
    let saved = trails(&trail);
    let enc = saved[0].1["shot_images_encrypted"].as_str().unwrap();
    let plain = alc_worker_crypto::secret::decrypt_secret(enc, TEST_KEY).unwrap();
    let kept: Vec<Value> = serde_json::from_str(&plain).unwrap();
    // 先頭 20 枚のうち壊れた 2 枚を捨てた 18 枚
    assert_eq!(kept.len(), 18);
    assert_eq!(kept[0], json!({ "n": 0, "shot": chara_shot(0) }));
    assert_eq!(kept[17]["n"], json!(17));
    // 全部壊れていれば暗号文は null
    let mut body = failure_report(me);
    body["shot_images"] = json!([{ "n": 1, "shot": "!!" }]);
    post_enroll_report(&repo, None, body).await;
    let saved = trails(&trail);
    assert_eq!(saved.len(), 2);
    assert!(saved
        .iter()
        .any(|(_, t)| t["shot_images_encrypted"].is_null()));
}

#[tokio::test]
async fn enroll_report_put_failure_still_answers_200_and_saves_to_the_db() {
    let (repo, trail) = trail_repo();
    trail.fail.lock().unwrap().push("put");
    let me = repo.add_employee("山田");
    let (status, v) = post_enroll_report(&repo, Some(b"kiosk-1"), failure_report(me)).await;
    assert_eq!((status, v["sent"].as_bool()), (StatusCode::OK, Some(true)));
    assert!(trail.objects.lock().unwrap().is_empty());
    assert_eq!(repo.enroll_reports.lock().unwrap().len(), 1);
}

async fn get_trails(
    repo: &Arc<FakeRepo>,
    role: Option<&str>,
    headers: &[(&str, &[u8])],
    query: &str,
) -> (StatusCode, Value) {
    let uri = format!("/vein/enroll-reports{query}");
    call_full(repo, role, headers, "GET", &uri, Value::Null).await
}

/// 跡を直に置く (受け取った時刻 `ms`)
fn put_trail(trail: &FakeTrail, tenant: Uuid, employee: Uuid, ms: i64, images: bool) -> Uuid {
    let id = Uuid::new_v4();
    let key = crate::enroll_trail::trail_key(tenant, employee, ms, id);
    let body = json!({
        "run_id": id, "created_at_ms": ms, "device_id": "kiosk-1", "reason": "collision",
        "shots": 3, "kept": 1, "line": null, "outcome": null,
        "shot_results": [{ "n": 1, "verdict": "ok", "rival": null }], "near": [],
        "shot_images_encrypted": images.then_some("c2VjcmV0"),
    });
    trail.objects.lock().unwrap().insert(key, body.to_string());
    id
}

#[tokio::test]
async fn enroll_trail_list_is_newest_first_within_24_hours_and_hides_the_shots() {
    let (repo, trail) = trail_repo();
    let me = Uuid::new_v4();
    let now = Utc::now().timestamp_millis();
    let hour = 60 * 60 * 1000;
    let old = put_trail(&trail, Uuid::nil(), me, now - 25 * hour, true);
    let a = put_trail(&trail, Uuid::nil(), me, now - 3 * hour, true);
    let b = put_trail(&trail, Uuid::nil(), me, now - hour, false);
    // 他のテナント・他の乗務員の跡は出ない
    put_trail(&trail, Uuid::from_u128(9), me, now, true);
    put_trail(&trail, Uuid::nil(), Uuid::new_v4(), now, true);
    let q = format!("?employee_id={me}");
    let (status, v) = get_trails(&repo, None, &[("x-device-id", b"kiosk-1")], &q).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let reports = v["reports"].as_array().unwrap();
    let ids: Vec<&Value> = reports.iter().map(|r| &r["run_id"]).collect();
    assert_eq!(ids, vec![&json!(b), &json!(a)]);
    assert!(!ids.contains(&&json!(old)));
    assert_eq!(reports[0]["has_shot_images"], json!(false));
    assert_eq!(reports[1]["has_shot_images"], json!(true));
    assert_eq!(reports[1]["reason"], json!("collision"));
    assert_eq!(
        reports[1]["shot_results"],
        json!([{ "n": 1, "verdict": "ok", "rival": null }])
    );
    let raw = v.to_string();
    assert!(!raw.contains("c2VjcmV0") && !raw.contains("shot_images_encrypted"));
    // limit
    let q = format!("?employee_id={me}&limit=1");
    let (_, v) = get_trails(&repo, None, &[("x-device-id", b"kiosk-1")], &q).await;
    assert_eq!(v["reports"].as_array().unwrap().len(), 1);
    assert_eq!(v["reports"][0]["run_id"], json!(b));
}

#[tokio::test]
async fn enroll_trail_list_skips_broken_vanished_and_stale_objects() {
    let (repo, trail) = trail_repo();
    let me = Uuid::new_v4();
    let now = Utc::now().timestamp_millis();
    let prefix = format!("vein-enroll-trail/{}/{me}/", Uuid::nil());
    let good = put_trail(&trail, Uuid::nil(), me, now - 1000, false);
    {
        let mut objects = trail.objects.lock().unwrap();
        // 名前が読めない key・中身が JSON でない・key は新しいのに中身の時刻が 24 時間より古い
        objects.insert(format!("{prefix}junk.json"), "{}".to_owned());
        objects.insert(format!("{prefix}{now:013}-x.json"), "not json".to_owned());
        let stale = json!({
            "run_id": null, "created_at_ms": 1, "device_id": null, "reason": null, "shots": null,
            "kept": null, "line": null, "outcome": null, "shot_results": [], "near": [],
            "shot_images_encrypted": null,
        });
        objects.insert(format!("{prefix}{:013}-y.json", now - 1), stale.to_string());
    }
    trail
        .vanished
        .lock()
        .unwrap()
        .push(format!("{prefix}{:013}-z.json", now - 2));
    let q = format!("?employee_id={me}");
    let (status, v) = get_trails(&repo, Some("admin"), &[], &q).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["reports"], json!([get_one(&v, good)]));
}

fn get_one(v: &Value, id: Uuid) -> Value {
    v["reports"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["run_id"] == json!(id))
        .cloned()
        .unwrap()
}

#[tokio::test]
async fn enroll_trail_list_authorizes_devices_admins_and_developers_only() {
    let (repo, trail) = trail_repo();
    let me = Uuid::new_v4();
    put_trail(&trail, Uuid::nil(), me, Utc::now().timestamp_millis(), true);
    let q = format!("?employee_id={me}");
    let one = |v: &Value| v["reports"].as_array().map(Vec::len);
    // 端末の鍵 (ログイン無し + X-Device-Id)
    let (status, v) = get_trails(&repo, None, &[("x-device-id", b"kiosk-1")], &q).await;
    assert_eq!((status, one(&v)), (StatusCode::OK, Some(1)));
    // 管理者・開発者のログイン
    let (status, v) = get_trails(&repo, Some("admin"), &[], &q).await;
    assert_eq!((status, one(&v)), (StatusCode::OK, Some(1)));
    let dev: &[(&str, &[u8])] = &[("x-user-developer", b"1")];
    let (status, v) = get_trails(&repo, Some("viewer"), dev, &q).await;
    assert_eq!((status, one(&v)), (StatusCode::OK, Some(1)));
    // ブラウザの非管理者 (端末の印を付けても) と、何も無い呼び出しは 403
    for (role, headers) in [
        (Some("viewer"), &[][..]),
        (Some("viewer"), &[("x-device-id", &b"kiosk-1"[..])][..]),
        (None, &[][..]),
    ] {
        let (status, v) = get_trails(&repo, role, headers, &q).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{role:?}");
        assert!(v.get("reports").is_none());
    }
    // 端末の印の形が違えば 422
    let (status, v) = get_trails(&repo, None, &[("x-device-id", b"bad id!")], &q).await;
    assert_eq!(
        (status, &v["error"]),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            &json!("invalid_device_id")
        )
    );
}

#[tokio::test]
async fn enroll_trail_list_checks_the_query_and_the_store() {
    let (repo, trail) = trail_repo();
    let me = Uuid::new_v4();
    let admin = |q: String| {
        let repo = repo.clone();
        async move { get_trails(&repo, Some("admin"), &[], &q).await }
    };
    for q in ["".to_owned(), "?employee_id=nope".to_owned()] {
        let (status, v) = admin(q).await;
        assert_eq!(
            (status, &v["error"]),
            (StatusCode::BAD_REQUEST, &json!("bad_employee_id"))
        );
    }
    for limit in ["0", "51", "x", "-1"] {
        let (status, v) = admin(format!("?employee_id={me}&limit={limit}")).await;
        assert_eq!(
            (status, &v["error"]),
            (StatusCode::BAD_REQUEST, &json!("bad_limit")),
            "{limit}"
        );
    }
    // 既定は 10 件・上限 50 件
    let now = Utc::now().timestamp_millis();
    for i in 0..12 {
        put_trail(&trail, Uuid::nil(), me, now - i, false);
    }
    let (_, v) = admin(format!("?employee_id={me}")).await;
    assert_eq!(v["reports"].as_array().unwrap().len(), 10);
    let (_, v) = admin(format!("?employee_id={me}&limit=50")).await;
    assert_eq!(v["reports"].as_array().unwrap().len(), 12);
    // R2 の段の失敗は 500
    for step in ["list", "get"] {
        *trail.fail.lock().unwrap() = vec![step];
        let (status, _) = admin(format!("?employee_id={me}")).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{step}");
    }
    // 置き場が無ければ 503 (書く側は何もしない)
    *repo.trail.lock().unwrap() = None;
    let (status, v) = admin(format!("?employee_id={me}")).await;
    assert_eq!(
        (status, &v["error"]),
        (
            StatusCode::SERVICE_UNAVAILABLE,
            &json!("enroll_trail_unavailable")
        )
    );
    assert_eq!(
        post_enroll_report(&repo, None, failure_report(me)).await.0,
        StatusCode::OK
    );
    assert_eq!(
        crate::enroll_trail::TrailError("put").to_string(),
        "enroll trail put"
    );
}

// ---- 診断の結果 (R2 に 1 日。crate::diagnosis_trail、Refs ippoan/alc-app-s3#390) ----

async fn post_diagnosis(
    repo: &Arc<FakeRepo>,
    role: Option<&str>,
    headers: &[(&str, &[u8])],
    body: Value,
) -> (StatusCode, Value) {
    call_full(repo, role, headers, "POST", "/vein/diagnosis-reports", body).await
}

async fn get_diagnoses(
    repo: &Arc<FakeRepo>,
    role: Option<&str>,
    headers: &[(&str, &[u8])],
    query: &str,
) -> (StatusCode, Value) {
    let uri = format!("/vein/diagnosis-reports{query}");
    call_full(repo, role, headers, "GET", &uri, Value::Null).await
}

const DIAG_KIOSK: &[(&str, &[u8])] = &[("x-device-id", b"alarm-0a1b")];
const DIAG_DEV: &[(&str, &[u8])] = &[("x-user-developer", b"1")];

fn diagnosis_body(run: Uuid, me: Uuid) -> Value {
    json!({
        "run_id": run, "employee_id": me,
        "results": [{ "round": 1, "caplog": "CAPLOG depth=short", "score": 12 }],
        "shot_images": [{ "n": 1, "shot": record_shot(1) }, { "n": 2, "shot": chara_shot(2) }],
    })
}

/// 診断の結果を直に置く (受け取った時刻 `ms`。`results` は `TEST_KEY` で暗号化)
fn put_diagnosis(trail: &FakeTrail, tenant: Uuid, employee: Uuid, ms: i64, results: &str) -> Uuid {
    let id = Uuid::new_v4();
    let prefix = format!("vein-enroll-trail/diagnosis/{tenant}/{employee}/");
    let key = crate::enroll_trail::key_under(&prefix, ms, id);
    let body = json!({
        "run_id": id, "created_at_ms": ms, "device_id": "kiosk-1", "employee_id": employee,
        "results_encrypted": alc_worker_crypto::secret::encrypt_secret(results, TEST_KEY).unwrap(),
        "shot_images_encrypted": "c2VjcmV0", "shot_count": 3,
    });
    trail.objects.lock().unwrap().insert(key, body.to_string());
    id
}

#[tokio::test]
async fn diagnosis_post_puts_one_encrypted_object_in_r2() {
    let (repo, trail) = trail_repo();
    let me = Uuid::new_v4();
    let run = Uuid::from_u128(0xd1a6);
    let before = Utc::now().timestamp_millis();
    let (status, v) = post_diagnosis(&repo, None, DIAG_KIOSK, diagnosis_body(run, me)).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v, json!({ "stored": true, "run_id": run }));
    let saved = trails(&trail);
    assert_eq!(saved.len(), 1);
    let (key, t) = &saved[0];
    let prefix = format!("vein-enroll-trail/diagnosis/{}/{me}/", Uuid::nil());
    let name = key.strip_prefix(&prefix).unwrap();
    assert!(name.ends_with(&format!("-{run}.json")), "{name}");
    let ms: i64 = name[..13].parse().unwrap();
    assert!(ms >= before && ms <= Utc::now().timestamp_millis());
    assert_eq!(t["created_at_ms"], json!(ms));
    assert_eq!(
        (
            &t["run_id"],
            &t["employee_id"],
            &t["device_id"],
            &t["shot_count"]
        ),
        (&json!(run), &json!(me), &json!("alarm:0a1b"), &json!(2))
    );
    // results も撮影も暗号文だけ。平文は R2 のどこにも無い
    let raw = trail
        .objects
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .clone();
    for plain in ["CAPLOG", "depth=short", &record_shot(1), &chara_shot(2)] {
        assert!(!raw.contains(plain), "{plain}");
    }
    assert!(t.get("results").is_none() && t.get("shot_images").is_none());
    let dec = |f: &str| {
        let plain = alc_worker_crypto::secret::decrypt_secret(t[f].as_str().unwrap(), TEST_KEY);
        serde_json::from_str::<Value>(&plain.unwrap()).unwrap()
    };
    assert_eq!(dec("results_encrypted"), diagnosis_body(run, me)["results"]);
    assert_eq!(
        dec("shot_images_encrypted"),
        json!([{ "n": 1, "shot": record_shot(1) }, { "n": 2, "shot": chara_shot(2) }])
    );
    // 登録の失敗の跡の読む口には出ない
    let (_, v) = get_trails(&repo, Some("admin"), &[], &format!("?employee_id={me}")).await;
    assert_eq!(v["reports"], json!([]));
}

#[tokio::test]
async fn diagnosis_post_drops_broken_images_and_accepts_none() {
    let (repo, trail) = trail_repo();
    let me = Uuid::new_v4();
    let mut body = diagnosis_body(Uuid::new_v4(), me);
    body["shot_images"] = json!([{ "n": 1, "shot": "!!" }, { "n": 2, "shot": chara_shot(2) }]);
    assert_eq!(
        post_diagnosis(&repo, Some("admin"), &[], body).await.0,
        StatusCode::OK
    );
    let mut body = diagnosis_body(Uuid::new_v4(), me);
    body.as_object_mut().unwrap().remove("shot_images");
    assert_eq!(
        post_diagnosis(&repo, None, DIAG_DEV, body).await.0,
        StatusCode::OK
    );
    let saved = trails(&trail);
    let counts: Vec<(&Value, bool)> = saved
        .iter()
        .map(|(_, t)| (&t["shot_count"], t["shot_images_encrypted"].is_null()))
        .collect();
    assert!(counts.contains(&(&json!(1), false)), "{counts:?}");
    assert!(counts.contains(&(&json!(0), true)), "{counts:?}");
    // 端末の id が無い (ブラウザ) なら null
    assert!(saved.iter().all(|(_, t)| t["device_id"].is_null()));
}

#[tokio::test]
async fn diagnosis_post_refuses_large_results_missing_key_store_and_put_failures() {
    let (repo, trail) = trail_repo();
    let me = Uuid::new_v4();
    // results は 64 KB まで
    let mut body = diagnosis_body(Uuid::new_v4(), me);
    body["results"] = json!("x".repeat(64 * 1024));
    let (status, v) = post_diagnosis(&repo, None, DIAG_KIOSK, body).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::PAYLOAD_TOO_LARGE, &json!("results_too_large"))
    );
    let mut body = diagnosis_body(Uuid::new_v4(), me);
    body["results"] = json!("x".repeat(64 * 1024 - 2));
    assert_eq!(
        post_diagnosis(&repo, None, DIAG_KIOSK, body).await.0,
        StatusCode::OK
    );
    trail.objects.lock().unwrap().clear();
    // put の失敗は 500
    trail.fail.lock().unwrap().push("put");
    let (status, _) =
        post_diagnosis(&repo, None, DIAG_KIOSK, diagnosis_body(Uuid::new_v4(), me)).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    trail.fail.lock().unwrap().clear();
    // 鍵が無ければ置かずに 503
    repo.no_key.store(true, Ordering::SeqCst);
    let (status, v) =
        post_diagnosis(&repo, None, DIAG_KIOSK, diagnosis_body(Uuid::new_v4(), me)).await;
    assert_eq!(
        (status, &v["error"]),
        (
            StatusCode::SERVICE_UNAVAILABLE,
            &json!("encryption_key_unavailable")
        )
    );
    repo.no_key.store(false, Ordering::SeqCst);
    // 置き場が無ければ 503
    *repo.trail.lock().unwrap() = None;
    let (status, v) =
        post_diagnosis(&repo, None, DIAG_KIOSK, diagnosis_body(Uuid::new_v4(), me)).await;
    assert_eq!(
        (status, &v["error"]),
        (
            StatusCode::SERVICE_UNAVAILABLE,
            &json!("enroll_trail_unavailable")
        )
    );
    assert!(trail.objects.lock().unwrap().is_empty());
    // ブラウザの非管理者・何も無い呼び出しは 403、端末の印の形が違えば 422
    *repo.trail.lock().unwrap() = Some(trail.clone());
    for (role, headers) in [(Some("viewer"), &[][..]), (None, &[][..])] {
        let (status, _) =
            post_diagnosis(&repo, role, headers, diagnosis_body(Uuid::new_v4(), me)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{role:?}");
    }
    let bad: &[(&str, &[u8])] = &[("x-device-id", b"bad id!")];
    let (status, _) = post_diagnosis(&repo, None, bad, diagnosis_body(Uuid::new_v4(), me)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(trail.objects.lock().unwrap().is_empty());
}

#[tokio::test]
async fn diagnosis_list_is_for_admins_and_developers_and_decrypts_the_results() {
    let (repo, trail) = trail_repo();
    let me = Uuid::new_v4();
    let other = Uuid::new_v4();
    let now = Utc::now().timestamp_millis();
    let hour = 60 * 60 * 1000;
    put_diagnosis(&trail, Uuid::nil(), me, now - 25 * hour, r#"{"old":1}"#);
    let a = put_diagnosis(&trail, Uuid::nil(), me, now - 3 * hour, r#"[{"round":1}]"#);
    let b = put_diagnosis(&trail, Uuid::nil(), other, now - hour, r#"{"x":2}"#);
    // 他のテナントの診断・登録の失敗の跡は出ない
    put_diagnosis(&trail, Uuid::from_u128(9), me, now, "{}");
    put_trail(&trail, Uuid::nil(), me, now, true);
    // 乗務員の指定なし = テナントの全員
    let (status, v) = get_diagnoses(&repo, None, DIAG_DEV, "").await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let ids: Vec<&Value> = v["reports"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| &r["run_id"])
        .collect();
    assert_eq!(ids, vec![&json!(b), &json!(a)]);
    assert_eq!(
        v["reports"][1],
        json!({
            "run_id": a, "created_at_ms": now - 3 * hour, "device_id": "kiosk-1",
            "employee_id": me, "results": [{ "round": 1 }], "shot_count": 3,
        })
    );
    assert!(!v.to_string().contains("c2VjcmV0") && !v.to_string().contains("encrypted"));
    // 乗務員の指定あり・limit
    let (status, v) = get_diagnoses(&repo, Some("admin"), &[], &format!("?employee_id={me}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["reports"].as_array().unwrap().len(), 1);
    assert_eq!(v["reports"][0]["run_id"], json!(a));
    let (_, v) = get_diagnoses(&repo, Some("admin"), &[], "?limit=1").await;
    assert_eq!(v["reports"].as_array().unwrap().len(), 1);
    // 端末の鍵・ブラウザの非管理者・何も無い呼び出しは 403
    for (role, headers) in [
        (None, DIAG_KIOSK),
        (Some("viewer"), &[][..]),
        (None, &[][..]),
    ] {
        let (status, v) = get_diagnoses(&repo, role, headers, "").await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{role:?}");
        assert!(v.get("reports").is_none());
    }
}

#[tokio::test]
async fn diagnosis_list_skips_unreadable_objects_and_checks_the_query_and_the_store() {
    let (repo, trail) = trail_repo();
    let me = Uuid::new_v4();
    let now = Utc::now().timestamp_millis();
    let good = put_diagnosis(&trail, Uuid::nil(), me, now - 10, "[1]");
    // 復号した中身が JSON でない・暗号文が読めない・中身が形に合わない
    put_diagnosis(&trail, Uuid::nil(), me, now - 1, "not json");
    let prefix = format!("vein-enroll-trail/diagnosis/{}/{me}/", Uuid::nil());
    let broken = json!({
        "run_id": Uuid::new_v4(), "created_at_ms": now, "device_id": null, "employee_id": me,
        "results_encrypted": "nope", "shot_images_encrypted": null, "shot_count": 0,
    });
    trail.objects.lock().unwrap().insert(
        format!("{prefix}{:013}-a.json", now - 2),
        broken.to_string(),
    );
    trail
        .objects
        .lock()
        .unwrap()
        .insert(format!("{prefix}{:013}-b.json", now - 3), "{}".to_owned());
    let (status, v) = get_diagnoses(&repo, None, DIAG_DEV, "").await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let ids: Vec<&Value> = v["reports"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| &r["run_id"])
        .collect();
    assert_eq!(ids, vec![&json!(good)]);
    // query の検査
    let (status, v) = get_diagnoses(&repo, None, DIAG_DEV, "?employee_id=nope").await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::BAD_REQUEST, &json!("bad_employee_id"))
    );
    for limit in ["0", "51", "x"] {
        let (status, v) = get_diagnoses(&repo, None, DIAG_DEV, &format!("?limit={limit}")).await;
        assert_eq!(
            (status, &v["error"]),
            (StatusCode::BAD_REQUEST, &json!("bad_limit")),
            "{limit}"
        );
    }
    // R2 の段の失敗は 500
    for step in ["list", "get"] {
        *trail.fail.lock().unwrap() = vec![step];
        let (status, _) = get_diagnoses(&repo, None, DIAG_DEV, "").await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{step}");
    }
    trail.fail.lock().unwrap().clear();
    // 鍵・置き場が無ければ 503
    repo.no_key.store(true, Ordering::SeqCst);
    let (status, v) = get_diagnoses(&repo, None, DIAG_DEV, "").await;
    assert_eq!(
        (status, &v["error"]),
        (
            StatusCode::SERVICE_UNAVAILABLE,
            &json!("encryption_key_unavailable")
        )
    );
    repo.no_key.store(false, Ordering::SeqCst);
    *repo.trail.lock().unwrap() = None;
    let (status, v) = get_diagnoses(&repo, None, DIAG_DEV, "").await;
    assert_eq!(
        (status, &v["error"]),
        (
            StatusCode::SERVICE_UNAVAILABLE,
            &json!("enroll_trail_unavailable")
        )
    );
}

// ---- 記録の弱い 1 枚を診断の撮影で置き換える (crate::record_replace、Refs ippoan/alc-app-s3#390) ----

/// 特徴量 `rec` の平面を、種 `salt` の並びで千分率 `per_mille` だけ反転したもの ([`noisy_chara`] の種を変えられる版。
/// 重ねると「共通のずれ + 回ごとのずれ」を作れる)
fn flip(mut rec: Vec<u8>, per_mille: u64, salt: u64) -> Vec<u8> {
    let mut s = (0x9e37_79b9_7f4a_7c15u64 ^ salt.wrapping_mul(0x1234_5678_9abc_def1)) | 1;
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

fn seven(per_mille: u64, salt: u64) -> Vec<u8> {
    flip(matcher::synth::chara(7), per_mille, salt)
}

/// 4 枚目 (位置 3) だけが別の指 (種 99) の記録。ほかの 5 枚は種 7 を 75‰ ずつ別々にずらしたもので、5 枚どうしは合格しない
/// (残す枚どうしの合う数の中央値 0)
fn weak_record() -> String {
    let mut charas: Vec<Vec<u8>> = (0..5).map(|j| seven(75, 100 + j)).collect();
    charas.insert(3, matcher::synth::chara(99));
    matcher::enroll_template(&charas).unwrap()
}

/// 診断の撮影: 1〜3 回目は種 7 に近く (今の記録で合格)、4〜6 回目は種 8 の近く (今の記録のどの枚とも合わず、互いには合う)
fn weak_shots() -> Vec<Value> {
    let near7 = (0..3).map(|k| (k + 1, seven(3, 200 + k)));
    let near8 = (0..3).map(|k| (k + 4, flip(matcher::synth::chara(8), 10, 300 + k)));
    near7
        .chain(near8)
        .map(|(n, c)| json!({ "n": n, "shot": STANDARD.encode(c) }))
        .collect()
}

/// 診断の 1 回を直に置く (端末 `device`、受け取った時刻 `ms`、撮影 `shots` は `TEST_KEY` で暗号化。`None` なら撮影なし)
fn put_run(
    trail: &FakeTrail,
    employee: Uuid,
    device: Option<&str>,
    ms: i64,
    shots: Option<Vec<Value>>,
) -> Uuid {
    let run = Uuid::new_v4();
    let prefix = format!("vein-enroll-trail/diagnosis/{}/{employee}/", Uuid::nil());
    let enc = shots.map(|s| {
        alc_worker_crypto::secret::encrypt_secret(&Value::Array(s).to_string(), TEST_KEY).unwrap()
    });
    let body = json!({
        "run_id": run, "created_at_ms": ms, "device_id": device, "employee_id": employee,
        "results_encrypted": alc_worker_crypto::secret::encrypt_secret("[]", TEST_KEY).unwrap(),
        "shot_images_encrypted": enc, "shot_count": 0,
    });
    let key = crate::enroll_trail::key_under(&prefix, ms, run);
    trail.objects.lock().unwrap().insert(key, body.to_string());
    run
}

fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

async fn post_replace(
    repo: &Arc<FakeRepo>,
    role: Option<&str>,
    headers: &[(&str, &[u8])],
    employee: Uuid,
    run: Uuid,
    dry_run: bool,
) -> (StatusCode, Value) {
    let body = json!({ "employee_id": employee, "run_id": run, "dry_run": dry_run });
    let uri = "/vein/diagnosis-reports/replace";
    call_full(repo, role, headers, "POST", uri, body).await
}

/// 弱い記録を端末 kiosk-1 に配っている乗務員と、その端末の診断の 1 回
/// dry run の応答の弱い枚 (`weak_index`・`weak_stats`・`entries`) が揃っていること: `entries` は記録の枚の数だけ位置の順に並び、
/// 弱い枚の行は `weak_stats` と同じ数で、合格が最少。弱い枚の位置を返す
fn assert_weakness(v: &Value, entries: usize) -> usize {
    let weak = v["weak_index"].as_u64().expect("weak_index") as usize;
    let rows = v["entries"].as_array().expect("entries");
    assert_eq!(rows.len(), entries, "{v}");
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row["index"], json!(i), "{v}");
        assert!(row["passes"].as_u64().unwrap() >= v["weak_stats"]["passes"].as_u64().unwrap());
    }
    assert_eq!(
        (&rows[weak]["passes"], &rows[weak]["coarse_median"]),
        (
            &v["weak_stats"]["passes"],
            &v["weak_stats"]["coarse_median"]
        ),
        "{v}"
    );
    weak
}

fn weak_case() -> (Arc<FakeRepo>, Arc<FakeTrail>, Uuid, Uuid) {
    let (repo, trail) = trail_repo();
    let me = approved_module(&repo, "山田", &weak_record(), Some("kiosk-1"));
    let run = put_run(&trail, me, Some("kiosk-1"), now_ms(), Some(weak_shots()));
    (repo, trail, me, run)
}

#[tokio::test]
async fn replace_dry_run_proposes_the_entry_no_shot_matches_and_the_shot_that_helps_most() {
    let (repo, _trail, me, run) = weak_case();
    let gens_before = repo.gens.lock().unwrap().len();
    let (status, v) = post_replace(&repo, None, &[KIOSK], me, run, true).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let p = &v["proposal"];
    // 弱い枚は提案の外にも付く (提案の中の値と同じ)
    assert_eq!(assert_weakness(&v, 6), 3);
    assert_eq!(
        (&v["weak_index"], &v["weak_stats"]),
        (&p["weak_index"], &p["weak_stats"])
    );
    assert!(v.get("reason").is_none(), "{v}");
    // 4 枚目はどの回とも合わない。種 8 の回を 1 本入れると、残りの種 8 の回も合格する (4 回目が最初の同点)
    assert_eq!(
        (
            &p["weak_index"],
            &p["weak_stats"]["passes"],
            &p["pick_shot_n"]
        ),
        (&json!(3), &json!(0), &json!(4))
    );
    assert!(
        p["weak_stats"]["coarse_median"].as_u64().unwrap() > 30,
        "{p}"
    );
    assert_eq!(
        (&p["before"], &p["after"]),
        (
            &json!({ "passes": 3, "total": 5 }),
            &json!({ "passes": 5, "total": 5 })
        )
    );
    // 残す 5 枚どうしは合わない (中央値 0) ので、種 8 の撮影も入れてよい
    assert_eq!(
        (&p["pick_matches"], &p["kept_matches_median"]),
        (&json!(0), &json!(0))
    );
    let per: Vec<(u64, bool, bool)> = p["per_shot"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            (
                c["n"].as_u64().unwrap(),
                c["before_pass"].as_bool().unwrap(),
                c["after_pass"].as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        per,
        vec![
            (1, true, true),
            (2, true, true),
            (3, true, true),
            (5, false, true),
            (6, false, true)
        ]
    );
    let c = &p["per_shot"][3];
    assert!(c["before_coarse"].as_u64().unwrap() > 30 && c["after_coarse"].as_u64().unwrap() <= 30);
    // 撮影・記録は返さず、世代も作らない
    let text = v.to_string();
    for shot in weak_shots() {
        assert!(!text.contains(shot["shot"].as_str().unwrap()));
    }
    assert!(!text.contains(&weak_record()) && p.get("record").is_none());
    assert_eq!(repo.gens.lock().unwrap().len(), gens_before);
}

#[tokio::test]
async fn replace_from_a_device_uses_only_that_devices_diagnosis_but_admins_and_developers_any() {
    let (repo, trail, me, _) = weak_case();
    let other = put_run(&trail, me, Some("kiosk-2"), now_ms(), Some(weak_shots()));
    let browser = put_run(&trail, me, None, now_ms(), Some(weak_shots()));
    for run in [other, browser] {
        let (status, v) = post_replace(&repo, None, &[KIOSK], me, run, true).await;
        assert_eq!(
            (status, &v["error"]),
            (StatusCode::FORBIDDEN, &json!("other_device"))
        );
    }
    // 管理者・開発者は端末を問わない (置き換え前の記録は、その診断の端末に配っている記録)
    for (role, headers) in [(Some("admin"), &[][..]), (Some("viewer"), &[DEV][..])] {
        let (status, v) = post_replace(&repo, role, headers, me, other, true).await;
        assert_eq!(status, StatusCode::OK, "{role:?} {v}");
        assert_eq!(v["proposal"]["weak_index"], json!(3));
    }
    // ブラウザの非管理者・何も無い呼び出しは 403、端末の印の形が違えば 422
    for (role, headers) in [(Some("viewer"), &[][..]), (None, &[][..])] {
        let (status, _) = post_replace(&repo, role, headers, me, other, true).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{role:?}");
    }
    let bad: &[(&str, &[u8])] = &[("x-device-id", b"bad id!")];
    let (status, _) = post_replace(&repo, None, bad, me, other, true).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn replace_needs_a_fresh_readable_diagnosis_the_key_and_the_store() {
    let (repo, trail, me, run) = weak_case();
    let expect = |status: StatusCode, v: &Value, want: (StatusCode, &str)| {
        assert_eq!((status, v["error"].as_str().unwrap_or("")), want, "{v}");
    };
    // 無い run・別の乗務員の run は 404、24 時間より古いものは 410
    let (s, v) = post_replace(&repo, None, &[KIOSK], me, Uuid::new_v4(), true).await;
    expect(s, &v, (StatusCode::NOT_FOUND, "diagnosis_not_found"));
    let (s, v) = post_replace(&repo, None, &[KIOSK], Uuid::new_v4(), run, true).await;
    expect(s, &v, (StatusCode::NOT_FOUND, "diagnosis_not_found"));
    let old = put_run(&trail, me, Some("kiosk-1"), now_ms() - 25 * 3_600_000, None);
    let (s, v) = post_replace(&repo, None, &[KIOSK], me, old, false).await;
    expect(s, &v, (StatusCode::GONE, "diagnosis_expired"));
    // list と get の間に消えた・中身が形に合わない = 404
    let gone = Uuid::new_v4();
    let prefix = format!("vein-enroll-trail/diagnosis/{}/{me}/", Uuid::nil());
    trail
        .vanished
        .lock()
        .unwrap()
        .push(crate::enroll_trail::key_under(&prefix, now_ms(), gone));
    let (s, v) = post_replace(&repo, None, &[KIOSK], me, gone, true).await;
    expect(s, &v, (StatusCode::NOT_FOUND, "diagnosis_not_found"));
    let broken = Uuid::new_v4();
    let key = crate::enroll_trail::key_under(&prefix, now_ms(), broken);
    trail.objects.lock().unwrap().insert(key, "{}".into());
    let (s, v) = post_replace(&repo, None, &[KIOSK], me, broken, true).await;
    expect(s, &v, (StatusCode::NOT_FOUND, "diagnosis_not_found"));
    // 撮影を復号できなければ 500
    let undecryptable = put_run(&trail, me, Some("kiosk-1"), now_ms(), None);
    for (k, body) in trail.objects.lock().unwrap().iter_mut() {
        if k.contains(&undecryptable.to_string()) {
            *body = body.replace(
                "\"shot_images_encrypted\":null",
                "\"shot_images_encrypted\":\"c2VjcmV0\"",
            );
        }
    }
    let (s, _) = post_replace(&repo, None, &[KIOSK], me, undecryptable, true).await;
    assert_eq!(s, StatusCode::INTERNAL_SERVER_ERROR);
    // R2 の段の失敗は 500
    for step in ["list", "get"] {
        *trail.fail.lock().unwrap() = vec![step];
        let (s, _) = post_replace(&repo, None, &[KIOSK], me, run, true).await;
        assert_eq!(s, StatusCode::INTERNAL_SERVER_ERROR, "{step}");
    }
    trail.fail.lock().unwrap().clear();
    // 鍵・置き場が無ければ 503
    repo.no_key.store(true, Ordering::SeqCst);
    let (s, v) = post_replace(&repo, None, &[KIOSK], me, run, false).await;
    expect(
        s,
        &v,
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "encryption_key_unavailable",
        ),
    );
    repo.no_key.store(false, Ordering::SeqCst);
    *repo.trail.lock().unwrap() = None;
    let (s, v) = post_replace(&repo, None, &[KIOSK], me, run, false).await;
    expect(
        s,
        &v,
        (StatusCode::SERVICE_UNAVAILABLE, "enroll_trail_unavailable"),
    );
}

#[tokio::test]
async fn replace_needs_two_readable_shots_and_a_served_readable_record() {
    let (repo, trail, me, _) = weak_case();
    let dry = |shots: Option<Vec<Value>>| {
        let (repo, trail) = (repo.clone(), trail.clone());
        async move {
            let run = put_run(&trail, me, Some("kiosk-1"), now_ms(), shots);
            post_replace(&repo, None, &[KIOSK], me, run, true).await
        }
    };
    // 撮影なし・読める撮影が 1 本 (読めない枚は数えない)
    let one = vec![
        json!({ "n": 1, "shot": STANDARD.encode(seven(3, 1)) }),
        json!({ "n": 2, "shot": "!!" }),
    ];
    for shots in [None, Some(one)] {
        let (s, v) = dry(shots).await;
        assert_eq!(s, StatusCode::OK);
        // 弱い枚も選ばない (weak_index・weak_stats・entries は付けない)
        assert_eq!(v, json!({ "proposal": null, "reason": "too_few_shots" }));
    }
    // 配っている記録が無い = 409、読めない = 422、DB の失敗 = 500
    let nobody = repo.add_employee("記録なし");
    let run = put_run(
        &trail,
        nobody,
        Some("kiosk-1"),
        now_ms(),
        Some(weak_shots()),
    );
    let (s, v) = post_replace(&repo, None, &[KIOSK], nobody, run, true).await;
    assert_eq!(
        (s, &v["error"]),
        (StatusCode::CONFLICT, &json!("no_approved_module_record"))
    );
    let broken = approved_module(&repo, "壊れた記録", "AAAA", Some("kiosk-1"));
    let run = put_run(
        &trail,
        broken,
        Some("kiosk-1"),
        now_ms(),
        Some(weak_shots()),
    );
    let (s, v) = post_replace(&repo, None, &[KIOSK], broken, run, false).await;
    assert_eq!(
        (s, &v["error"]),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            &json!("unreadable_record")
        )
    );
    repo.fail_gen.lock().unwrap().push("servable_generations");
    let (s, _) = dry(Some(weak_shots())).await;
    assert_eq!(s, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn replace_proposes_nothing_when_no_shot_fits_or_nothing_improves_and_then_refuses_to_run() {
    let (repo, trail) = trail_repo();
    // 記録の 5 枚が互いに合う (中央値 4)。撮影は 5 枚から離れた所に固まる (入れれば互いに合うが、残す 5 枚と合わない)
    let mut charas: Vec<Vec<u8>> = (0..5).map(|j| seven(20, 100 + j)).collect();
    charas.insert(4, matcher::synth::chara(99));
    let me = approved_module(
        &repo,
        "山田",
        &matcher::enroll_template(&charas).unwrap(),
        Some("kiosk-1"),
    );
    let mut far: Vec<Value> = (0..4)
        .map(|k| json!({ "n": k + 1, "shot": STANDARD.encode(flip(seven(60, 50), 10, 300 + k)) }))
        .collect();
    // 形だけ 0xbdbd で中身の読めない撮影は、入れる候補にならない
    far.push(json!({ "n": 8, "shot": STANDARD.encode([0xbd, 0xbd]) }));
    let run = put_run(&trail, me, Some("kiosk-1"), now_ms(), Some(far.clone()));
    let (s, v) = post_replace(&repo, None, &[KIOSK], me, run, true).await;
    assert_eq!(s, StatusCode::OK);
    // 提案は無くても、どの枚が弱いか (5 枚から外れた 5 枚目) は返す
    assert_eq!(
        (&v["proposal"], &v["reason"]),
        (&Value::Null, &json!("no_fitting_shot"))
    );
    assert_eq!(assert_weakness(&v, 6), 4);
    // 5 枚と合う撮影を足すと、入れられるのはそれだけ。それでは他の回が増えないので提案しない
    far.push(json!({ "n": 9, "shot": STANDARD.encode(seven(20, 60)) }));
    let run = put_run(&trail, me, Some("kiosk-1"), now_ms(), Some(far));
    let (_, v) = post_replace(&repo, None, &[KIOSK], me, run, true).await;
    assert_eq!(
        (&v["proposal"], &v["reason"]),
        (&Value::Null, &json!("no_improvement"))
    );
    assert_eq!(assert_weakness(&v, 6), 4);
    // 撮影・記録は返さない
    let text = v.to_string();
    assert!(!text.contains(&STANDARD.encode(seven(20, 60))));
    // 実行も提案が無ければ 409 で、世代を作らない
    let gens_before = repo.gens.lock().unwrap().len();
    let (s, v) = post_replace(&repo, None, &[KIOSK], me, run, false).await;
    assert_eq!(
        (s, &v["error"], &v["reason"]),
        (
            StatusCode::CONFLICT,
            &json!("no_proposal"),
            &json!("no_improvement")
        )
    );
    assert_eq!(repo.gens.lock().unwrap().len(), gens_before);
}

#[tokio::test]
async fn replace_proposes_nothing_when_no_entry_stands_out_and_then_refuses_to_run() {
    let (repo, trail) = trail_repo();
    // 6 枚とも同じ指 (種 7) を少しずつずらしたもの。診断の撮影も種 7 の近く = どの枚も同じくらい合い、飛び抜けて外れる枚が無い
    let charas: Vec<Vec<u8>> = (0..6).map(|j| seven(20, 100 + j)).collect();
    let me = approved_module(
        &repo,
        "山田",
        &matcher::enroll_template(&charas).unwrap(),
        Some("kiosk-1"),
    );
    let shots: Vec<Value> = (0..4)
        .map(|k| json!({ "n": k + 1, "shot": STANDARD.encode(seven(3, 200 + k)) }))
        .collect();
    let run = put_run(&trail, me, Some("kiosk-1"), now_ms(), Some(shots));
    let (s, v) = post_replace(&repo, None, &[KIOSK], me, run, true).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(
        (&v["proposal"], &v["reason"]),
        (&Value::Null, &json!("no_outlier"))
    );
    // 置き換えないときも、弱い枚と各枚の数は返す (弱い枚は他の枚の中央値から OUTLIER_MARGIN 未満)
    let weak = assert_weakness(&v, 6);
    let mut others: Vec<u64> = (0..6)
        .filter(|&i| i != weak)
        .map(|i| v["entries"][i]["coarse_median"].as_u64().unwrap())
        .collect();
    others.sort_unstable();
    let weak_coarse = v["weak_stats"]["coarse_median"].as_u64().unwrap();
    assert!(
        weak_coarse < others[2] + u64::from(crate::record_replace::OUTLIER_MARGIN),
        "{v}"
    );
    // 実行も提案が無ければ 409 で、世代を作らない
    let gens_before = repo.gens.lock().unwrap().len();
    let (s, v) = post_replace(&repo, None, &[KIOSK], me, run, false).await;
    assert_eq!(
        (s, &v["error"], &v["reason"]),
        (
            StatusCode::CONFLICT,
            &json!("no_proposal"),
            &json!("no_outlier")
        )
    );
    assert_eq!(repo.gens.lock().unwrap().len(), gens_before);
}

#[tokio::test]
async fn replace_run_makes_a_replace_generation_judged_like_a_registration() {
    let (repo, _trail, me, run) = weak_case();
    let (status, v) = post_replace(&repo, None, &[KIOSK], me, run, false).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let g = repo.latest_gen(me);
    assert_eq!(
        v,
        json!({
            "generation_state": "approved", "generation": 2, "generation_id": g.id,
            "weak_index": 3, "pick_shot_n": 4,
            "before": { "passes": 3, "total": 5 }, "after": { "passes": 5, "total": 5 },
        })
    );
    // 本人の記録と合い他の人と合わないので自動承認。端末は診断を送った端末、記録は 4 枚目の位置に種 8 の撮影を入れた 6 枚 (ほかの枚の順は同じ)
    assert_eq!(
        (
            g.origin.as_str(),
            g.status.as_str(),
            g.approval_kind.as_deref(),
            g.registered_device_id.as_deref()
        ),
        ("replace", GEN_APPROVED, Some("auto"), Some("kiosk-1"))
    );
    let mut want = charas_of(&weak_record());
    want[3] = flip(matcher::synth::chara(8), 10, 300);
    assert_eq!(
        charas_of(&g.record),
        charas_of(&matcher::enroll_template(&want).unwrap())
    );
    // 配るときは record_kind = replaced (端末が「その場の記録を残す」設定でも書き直す)
    let (_, list) = get_modules_as(&repo, b"kiosk-1").await;
    let item = list["templates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["employee_id"] == json!(me))
        .unwrap()
        .clone();
    assert_eq!(
        (&item["record_kind"], &item["generation"]),
        (&json!("replaced"), &json!(2))
    );
    assert!(!v.to_string().contains(&g.record));
}

#[tokio::test]
async fn replace_run_waits_for_approval_when_the_new_record_matches_someone_else() {
    let (repo, _trail, me, run) = weak_case();
    // 入れる撮影 (種 8) と合う他の人
    approved_module(
        &repo,
        "他人",
        &template_of_seeds(&[8, 8, 8]),
        Some("kiosk-9"),
    );
    let (status, v) = post_replace(&repo, Some("admin"), &[], me, run, false).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (&v["generation_state"], &v["auto_approve_blocked"]),
        (&json!("pending"), &json!("near_other"))
    );
    let g = repo.latest_gen(me);
    assert_eq!(
        (g.origin.as_str(), g.status.as_str()),
        ("replace", GEN_PENDING)
    );
}

#[tokio::test]
async fn replace_run_without_an_approved_record_of_ones_own_waits_and_its_db_errors() {
    let (repo, trail) = trail_repo();
    // この端末の承認待ちの世代だけを配っている人: 本人の承認済みが無いので判定せず承認待ち (理由は付けない)
    let me = repo.add_employee("山田");
    add_gen(&repo, me, Some("kiosk-1"), &weak_record(), GEN_PENDING);
    let run = put_run(&trail, me, Some("kiosk-1"), now_ms(), Some(weak_shots()));
    let (status, v) = post_replace(&repo, None, &[KIOSK], me, run, false).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["generation_state"], json!("pending"));
    assert!(v.get("auto_approve_blocked").is_none());
    // 作った世代は除いてから続ける (配る記録を元に戻す)
    repo.gens.lock().unwrap().pop();
    // 承認済みの読み出し・世代を作るのが DB の失敗なら 500、乗務員が居なくなっていれば 404
    repo.fail_gen.lock().unwrap().push("approved_generations");
    let (s, _) = post_replace(&repo, None, &[KIOSK], me, run, false).await;
    assert_eq!(s, StatusCode::INTERNAL_SERVER_ERROR);
    repo.fail_gen.lock().unwrap().clear();
    repo.fail_gen.lock().unwrap().push("create_generation");
    let (s, _) = post_replace(&repo, None, &[KIOSK], me, run, false).await;
    assert_eq!(s, StatusCode::INTERNAL_SERVER_ERROR);
    repo.fail_gen.lock().unwrap().clear();
    repo.create_none.store(true, Ordering::SeqCst);
    let (s, v) = post_replace(&repo, None, &[KIOSK], me, run, false).await;
    assert_eq!(
        (s, &v["error"]),
        (StatusCode::NOT_FOUND, &json!("employee_not_found"))
    );
}

// ---- 顔認証の結果 (`POST /vein/face-events`。Refs ippoan/alc-app#975) ----

/// `POST /vein/face-events` (`device` があれば端末の鍵、`role` があればブラウザのログイン)
async fn post_face(
    repo: &Arc<FakeRepo>,
    role: Option<&str>,
    device: Option<&[u8]>,
    body: Value,
) -> (StatusCode, Value) {
    let headers: Vec<(&str, &[u8])> = device.map(|d| ("x-device-id", d)).into_iter().collect();
    call_full(repo, role, &headers, "POST", "/vein/face-events", body).await
}

fn face_body(kind: &str, result: &str, employee_id: Option<Uuid>, at: &str) -> Value {
    json!({ "kind": kind, "result": result, "employee_id": employee_id, "captured_at": at })
}

#[tokio::test]
async fn face_event_is_saved_from_registered_devices_admins_and_managers_only() {
    let repo = Arc::new(FakeRepo::default());
    let yamada = repo.add_employee("山田");
    let at = "2026-12-12T00:30:00Z";
    // 端末でもなく、管理者・運行管理者でもないブラウザは 403
    for role in [None, Some("driver")] {
        let (s, v) = post_face(
            &repo,
            role,
            None,
            face_body("auth", "match", Some(yamada), at),
        )
        .await;
        assert_eq!(
            (s, &v["error"]),
            (StatusCode::FORBIDDEN, &json!("forbidden"))
        );
    }
    // 端末 (未知の項目は無視。画面の名前と URL は合わなければ捨てる)
    let mut body = face_body("auth", "nomatch", Some(yamada), at);
    body["reason"] = json!("low_similarity");
    body["best_similarity"] = json!(0.414);
    body["screen"] = json!("kiosk");
    body["page_url"] = json!("/tenko?x=1");
    body["photo_url"] = json!("https://photos.example/face/1.jpg");
    body["unknown"] = json!({ "a": 1 });
    let (s, v) = post_face(&repo, None, Some(b"kiosk-1"), body).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    // 管理者・運行管理者のブラウザ (端末なし)。画面の名前が形に合わなければ捨てる
    let mut body = face_body("enroll", "success", Some(yamada), at);
    body["screen"] = json!("Bad Screen");
    body["page_url"] = json!("no-slash");
    for role in ["admin", "manager"] {
        let (s, _) = post_face(&repo, Some(role), None, body.clone()).await;
        assert_eq!(s, StatusCode::CREATED);
    }
    // 本人の無い照合も受ける (誰として始めたか分からないまま終わった回)
    let (s, _) = post_face(
        &repo,
        None,
        Some(b"kiosk-1"),
        face_body("auth", "nomatch", None, at),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);
    let saved = repo.face_events.lock().unwrap();
    assert_eq!(saved.len(), 4);
    let first = &saved[0];
    assert_eq!(first.0, Uuid::nil());
    assert_eq!(
        first.2,
        NewFaceEvent {
            device_id: Some("kiosk-1".into()),
            employee_id: Some(yamada),
            kind: "auth".into(),
            result: "nomatch".into(),
            reason: Some("low_similarity".into()),
            best_similarity: Some(0.414),
            photo_url: Some("https://photos.example/face/1.jpg".into()),
            screen: Some("kiosk".into()),
            page_url: Some("/tenko?x=1".into()),
            captured_at: at.parse().unwrap(),
        }
    );
    assert_eq!(
        (
            saved[1].2.device_id.as_deref(),
            saved[1].2.screen.as_deref(),
            saved[1].2.page_url.as_deref()
        ),
        (None, None, None)
    );
}

#[tokio::test]
async fn face_event_rejects_bad_shapes_unknown_employees_and_db_errors() {
    let repo = Arc::new(FakeRepo::default());
    let yamada = repo.add_employee("山田");
    let at = "2026-12-12T00:30:00Z";
    let device = Some(b"kiosk-1".as_slice());
    let mut bad_reason = face_body("auth", "nomatch", Some(yamada), at);
    bad_reason["reason"] = json!("sleepy");
    let mut bad_similarity = face_body("auth", "nomatch", Some(yamada), at);
    bad_similarity["best_similarity"] = json!(1.5);
    for body in [
        face_body("auth", "success", Some(yamada), at),
        face_body("enroll", "match", Some(yamada), at),
        face_body("login", "match", Some(yamada), at),
        face_body("enroll", "failure", None, at),
        bad_reason,
        bad_similarity,
    ] {
        let (s, v) = post_face(&repo, None, device, body.clone()).await;
        assert_eq!(
            (s, &v["error"]),
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                &json!("invalid_face_event")
            ),
            "{body}"
        );
    }
    // 他のテナント・居ない社員の ID は 422
    let (s, v) = post_face(
        &repo,
        None,
        device,
        face_body("auth", "nomatch", Some(Uuid::new_v4()), at),
    )
    .await;
    assert_eq!(
        (s, &v["error"]),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            &json!("employee_not_found")
        )
    );
    assert!(repo.face_events.lock().unwrap().is_empty());
    // 社員の確かめ・保存が DB エラーなら 500
    repo.fail_shot_methods
        .lock()
        .unwrap()
        .push("enroll_report_context");
    let (s, _) = post_face(
        &repo,
        None,
        device,
        face_body("auth", "match", Some(yamada), at),
    )
    .await;
    assert_eq!(s, StatusCode::INTERNAL_SERVER_ERROR);
    repo.fail_shot_methods.lock().unwrap().clear();
    repo.fail_shot_methods
        .lock()
        .unwrap()
        .push("insert_face_event");
    let (s, _) = post_face(
        &repo,
        None,
        device,
        face_body("auth", "match", Some(yamada), at),
    )
    .await;
    assert_eq!(s, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(repo.face_events.lock().unwrap().is_empty());
}

#[tokio::test]
async fn face_mismatch_alert_mails_from_the_second_nomatch_on_the_same_device() {
    let (repo, mailer) = alert_repo();
    let yamada = repo.add_employee("山田 太郎");
    let device = Some(b"kiosk-1".as_slice());
    let nomatch = |employee: Option<Uuid>, reason: &str, similarity: Value, at: &str| {
        let mut b = face_body("auth", "nomatch", employee, at);
        b["reason"] = json!(reason);
        b["best_similarity"] = similarity;
        b
    };
    // 1 回目は送らない。通った回・別の端末・ブラウザの不一致は数えない
    post_face(
        &repo,
        None,
        device,
        nomatch(
            Some(yamada),
            "low_similarity",
            json!(0.412),
            "2026-12-12T01:00:00Z",
        ),
    )
    .await;
    post_face(
        &repo,
        None,
        device,
        face_body("auth", "match", Some(yamada), "2026-12-12T01:01:00Z"),
    )
    .await;
    post_face(
        &repo,
        None,
        Some(b"kiosk-2"),
        nomatch(None, "no_face", Value::Null, "2026-12-12T01:02:00Z"),
    )
    .await;
    post_face(
        &repo,
        Some("admin"),
        None,
        nomatch(None, "no_face", Value::Null, "2026-12-12T01:02:00Z"),
    )
    .await;
    assert!(mailer.sent.lock().unwrap().is_empty());
    // 10 分以内の 2 回目で 1 通。理由と一致度を書く。本人の無い回は「誰として始めたか分からない」
    let (s, _) = post_face(
        &repo,
        None,
        device,
        nomatch(None, "cancelled", Value::Null, "2026-12-12T01:05:00Z"),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);
    let sent = mailer.sent.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].subject, "顔認証の不一致が続いています (kiosk-1)");
    assert_eq!(
        sent[0].body,
        "端末 kiosk-1 で、顔認証の不一致が 10 分以内に 2 回ありました。\n\n\
         ・10:00:00 山田 太郎 さん (顔が合わない・一致度 41%)\n\
         ・10:05:00 誰として始めたか分からない (× で中止・一致度 -)\n\n\
         詳しくは翌朝の日報に載ります。\n"
    );
}

#[tokio::test]
async fn face_enroll_mails_the_result_to_the_report_recipients() {
    let (repo, mailer) = alert_repo();
    let yamada = repo.add_employee("山田");
    let at = "2026-12-12T00:30:00Z";
    // 端末から (端末名を引く) の成功・端末名の引き手が無い端末からの成功・管理画面からの失敗
    let labels: SharedDeviceLabels = Arc::new(FakeLabels {
        names: Some(vec![("kiosk-1", "事務所")]),
        ..Default::default()
    });
    *repo.labels.lock().unwrap() = Some(labels);
    post_face(
        &repo,
        None,
        Some(b"kiosk-1"),
        face_body("enroll", "success", Some(yamada), at),
    )
    .await;
    *repo.labels.lock().unwrap() = None;
    post_face(
        &repo,
        None,
        Some(b"kiosk-2"),
        face_body("enroll", "success", Some(yamada), at),
    )
    .await;
    let mut failed = face_body("enroll", "failure", Some(yamada), at);
    failed["reason"] = json!("liveness_timeout");
    post_face(&repo, Some("admin"), None, failed.clone()).await;
    {
        let sent = mailer.sent.lock().unwrap();
        let subjects: Vec<&str> = sent.iter().map(|m| m.subject.as_str()).collect();
        assert_eq!(
            subjects,
            [
                "顔の登録: 山田 さん 成功 (端末 事務所)",
                "顔の登録: 山田 さん 成功 (端末 kiosk-2)",
                "顔の登録: 山田 さん 失敗 (管理画面)",
            ]
        );
        assert!(sent[2]
            .body
            .ends_with("結果: 失敗\n理由: まばたきの確認が時間切れ\n"));
    }
    // 宛先が無い・送り手が無いときは送らずに保存だけ
    repo.recipients.lock().unwrap().clear();
    let (s, _) = post_face(&repo, Some("admin"), None, failed.clone()).await;
    assert_eq!(s, StatusCode::CREATED);
    *repo.mailer.lock().unwrap() = None;
    let (s, _) = post_face(&repo, Some("admin"), None, failed).await;
    assert_eq!(s, StatusCode::CREATED);
    assert_eq!(mailer.sent.lock().unwrap().len(), 3);
    assert_eq!(repo.face_events.lock().unwrap().len(), 5);
}

#[tokio::test]
async fn auth_log_lists_face_events_with_method_similarity_and_photo_url() {
    let repo = Arc::new(FakeRepo::default());
    let yamada = repo.add_employee("山田");
    let now = Utc::now().to_rfc3339();
    let mut body = face_body("auth", "nomatch", Some(yamada), &now);
    body["reason"] = json!("low_similarity");
    body["best_similarity"] = json!(0.5);
    body["photo_url"] = json!("https://photos.example/face/2.jpg");
    let (_, posted) = post_face(&repo, None, Some(b"kiosk-1"), body).await;
    let (s, v) = call_as(&repo, Some("admin"), "GET", "/vein/auth-log", json!(null)).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let e = &v["entries"][0];
    assert_eq!(e["id"], posted["id"]);
    assert_eq!(
        (
            &e["method"],
            &e["kind"],
            &e["module_result"],
            &e["reason"],
            &e["best_similarity"],
            &e["photo_url"],
            &e["employee_name"],
        ),
        (
            &json!("face"),
            &json!("auth"),
            &json!("nomatch"),
            &json!("low_similarity"),
            &json!(0.5),
            &json!("https://photos.example/face/2.jpg"),
            &json!("山田"),
        )
    );
}
