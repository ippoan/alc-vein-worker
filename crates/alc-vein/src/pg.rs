//! `VeinTemplatesRepository` の tokio-postgres 実装 (Refs ippoan/rust-alc-api#723)。直下の worker と
//! 組み込みの PostgreSQL に流すテスト (`tests/sql_db.rs`) が、同じこの実装を使う。**接続は持たない** (張るのは worker とテスト)。
//!
//! SQL は [`crate::repo::sql`] の定数だけを、共通 crate `alc-worker-db` の [`TenantTx`] が出す
//! **型付きの名前なしの文** (`query_typed` 系・`execute_typed`) で流す。名前付き prepared statement は
//! Hyperdrive 経由で接続が切れるので使わない (`TenantTx` に口が無い)。引数の型の並びが書かれるのは、
//! 下の自由関数の 1 か所だけ (`$n` の意味は `repo::sql` の各定数の doc)。
//!
//! ## RLS (trait のメソッド 1 回 = 1 トランザクション)
//!
//! [`PgVeinTemplates`] の各メソッドは `PgClient::tenant_tx` を 1 回開く。順は `BEGIN` →
//! `alc_worker_db::SET_TENANT` (`set_config('app.current_tenant_id', $1, true)` と search_path) → 自由関数 →
//! `COMMIT`。自由関数は [`TenantTx`] を取るので、テナントを設定していない transaction では呼べない
//! (`TenantTx` は `tenant_tx` の中でしか手に入らない)。戻り値は `TxOutput` (owned な型) に限られ、
//! `Row` を transaction の外へは持ち出せない。

use alc_core_wasm::DbError;
use alc_worker_db::{PgClient, TenantTx, TxOutput};
use chrono::{DateTime, Utc};
use futures_util::lock::Mutex;
use serde_json::json;
use tokio_postgres::types::Type;
use uuid::Uuid;

use crate::auth_log::AuthLogEntry;
use crate::auth_shots::{
    AuthShotStatus, Candidate, Judgment, NewAuthShot, StoredJudgment, StoredShot,
};
use crate::face_events::{self, FaceReportEvent};
use crate::repo::{
    sql, ApprovalItem, ApproveByEmployee, Approver, BaseTrimInfo, BiometricConsentItem,
    CollisionNotice, ConsentExclusionItem, CreatedGeneration, DeviceExclusionItem, GenApproval,
    GenSelector, GenerationNote, GenerationRow, GenerationTrim, NewFaceEvent, NewGeneration,
    NewMatchEvent, NewStudyCheckEvent, NewSyncReport, NoteCount, NoteSearch, PendingModuleItem,
    RecordTrimItem, RevokeOutcome, SyncReportRow, VeinTemplateRow, VeinTemplatesRepository,
    APPROVAL_ADMIN, APPROVAL_MANAGER, GEN_APPROVED, GEN_PENDING, GEN_REVOKED, ORIGIN_REGISTER,
};
use crate::report::{self, Enrolled, Facts, Mismatch, Other, Owner, REPORT_GROUP};
use crate::report_events::{self, MatchEvent, ShotLog, StudyEvent};
use crate::routes::{record_count, record_hash};

impl TxOutput for VeinTemplateRow {}
impl TxOutput for ApprovalItem {}
impl TxOutput for GenerationRow {}
impl TxOutput for GenerationTrim {}
impl TxOutput for CreatedGeneration {}
impl TxOutput for RevokeOutcome {}
impl TxOutput for GenerationNote {}
impl TxOutput for NoteCount {}
impl TxOutput for PendingModuleItem {}
impl TxOutput for ApproveByEmployee {}
impl TxOutput for StoredShot {}
impl TxOutput for AuthShotStatus {}
impl TxOutput for AuthLogEntry {}
impl TxOutput for CollisionNotice {}
impl TxOutput for crate::mismatch_alert::Decision {}
impl TxOutput for crate::capture_mark_alert::Decision {}
impl TxOutput for crate::enroll_report::Context {}
impl TxOutput for DeviceExclusionItem {}
impl TxOutput for BiometricConsentItem {}
impl TxOutput for ConsentExclusionItem {}
impl TxOutput for SyncReportRow {}
impl TxOutput for RecordTrimItem {}

/// [`sql::UPSERT`] → (行を返したときだけ) [`sql::INSERT_ENROLL_EVENT`] を、渡された 1 つの transaction の中で
/// 続けて流す (テンプレートと登録の履歴がずれない)。`Ok(None)` = そのテナントに生きている乗務員が居ない (履歴も書かない)。
pub async fn upsert(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    template: &str,
    format: &str,
    registered_device_id: Option<&str>,
) -> Result<Option<DateTime<Utc>>, tokio_postgres::Error> {
    let row = tx
        .query_typed_opt(
            sql::UPSERT,
            &[
                (&tenant_id, Type::UUID),
                (&employee_id, Type::UUID),
                (&template, Type::TEXT),
                (&format, Type::TEXT),
                (&registered_device_id, Type::TEXT),
            ],
        )
        .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    tx.execute_typed(
        sql::INSERT_ENROLL_EVENT,
        &[
            (&tenant_id, Type::UUID),
            (&employee_id, Type::UUID),
            (&registered_device_id, Type::TEXT),
        ],
    )
    .await?;
    Ok(Some(row.get(0)))
}

/// [`sql::LIST`]。
pub async fn list(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    format: &str,
) -> Result<Vec<VeinTemplateRow>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            sql::LIST,
            &[(&tenant_id, Type::UUID), (&format, Type::TEXT)],
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|r| VeinTemplateRow {
            id: r.get(0),
            employee_id: r.get(1),
            name: r.get(2),
            template: r.get(3),
            updated_at: r.get(4),
            registered_device_id: r.get(5),
        })
        .collect())
}

/// 基の記録から本を抜いた跡 (列は `base` から 抜いた本の位置・抜いた時刻・抜いた管理者の順)。抜いていなければ `None`。
fn base_trim_info(r: &tokio_postgres::Row, base: usize) -> Option<BaseTrimInfo> {
    let indexes: Option<Vec<i32>> = r.get(base);
    let at: Option<DateTime<Utc>> = r.get(base + 1);
    indexes
        .zip(at)
        .map(|(removed_indexes, trimmed_at)| BaseTrimInfo {
            removed_indexes,
            trimmed_at,
            trimmed_by_user_id: r.get(base + 2),
        })
}

/// [`sql::UPDATE_LEARNED`]。`Ok(true)` = 1 行書いた。
pub async fn update_learned(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    id: Uuid,
    template: &str,
    read_updated_at: DateTime<Utc>,
) -> Result<bool, tokio_postgres::Error> {
    let n = tx
        .execute_typed(
            sql::UPDATE_LEARNED,
            &[
                (&tenant_id, Type::UUID),
                (&id, Type::UUID),
                (&template, Type::TEXT),
                (&read_updated_at, Type::TIMESTAMPTZ),
            ],
        )
        .await?;
    Ok(n == 1)
}

/// [`sql::INSERT_DEVICE_RECORD_HISTORY`] を `rows` (kind, 記録) の 1 行ずつ。
pub async fn append_device_record_history(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    device_id: &str,
    rows: &[(&'static str, String)],
) -> Result<(), tokio_postgres::Error> {
    for (kind, record) in rows {
        insert_history(tx, tenant_id, employee_id, device_id, kind, record).await?;
    }
    Ok(())
}

/// [`sql::INSERT_DEVICE_RECORD_HISTORY`] の 1 行。
async fn insert_history(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    device_id: &str,
    kind: &str,
    record: &str,
) -> Result<(), tokio_postgres::Error> {
    tx.execute_typed(
        sql::INSERT_DEVICE_RECORD_HISTORY,
        &[
            (&tenant_id, Type::UUID),
            (&employee_id, Type::UUID),
            (&device_id, Type::TEXT),
            (&kind, Type::TEXT),
            (&record, Type::TEXT),
        ],
    )
    .await?;
    Ok(())
}

/// [`sql::LIST_DEVICE_RECORD_HISTORY`]。
pub async fn list_device_record_history(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    device_id: &str,
    kind: &str,
    limit: i64,
) -> Result<Vec<String>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            sql::LIST_DEVICE_RECORD_HISTORY,
            &[
                (&tenant_id, Type::UUID),
                (&employee_id, Type::UUID),
                (&device_id, Type::TEXT),
                (&kind, Type::TEXT),
                (&limit, Type::INT8),
            ],
        )
        .await?;
    Ok(rows.into_iter().map(|r| r.get(0)).collect())
}

/// [`sql::INSERT_AUTH_SHOT`] → [`sql::INSERT_AUTH_JUDGMENT`] (method ごとに 1 行) を、渡された 1 つの transaction の中で続けて流す。
/// `Ok(false)` = 生きている乗務員が居ない (どちらも書かない)。
pub async fn insert_auth_shot(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    shot: &NewAuthShot,
    judgments: &[Judgment],
) -> Result<bool, tokio_postgres::Error> {
    let n = tx
        .execute_typed(
            sql::INSERT_AUTH_SHOT,
            &[
                (&shot.id, Type::UUID),
                (&tenant_id, Type::UUID),
                (&shot.employee_id, Type::UUID),
                (&shot.device_id, Type::TEXT),
                (&shot.firmware, Type::TEXT),
                (&shot.module_result, Type::TEXT),
                (&shot.module_slot, Type::INT4),
                (&shot.module_hit, Type::TEXT),
                (&shot.module_score, Type::INT4),
                (&shot.module_thresholds, Type::INT4_ARRAY),
                (&shot.shot_kind, Type::TEXT),
                (&shot.shot_encrypted, Type::TEXT),
                (&shot.captured_at, Type::TIMESTAMPTZ),
                (&shot.pick, Type::TEXT),
                (&shot.enroll_encrypted, Type::TEXT),
                (&shot.module_via, Type::TEXT),
                (&shot.module_rule, Type::TEXT),
                (&shot.module_fv_slot, Type::INT4),
                (&shot.module_fp_slot, Type::INT4),
                (&shot.module_fv_score, Type::INT4),
                (&shot.module_fv_employee_id, Type::UUID),
                (&shot.module_fp_employee_id, Type::UUID),
            ],
        )
        .await?;
    if n == 0 {
        return Ok(false);
    }
    for judgment in judgments {
        insert_judgment(tx, tenant_id, shot.id, judgment).await?;
    }
    Ok(true)
}

/// [`sql::INSERT_AUTH_JUDGMENT`]。candidates は JSON の文字列にして渡す (SQL 側で jsonb にする)。
pub async fn insert_judgment(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    shot_id: Uuid,
    judgment: &Judgment,
) -> Result<(), tokio_postgres::Error> {
    let candidates = json!(judgment.candidates).to_string();
    tx.execute_typed(
        sql::INSERT_AUTH_JUDGMENT,
        &[
            (&tenant_id, Type::UUID),
            (&shot_id, Type::UUID),
            (&judgment.logic_version, Type::TEXT),
            (&judgment.method, Type::TEXT),
            (&judgment.result, Type::TEXT),
            (&judgment.matched_employee_id, Type::UUID),
            (&candidates, Type::TEXT),
            (&judgment.error, Type::TEXT),
            (&judgment.elapsed_us, Type::INT4),
        ],
    )
    .await?;
    Ok(())
}

/// [`sql::LIST_AUTH_SHOTS`]。
pub async fn list_auth_shots(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    since: Option<DateTime<Utc>>,
    limit: i64,
) -> Result<Vec<StoredShot>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            sql::LIST_AUTH_SHOTS,
            &[
                (&tenant_id, Type::UUID),
                (&since, Type::TIMESTAMPTZ),
                (&limit, Type::INT8),
            ],
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|r| StoredShot {
            id: r.get(0),
            employee_id: r.get(1),
            device_id: r.get(2),
            shot_encrypted: r.get(3),
            enroll_encrypted: r.get(4),
            pick: r.get(5),
            created_at: r.get(6),
        })
        .collect())
}

/// [`sql::LIST_AUTH_SHOT_STATUS`]。判定の列は、判定の行が無ければ全部 NULL (= `judgment: None`)。
pub async fn list_auth_shot_status(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    limit: i64,
) -> Result<Vec<AuthShotStatus>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            sql::LIST_AUTH_SHOT_STATUS,
            &[(&tenant_id, Type::UUID), (&limit, Type::INT8)],
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|r| {
            let judgment = stored_judgment(&r, 14);
            let judgment_top10 = stored_judgment(&r, 22);
            AuthShotStatus {
                id: r.get(0),
                employee_id: r.get(1),
                employee_name: r.get(35),
                device_id: r.get(2),
                firmware: r.get(3),
                module_result: r.get(4),
                module_slot: r.get(5),
                module_hit: r.get(6),
                module_score: r.get(7),
                module_thresholds: r.get(8),
                pick: r.get(9),
                shot_kind: r.get(10),
                captured_at: r.get(11),
                created_at: r.get(12),
                has_enroll_snapshot: r.get(13),
                module_via: r.get(30),
                module_rule: r.get(31),
                module_fv_slot: r.get(32),
                module_fp_slot: r.get(33),
                module_fv_score: r.get(34),
                judgment,
                judgment_top10,
            }
        })
        .collect())
}

/// 判定の 8 列 (logic_version から created_at) を `base` 列目から読む。LEFT JOIN で行が無ければ全部 NULL (= `None`)。
fn stored_judgment(r: &tokio_postgres::Row, base: usize) -> Option<StoredJudgment> {
    r.get::<_, Option<String>>(base)
        .map(|logic_version| StoredJudgment {
            judgment: Judgment {
                logic_version,
                method: r.get(base + 1),
                result: r.get(base + 2),
                matched_employee_id: r.get(base + 3),
                candidates: serde_json::from_str::<Vec<Candidate>>(&r.get::<_, String>(base + 4))
                    .unwrap_or_default(),
                error: r.get(base + 5),
                elapsed_us: r.get(base + 6),
            },
            created_at: r.get(base + 7),
        })
}

/// [`sql::LIST_AUTH_LOG`]。`device_name` は空 (口で埋める)。
pub async fn list_auth_log(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    device_id: Option<String>,
    limit: i64,
) -> Result<Vec<AuthLogEntry>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            sql::LIST_AUTH_LOG,
            &[
                (&tenant_id, Type::UUID),
                (&from, Type::TIMESTAMPTZ),
                (&to, Type::TIMESTAMPTZ),
                (&device_id, Type::TEXT),
                (&limit, Type::INT8),
            ],
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|r| AuthLogEntry {
            id: r.get(19),
            at: r.get(0),
            device_id: r.get(1),
            device_name: String::new(),
            employee_id: r.get(2),
            employee_name: r.get(3),
            module_result: r.get(4),
            kind: r.get(5),
            mode: r.get(6),
            via: r.get(7),
            hit_employee_id: r.get(8),
            hit_employee_name: r.get(9),
            reason: r.get(10),
            outcome: r.get(11),
            shots: r.get(12),
            kept: r.get(13),
            page_url: r.get(14),
            screen: r.get(15),
            method: r.get(16),
            best_similarity: r.get(17),
            photo_url: r.get(18),
        })
        .collect())
}

/// [`sql::INSERT_ENROLL_REPORT`]。
pub async fn insert_enroll_report(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    device_id: &Option<String>,
    r: &crate::enroll_report::Report,
) -> Result<(), tokio_postgres::Error> {
    tx.execute_typed(
        sql::INSERT_ENROLL_REPORT,
        &[
            (&tenant_id, Type::UUID),
            (device_id, Type::TEXT),
            (&r.employee_id, Type::UUID),
            (&r.result, Type::TEXT),
            (&r.reason, Type::TEXT),
            (&r.shots, Type::INT8),
            (&r.kept, Type::INT8),
            (&r.line, Type::TEXT),
            (&r.outcome, Type::TEXT),
            (&r.others_skipped, Type::INT8),
        ],
    )
    .await?;
    Ok(())
}

/// [`sql::PURGE_AUTH_SHOTS`]。消した行数。
pub async fn purge_auth_shots(tx: &TenantTx<'_>) -> Result<i64, tokio_postgres::Error> {
    let row = tx.query_typed_one(sql::PURGE_AUTH_SHOTS, &[]).await?;
    Ok(row.get(0))
}

/// [`sql::INSERT_MATCH_EVENT`]。
pub async fn insert_match_event(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    e: &NewMatchEvent,
) -> Result<(), tokio_postgres::Error> {
    tx.execute_typed(
        sql::INSERT_MATCH_EVENT,
        &[
            (&tenant_id, Type::UUID),
            (&e.device_id, Type::TEXT),
            (&e.firmware, Type::TEXT),
            (&e.mode, Type::TEXT),
            (&e.expected_employee_id, Type::UUID),
            (&e.result, Type::TEXT),
            (&e.slot, Type::INT4),
            (&e.slot_employee_id, Type::UUID),
            (&e.via, Type::TEXT),
            (&e.rule, Type::TEXT),
            (&e.score, Type::INT4),
            (&e.threshold, Type::INT4),
            (&e.thresholds, Type::INT4_ARRAY),
            (&e.fv_slot, Type::INT4),
            (&e.fp_slot, Type::INT4),
            (&e.fv_score, Type::INT4),
            (&e.learned_slot, Type::INT4),
            (&e.gray, Type::INT4),
            (&e.ir, Type::INT4),
            (&e.frames, Type::INT4),
            (&e.xg, Type::INT4),
            (&e.ident_ms, Type::INT4),
            (&e.error, Type::TEXT),
            (&e.captured_at, Type::TIMESTAMPTZ),
            (&e.bh, Type::INT4),
            (&e.bl, Type::INT4),
            (&e.page_url, Type::TEXT),
            (&e.screen, Type::TEXT),
            (&e.photo_url, Type::TEXT),
        ],
    )
    .await?;
    Ok(())
}

/// [`sql::INSERT_STUDY_CHECK_EVENT`]。
pub async fn insert_study_check_event(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    e: &NewStudyCheckEvent,
) -> Result<(), tokio_postgres::Error> {
    tx.execute_typed(
        sql::INSERT_STUDY_CHECK_EVENT,
        &[
            (&tenant_id, Type::UUID),
            (&e.device_id, Type::TEXT),
            (&e.slot, Type::INT4),
            (&e.employee_id, Type::UUID),
            (&e.keep, Type::BOOL),
            (&e.learned, Type::INT4),
            (&e.passed, Type::INT4),
            (&e.owner_failed, Type::INT4),
            (&e.others_matched, Type::INT4),
            (&e.kept, Type::INT4),
        ],
    )
    .await?;
    Ok(())
}

/// [`sql::PURGE_MATCH_EVENTS`]。消した行数 (4 表の合計。顔認証は alc-migrations 253)。
pub async fn purge_match_events(tx: &TenantTx<'_>) -> Result<i64, tokio_postgres::Error> {
    let row = tx.query_typed_one(sql::PURGE_MATCH_EVENTS, &[]).await?;
    Ok(row.get(0))
}

/// [`face_events::sql::INSERT`]。足した行の id。
pub async fn insert_face_event(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    e: &NewFaceEvent,
) -> Result<Uuid, tokio_postgres::Error> {
    let row = tx
        .query_typed_one(
            face_events::sql::INSERT,
            &[
                (&tenant_id, Type::UUID),
                (&e.device_id, Type::TEXT),
                (&e.employee_id, Type::UUID),
                (&e.kind, Type::TEXT),
                (&e.result, Type::TEXT),
                (&e.reason, Type::TEXT),
                (&e.best_similarity, Type::FLOAT4),
                (&e.photo_url, Type::TEXT),
                (&e.screen, Type::TEXT),
                (&e.page_url, Type::TEXT),
                (&e.captured_at, Type::TIMESTAMPTZ),
            ],
        )
        .await?;
    Ok(row.get(0))
}

/// [`report::sql::TENANTS`]。
pub async fn report_tenants(tx: &TenantTx<'_>) -> Result<Vec<Uuid>, tokio_postgres::Error> {
    let rows = tx.query_typed(report::sql::TENANTS, &[]).await?;
    Ok(rows.iter().map(|r| r.get(0)).collect())
}

/// [`report::sql::RECIPIENTS`]: グループ [`REPORT_GROUP`] の使える宛先 (空白だけの email は落とし、同じ email は 1 つ。並びは辞書順)。
/// 日報 ([`report_facts`]) と重複の通知 ([`claim_collision_notice`]) が使う。
pub async fn recipients(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
) -> Result<Vec<String>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            report::sql::RECIPIENTS,
            &[(&REPORT_GROUP, Type::TEXT), (&tenant_id, Type::UUID)],
        )
        .await?;
    let mut emails: Vec<String> = rows
        .iter()
        .filter_map(|r| r.get::<_, Option<String>>(0))
        .filter(|e| !e.trim().is_empty())
        .collect();
    // 同じ email の宛先が 2 つ在っても 1 通
    emails.sort();
    emails.dedup();
    Ok(emails)
}

/// 登録の結果のメールの材料: [`sql::EMPLOYEE_NAMES`] で氏名 → [`recipients`] ([`crate::enroll_report`])。
pub async fn enroll_report_context(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    ids: &[Uuid],
) -> Result<crate::enroll_report::Context, tokio_postgres::Error> {
    let ids = ids.to_vec();
    let names: Vec<(Uuid, String)> = tx
        .query_typed(
            sql::EMPLOYEE_NAMES,
            &[(&tenant_id, Type::UUID), (&ids, Type::UUID_ARRAY)],
        )
        .await?
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    let emails = recipients(tx, tenant_id).await?;
    Ok(crate::enroll_report::Context { names, emails })
}

/// 重複の通知を送ってよいか: [`sql::EMPLOYEE_NAMES`] で 2 人の氏名 → [`recipients`] → [`sql::CLAIM_COLLISION_NOTICE`] の印
/// (→ `enrolling_capture` があれば [`sql::SET_ENROLLING_CAPTURE`])。
/// 宛先が無ければ印を付けない (グループを作った後の初回を止めない)。
pub async fn claim_collision_notice(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    enrolling_employee_id: Uuid,
    colliding_employee_id: Uuid,
    device_id: &str,
    enrolling_capture: Option<&str>,
) -> Result<CollisionNotice, tokio_postgres::Error> {
    let ids = vec![enrolling_employee_id, colliding_employee_id];
    let names: Vec<(Uuid, String)> = tx
        .query_typed(
            sql::EMPLOYEE_NAMES,
            &[(&tenant_id, Type::UUID), (&ids, Type::UUID_ARRAY)],
        )
        .await?
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    let name_of = |id: Uuid| names.iter().find(|(e, _)| *e == id).map(|(_, n)| n.clone());
    let (Some(enrolling_name), Some(colliding_name)) = (
        name_of(enrolling_employee_id),
        name_of(colliding_employee_id),
    ) else {
        return Ok(CollisionNotice::UnknownEmployee);
    };
    let emails = recipients(tx, tenant_id).await?;
    if emails.is_empty() {
        return Ok(CollisionNotice::NoRecipients);
    }
    let claimed = tx
        .query_typed_opt(
            sql::CLAIM_COLLISION_NOTICE,
            &[
                (&tenant_id, Type::UUID),
                (&enrolling_employee_id, Type::UUID),
                (&colliding_employee_id, Type::UUID),
                (&device_id, Type::TEXT),
            ],
        )
        .await?;
    // 送らない回 (24 時間の間引き) でも、撮り直した 1 本は最新に差し替える
    if let Some(capture) = enrolling_capture {
        tx.execute_typed(
            sql::SET_ENROLLING_CAPTURE,
            &[
                (&tenant_id, Type::UUID),
                (&enrolling_employee_id, Type::UUID),
                (&colliding_employee_id, Type::UUID),
                (&device_id, Type::TEXT),
                (&capture, Type::TEXT),
            ],
        )
        .await?;
    }
    Ok(match claimed {
        Some(_) => CollisionNotice::Send {
            enrolling_name,
            colliding_name,
            emails,
        },
        None => CollisionNotice::Throttled,
    })
}

/// [`sql::UPSERT_DEVICE_EXCLUSION`]。`Ok(None)` = 生きている社員が居ない。
pub async fn upsert_device_exclusion(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    device_id: &str,
    excluded_by_user_id: Uuid,
    reason: Option<&str>,
) -> Result<Option<(Uuid, DateTime<Utc>)>, tokio_postgres::Error> {
    let row = tx
        .query_typed_opt(
            sql::UPSERT_DEVICE_EXCLUSION,
            &[
                (&tenant_id, Type::UUID),
                (&employee_id, Type::UUID),
                (&device_id, Type::TEXT),
                (&excluded_by_user_id, Type::UUID),
                (&reason, Type::TEXT),
            ],
        )
        .await?;
    Ok(row.map(|r| (r.get(0), r.get(1))))
}

/// [`sql::LIST_DEVICE_EXCLUSIONS`]。
pub async fn list_device_exclusions(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
) -> Result<Vec<DeviceExclusionItem>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(sql::LIST_DEVICE_EXCLUSIONS, &[(&tenant_id, Type::UUID)])
        .await?;
    Ok(rows
        .into_iter()
        .map(|r| DeviceExclusionItem {
            id: r.get(0),
            employee_id: r.get(1),
            name: r.get(2),
            device_id: r.get(3),
            excluded_at: r.get(4),
            excluded_by_user_id: r.get(5),
            reason: r.get(6),
        })
        .collect())
}

/// [`sql::DELETE_DEVICE_EXCLUSION`]。`Ok(true)` = 1 行消した。
pub async fn delete_device_exclusion(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    id: Uuid,
) -> Result<bool, tokio_postgres::Error> {
    let n = tx
        .execute_typed(
            sql::DELETE_DEVICE_EXCLUSION,
            &[(&tenant_id, Type::UUID), (&id, Type::UUID)],
        )
        .await?;
    Ok(n == 1)
}

/// [`sql::EXCLUDED_ON_DEVICE`]。
pub async fn excluded_on_device(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    device_id: &str,
) -> Result<Vec<Uuid>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            sql::EXCLUDED_ON_DEVICE,
            &[(&tenant_id, Type::UUID), (&device_id, Type::TEXT)],
        )
        .await?;
    Ok(rows.iter().map(|r| r.get(0)).collect())
}

/// [`sql::INSERT_BIOMETRIC_CONSENT`]。`Ok(false)` = 生きている社員が居ない。
pub async fn insert_biometric_consent(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    consent_version: &str,
    device_id: Option<&str>,
) -> Result<bool, tokio_postgres::Error> {
    let row = tx
        .query_typed_opt(
            sql::INSERT_BIOMETRIC_CONSENT,
            &[
                (&tenant_id, Type::UUID),
                (&employee_id, Type::UUID),
                (&consent_version, Type::TEXT),
                (&device_id, Type::TEXT),
            ],
        )
        .await?;
    Ok(row.is_some())
}

/// [`sql::LIST_BIOMETRIC_CONSENTS`]。
pub async fn list_biometric_consents(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Option<Uuid>,
    limit: i64,
) -> Result<Vec<BiometricConsentItem>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            sql::LIST_BIOMETRIC_CONSENTS,
            &[
                (&tenant_id, Type::UUID),
                (&employee_id, Type::UUID),
                (&limit, Type::INT8),
            ],
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|r| BiometricConsentItem {
            id: r.get(0),
            employee_id: r.get(1),
            code: r.get(2),
            name: r.get(3),
            consent_version: r.get(4),
            agreed_at: r.get(5),
            device_id: r.get(6),
        })
        .collect())
}

/// [`sql::INSERT_CONSENT_EXCLUSION`]。`Ok(false)` = 生きている社員が居ない。
pub async fn insert_consent_exclusion(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    excluded_by: Uuid,
) -> Result<bool, tokio_postgres::Error> {
    let row = tx
        .query_typed_one(
            sql::INSERT_CONSENT_EXCLUSION,
            &[
                (&tenant_id, Type::UUID),
                (&employee_id, Type::UUID),
                (&excluded_by, Type::UUID),
            ],
        )
        .await?;
    Ok(row.get(0))
}

/// [`sql::LIST_CONSENT_EXCLUSIONS`]。
pub async fn list_consent_exclusions(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
) -> Result<Vec<ConsentExclusionItem>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(sql::LIST_CONSENT_EXCLUSIONS, &[(&tenant_id, Type::UUID)])
        .await?;
    Ok(rows
        .into_iter()
        .map(|r| ConsentExclusionItem {
            employee_id: r.get(0),
            excluded_at: r.get(1),
        })
        .collect())
}

/// [`sql::DELETE_CONSENT_EXCLUSION`]。`Ok(true)` = 1 行消した。
pub async fn delete_consent_exclusion(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> Result<bool, tokio_postgres::Error> {
    let n = tx
        .execute_typed(
            sql::DELETE_CONSENT_EXCLUSION,
            &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
        )
        .await?;
    Ok(n == 1)
}

/// [`sql::CLEAR_DEVICE_EXCLUSION`]。
pub async fn clear_device_exclusion(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    device_id: &str,
) -> Result<(), tokio_postgres::Error> {
    tx.execute_typed(
        sql::CLEAR_DEVICE_EXCLUSION,
        &[
            (&tenant_id, Type::UUID),
            (&employee_id, Type::UUID),
            (&device_id, Type::TEXT),
        ],
    )
    .await?;
    Ok(())
}

/// [`sql::ENROLLING_CAPTURE`]。
pub async fn enrolling_capture(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    enrolling_employee_id: Uuid,
    colliding_employee_id: Uuid,
    device_id: &str,
) -> Result<Option<String>, tokio_postgres::Error> {
    let row = tx
        .query_typed_opt(
            sql::ENROLLING_CAPTURE,
            &[
                (&tenant_id, Type::UUID),
                (&enrolling_employee_id, Type::UUID),
                (&colliding_employee_id, Type::UUID),
                (&device_id, Type::TEXT),
            ],
        )
        .await?;
    Ok(row.map(|r| r.get(0)))
}

/// [`sql::UPSERT_SYNC_REPORT`]。`Ok(true)` = 1 行入れた (上書きも含む)、`Ok(false)` = 生きている社員が居ない。
pub async fn upsert_sync_report(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    r: &NewSyncReport,
) -> Result<bool, tokio_postgres::Error> {
    let n = tx
        .execute_typed(
            sql::UPSERT_SYNC_REPORT,
            &[
                (&tenant_id, Type::UUID),
                (&r.device_id, Type::TEXT),
                (&r.employee_id, Type::UUID),
                (&r.slot, Type::INT4),
                (&r.record_hash, Type::TEXT),
                (&r.record_updated_at, Type::TIMESTAMPTZ),
                (&r.written_at, Type::TIMESTAMPTZ),
            ],
        )
        .await?;
    Ok(n == 1)
}

/// [`sql::SYNC_REPORTS_OF_EMPLOYEE`]。
pub async fn sync_reports_of_employee(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> Result<Vec<SyncReportRow>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            sql::SYNC_REPORTS_OF_EMPLOYEE,
            &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
        )
        .await?;
    Ok(rows
        .iter()
        .map(|r| SyncReportRow {
            device_id: r.get(0),
            slot: r.get(1),
            record_hash: r.get(2),
            record_updated_at: r.get(3),
            written_at: r.get(4),
            reported_at: r.get(5),
        })
        .collect())
}

/// 世代の行の読み出し (列の並びは [`sql::SERVABLE_GENERATIONS`] の先頭の説明)。
fn generation_row(r: &tokio_postgres::Row) -> GenerationRow {
    let trim_id: Option<Uuid> = r.get(14);
    let trim = trim_id.map(|id| GenerationTrim {
        id,
        removed_indexes: r.get(15),
        trimmed_record: r.get(16),
        created_at: r.get(17),
        created_by_user_id: r.get(18),
    });
    GenerationRow {
        id: r.get(0),
        employee_id: r.get(1),
        generation: r.get(2),
        record: r.get(3),
        entry_count: r.get(4),
        registered_device_id: r.get(5),
        status: r.get(6),
        origin: r.get(7),
        approval_kind: r.get(8),
        approved_at: r.get(9),
        revoked_at: r.get(10),
        revoke_reason: r.get(11),
        created_at: r.get(12),
        content_version: r.get(13),
        trim,
    }
}

/// [`sql::SERVABLE_GENERATIONS`]。
pub async fn servable_generations(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Option<Uuid>,
    device_id: Option<&str>,
) -> Result<Vec<GenerationRow>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            sql::SERVABLE_GENERATIONS,
            &[
                (&tenant_id, Type::UUID),
                (&employee_id, Type::UUID),
                (&device_id, Type::TEXT),
            ],
        )
        .await?;
    Ok(rows.iter().map(generation_row).collect())
}

/// [`sql::APPROVED_GENERATIONS`]。
pub async fn approved_generations(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
) -> Result<Vec<GenerationRow>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(sql::APPROVED_GENERATIONS, &[(&tenant_id, Type::UUID)])
        .await?;
    Ok(rows.iter().map(generation_row).collect())
}

/// [`sql::GENERATIONS_OF_EMPLOYEE`]。
pub async fn generations_of_employee(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> Result<Vec<GenerationRow>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            sql::GENERATIONS_OF_EMPLOYEE,
            &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
        )
        .await?;
    Ok(rows.iter().map(generation_row).collect())
}

/// [`sql::GENERATION_BY_ID`]。
pub async fn generation_by_id(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    generation_id: Uuid,
) -> Result<Option<GenerationRow>, tokio_postgres::Error> {
    let row = tx
        .query_typed_opt(
            sql::GENERATION_BY_ID,
            &[(&tenant_id, Type::UUID), (&generation_id, Type::UUID)],
        )
        .await?;
    Ok(row.as_ref().map(generation_row))
}

/// [`sql::GENERATIONS_SINCE`]。
pub async fn generations_since(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    since: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<GenerationRow>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            sql::GENERATIONS_SINCE,
            &[
                (&tenant_id, Type::UUID),
                (&since, Type::TIMESTAMPTZ),
                (&limit, Type::INT8),
            ],
        )
        .await?;
    Ok(rows.iter().map(generation_row).collect())
}

/// [`sql::INSERT_GENERATION`] → (行を返したときだけ、登録なら) 同じ端末の前の承認待ち ([`sql::REPLACE_PENDING_OF_DEVICE`]) を取り消し、[`sql::INSERT_ENROLL_EVENT`] を、渡された 1 つの transaction の中で続けて流す。
/// `Ok(None)` = そのテナントに生きている乗務員が居ない (履歴も書かない)。
pub async fn create_generation(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    new: &NewGeneration,
) -> Result<Option<CreatedGeneration>, tokio_postgres::Error> {
    let registers = new.origin == ORIGIN_REGISTER;
    let (status, kind) = match new.approval {
        GenApproval::Pending => (GEN_PENDING, None),
        GenApproval::Approved(kind) => (GEN_APPROVED, Some(kind)),
    };
    let hash = record_hash(&new.record);
    let count = record_count(&new.record).map_or(0, |n| n as i32);
    let row = tx
        .query_typed_opt(
            sql::INSERT_GENERATION,
            &[
                (&tenant_id, Type::UUID),
                (&new.employee_id, Type::UUID),
                (&new.record, Type::TEXT),
                (&hash, Type::TEXT),
                (&count, Type::INT4),
                (&new.device_id, Type::TEXT),
                (&status, Type::TEXT),
                (&new.origin, Type::TEXT),
                (&kind, Type::TEXT),
            ],
        )
        .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let new_id: Uuid = row.get(0);
    if registers {
        tx.execute_typed(
            sql::REPLACE_PENDING_OF_DEVICE,
            &[
                (&tenant_id, Type::UUID),
                (&new.employee_id, Type::UUID),
                (&new.device_id, Type::TEXT),
                (&new_id, Type::UUID),
            ],
        )
        .await?;
        tx.execute_typed(
            sql::INSERT_ENROLL_EVENT,
            &[
                (&tenant_id, Type::UUID),
                (&new.employee_id, Type::UUID),
                (&new.device_id, Type::TEXT),
            ],
        )
        .await?;
    }
    Ok(Some(CreatedGeneration {
        id: new_id,
        generation: row.get(1),
        content_version: row.get(2),
    }))
}

/// 運行管理者の検査 ([`sql::APPROVER_CHECK`]) → [`sql::APPROVE_GENERATION_BY_ID`] / [`sql::APPROVE_GENERATION_BY_VERSION`] を、
/// 渡された 1 つの transaction の中で続けて流す。
pub async fn approve_generation(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    selector: &GenSelector,
    approver: Approver,
) -> Result<ApproveByEmployee, tokio_postgres::Error> {
    let (kind, by_user, by_employee): (&str, Option<Uuid>, Option<Uuid>) = match approver {
        Approver::User(user_id) => (APPROVAL_ADMIN, Some(user_id), None),
        Approver::Employee(employee_id) => {
            let check = tx
                .query_typed_opt(
                    sql::APPROVER_CHECK,
                    &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
                )
                .await?;
            let (is_manager, enrolled): (bool, bool) = match check {
                Some(r) => (r.get(0), r.get(1)),
                None => (false, false),
            };
            if !is_manager {
                return Ok(ApproveByEmployee::ApproverNotManager);
            }
            if !enrolled {
                return Ok(ApproveByEmployee::ApproverNotEnrolled);
            }
            (APPROVAL_MANAGER, None, Some(employee_id))
        }
    };
    let row = match selector {
        GenSelector::Id(id) => {
            tx.query_typed_opt(
                sql::APPROVE_GENERATION_BY_ID,
                &[
                    (&tenant_id, Type::UUID),
                    (id, Type::UUID),
                    (&kind, Type::TEXT),
                    (&by_user, Type::UUID),
                    (&by_employee, Type::UUID),
                ],
            )
            .await?
        }
        GenSelector::Version {
            employee_id,
            version,
            device_id,
        } => {
            tx.query_typed_opt(
                sql::APPROVE_GENERATION_BY_VERSION,
                &[
                    (&tenant_id, Type::UUID),
                    (employee_id, Type::UUID),
                    (&kind, Type::TEXT),
                    (&by_user, Type::UUID),
                    (&by_employee, Type::UUID),
                    (version, Type::TIMESTAMPTZ),
                    (device_id, Type::TEXT),
                ],
            )
            .await?
        }
    };
    Ok(if row.is_some() {
        ApproveByEmployee::Approved
    } else {
        ApproveByEmployee::Conflict
    })
}

/// [`sql::REVOKE_CHECK`] → [`sql::REVOKE_GENERATION`]。
pub async fn revoke_generation(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    generation_id: Uuid,
    revoked_by: Uuid,
    reason: &'static str,
    allow_empty: bool,
) -> Result<RevokeOutcome, tokio_postgres::Error> {
    let check = tx
        .query_typed_opt(
            sql::REVOKE_CHECK,
            &[(&tenant_id, Type::UUID), (&generation_id, Type::UUID)],
        )
        .await?;
    let Some(check) = check else {
        return Ok(RevokeOutcome::NotFound);
    };
    let (status, has_other): (String, bool) = (check.get(0), check.get(1));
    if status == GEN_REVOKED {
        return Ok(RevokeOutcome::NotFound);
    }
    if status == GEN_APPROVED && !has_other && !allow_empty {
        return Ok(RevokeOutcome::WouldEmpty);
    }
    tx.execute_typed(
        sql::REVOKE_GENERATION,
        &[
            (&tenant_id, Type::UUID),
            (&generation_id, Type::UUID),
            (&revoked_by, Type::UUID),
            (&reason, Type::TEXT),
        ],
    )
    .await?;
    Ok(RevokeOutcome::Revoked)
}

/// [`sql::LIST_PENDING_GENERATIONS`]。
pub async fn list_pending_modules(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
) -> Result<Vec<PendingModuleItem>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(sql::LIST_PENDING_GENERATIONS, &[(&tenant_id, Type::UUID)])
        .await?;
    Ok(rows
        .into_iter()
        .map(|r| PendingModuleItem {
            employee_id: r.get(0),
            name: r.get(1),
            updated_at: r.get(2),
            registered_device_id: r.get(3),
            device_id: r.get(3),
            generation_id: r.get(4),
            generation: r.get(5),
        })
        .collect())
}

/// [`sql::LIST_BY_APPROVAL`]。
pub async fn list_by_approval(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    approved: bool,
) -> Result<Vec<ApprovalItem>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            sql::LIST_BY_APPROVAL,
            &[(&tenant_id, Type::UUID), (&approved, Type::BOOL)],
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|r| ApprovalItem {
            employee_id: r.get(0),
            updated_at: r.get(1),
            base_trim: base_trim_info(&r, 2),
        })
        .collect())
}

/// [`sql::APPROVE`] (chara の行だけ)。`Ok(true)` = 1 行承認した。
pub async fn approve(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    approved_by: Uuid,
    updated_at: DateTime<Utc>,
) -> Result<bool, tokio_postgres::Error> {
    let n = tx
        .execute_typed(
            sql::APPROVE,
            &[
                (&tenant_id, Type::UUID),
                (&employee_id, Type::UUID),
                (&approved_by, Type::UUID),
                (&updated_at, Type::TIMESTAMPTZ),
            ],
        )
        .await?;
    Ok(n == 1)
}

/// [`sql::REGISTRATION_COUNT`] (chara) か [`sql::REGISTRATION_COUNT_MODULE`] (module の世代)。
pub async fn registration_count(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    module: bool,
) -> Result<(i64, bool), tokio_postgres::Error> {
    let query = if module {
        sql::REGISTRATION_COUNT_MODULE
    } else {
        sql::REGISTRATION_COUNT
    };
    let row = tx
        .query_typed_one(
            query,
            &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
        )
        .await?;
    Ok((row.get(0), row.get(1)))
}

/// [`sql::DELETE_GENERATIONS`] と [`sql::DELETE_DEVICE_RECORDS`] → [`sql::DELETE`]。登録 (基か世代) が 1 つでも在れば `true`。
pub async fn delete(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> Result<bool, tokio_postgres::Error> {
    let args: [(&(dyn tokio_postgres::types::ToSql + Sync), Type); 2] =
        [(&tenant_id, Type::UUID), (&employee_id, Type::UUID)];
    let generations = tx.execute_typed(sql::DELETE_GENERATIONS, &args).await?;
    tx.execute_typed(sql::DELETE_DEVICE_RECORDS, &args).await?;
    let templates = tx.execute_typed(sql::DELETE, &args).await?;
    Ok(templates == 1 || generations > 0)
}

/// 印を付ける: [`sql::TRIMMABLE_GENERATION`] → [`sql::REVERT_ACTIVE_GENERATION_TRIM`] → [`sql::INSERT_GENERATION_TRIM`] →
/// [`sql::BUMP_GENERATION_VERSION`]。`Ok(None)` = 世代が無い・取り消してある。
pub async fn set_generation_trim(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    generation_id: Uuid,
    removed_indexes: &[i32],
    trimmed_record: &str,
    created_by: Uuid,
) -> Result<Option<GenerationTrim>, tokio_postgres::Error> {
    let target = tx
        .query_typed_opt(
            sql::TRIMMABLE_GENERATION,
            &[(&tenant_id, Type::UUID), (&generation_id, Type::UUID)],
        )
        .await?;
    let Some(target) = target else {
        return Ok(None);
    };
    let employee_id: Uuid = target.get(0);
    tx.execute_typed(
        sql::REVERT_ACTIVE_GENERATION_TRIM,
        &[
            (&tenant_id, Type::UUID),
            (&generation_id, Type::UUID),
            (&created_by, Type::UUID),
        ],
    )
    .await?;
    let removed = removed_indexes.to_vec();
    let hash = record_hash(trimmed_record);
    let row = tx
        .query_typed_one(
            sql::INSERT_GENERATION_TRIM,
            &[
                (&tenant_id, Type::UUID),
                (&generation_id, Type::UUID),
                (&employee_id, Type::UUID),
                (&removed, Type::INT4_ARRAY),
                (&trimmed_record, Type::TEXT),
                (&hash, Type::TEXT),
                (&created_by, Type::UUID),
            ],
        )
        .await?;
    bump_generation_version(tx, tenant_id, generation_id).await?;
    Ok(Some(GenerationTrim {
        id: row.get(0),
        removed_indexes: removed,
        trimmed_record: trimmed_record.to_owned(),
        created_at: row.get(1),
        created_by_user_id: Some(created_by),
    }))
}

/// [`sql::BUMP_GENERATION_VERSION`]。
async fn bump_generation_version(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    generation_id: Uuid,
) -> Result<(), tokio_postgres::Error> {
    tx.execute_typed(
        sql::BUMP_GENERATION_VERSION,
        &[(&tenant_id, Type::UUID), (&generation_id, Type::UUID)],
    )
    .await?;
    Ok(())
}

/// [`sql::REVERT_GENERATION_TRIM`] → (戻したときだけ) [`sql::BUMP_GENERATION_VERSION`]。
pub async fn revert_generation_trim(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    trim_id: Uuid,
    reverted_by: Uuid,
) -> Result<bool, tokio_postgres::Error> {
    let row = tx
        .query_typed_opt(
            sql::REVERT_GENERATION_TRIM,
            &[
                (&tenant_id, Type::UUID),
                (&trim_id, Type::UUID),
                (&reverted_by, Type::UUID),
            ],
        )
        .await?;
    let Some(row) = row else {
        return Ok(false);
    };
    let generation_id: Uuid = row.get(0);
    bump_generation_version(tx, tenant_id, generation_id).await?;
    Ok(true)
}

/// [`sql::LIST_GENERATION_TRIMS`]。
pub async fn list_generation_trims(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
) -> Result<Vec<RecordTrimItem>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(sql::LIST_GENERATION_TRIMS, &[(&tenant_id, Type::UUID)])
        .await?;
    Ok(rows
        .iter()
        .map(|r| RecordTrimItem {
            id: r.get(0),
            employee_id: r.get(1),
            name: r.get(2),
            generation_id: r.get(3),
            generation: r.get(4),
            device_id: r.get(5),
            removed_indexes: r.get(6),
            created_at: r.get(7),
            created_by_user_id: r.get(8),
        })
        .collect())
}

/// 備考の行の読み出し (列の並びは [`sql::LIST_GENERATION_NOTES`])。
fn note_row(r: &tokio_postgres::Row) -> GenerationNote {
    GenerationNote {
        id: r.get(0),
        generation_id: r.get(1),
        employee_id: r.get(2),
        generation: r.get(3),
        body: r.get(4),
        tags: r.get(5),
        author_user_id: r.get(6),
        created_at: r.get(7),
        retracted_at: r.get(8),
        retracted_by_user_id: r.get(9),
    }
}

/// [`sql::INSERT_GENERATION_NOTE`]。`Ok(None)` = 世代が無い・乗務員が居ない。
pub async fn add_generation_note(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    generation_id: Uuid,
    body: &str,
    tags: &[String],
    author_user_id: Uuid,
) -> Result<Option<GenerationNote>, tokio_postgres::Error> {
    let tag_list = tags.to_vec();
    let row = tx
        .query_typed_opt(
            sql::INSERT_GENERATION_NOTE,
            &[
                (&tenant_id, Type::UUID),
                (&generation_id, Type::UUID),
                (&body, Type::TEXT),
                (&tag_list, Type::TEXT_ARRAY),
                (&author_user_id, Type::UUID),
            ],
        )
        .await?;
    Ok(row.map(|r| GenerationNote {
        id: r.get(0),
        generation_id,
        employee_id: r.get(2),
        generation: r.get(3),
        body: body.to_owned(),
        tags: tag_list,
        author_user_id,
        created_at: r.get(1),
        retracted_at: None,
        retracted_by_user_id: None,
    }))
}

/// [`sql::LIST_GENERATION_NOTES`]。
pub async fn generation_notes(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    generation_id: Uuid,
) -> Result<Vec<GenerationNote>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            sql::LIST_GENERATION_NOTES,
            &[(&tenant_id, Type::UUID), (&generation_id, Type::UUID)],
        )
        .await?;
    Ok(rows.iter().map(note_row).collect())
}

/// LIKE の語に使う文字 (`\` `%` `_`) を逃がす。
fn like_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        if matches!(c, '\\' | '%' | '_') {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// [`sql::SEARCH_GENERATION_NOTES`]。
pub async fn search_generation_notes(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    search: &NoteSearch,
) -> Result<Vec<GenerationNote>, tokio_postgres::Error> {
    let query = search.query.as_deref().map(like_escape);
    let rows = tx
        .query_typed(
            sql::SEARCH_GENERATION_NOTES,
            &[
                (&tenant_id, Type::UUID),
                (&query, Type::TEXT),
                (&search.tag, Type::TEXT),
                (&search.employee_id, Type::UUID),
                (&search.limit, Type::INT8),
            ],
        )
        .await?;
    Ok(rows.iter().map(note_row).collect())
}

/// [`sql::RETRACT_GENERATION_NOTE`]。`Ok(true)` = 1 行取り下げた。
pub async fn retract_generation_note(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    note_id: Uuid,
    retracted_by: Uuid,
) -> Result<bool, tokio_postgres::Error> {
    let n = tx
        .execute_typed(
            sql::RETRACT_GENERATION_NOTE,
            &[
                (&tenant_id, Type::UUID),
                (&note_id, Type::UUID),
                (&retracted_by, Type::UUID),
            ],
        )
        .await?;
    Ok(n == 1)
}

/// [`sql::GENERATION_NOTE_COUNTS`]。
pub async fn generation_note_counts(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> Result<Vec<NoteCount>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            sql::GENERATION_NOTE_COUNTS,
            &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
        )
        .await?;
    Ok(rows
        .iter()
        .map(|r| NoteCount {
            generation_id: r.get(0),
            count: r.get(1),
        })
        .collect())
}

/// 日報の材料 ([`Facts`])。宛先 ([`report::sql::RECIPIENTS`]) が無ければ、記録は引かずに空の材料を返す。
/// 見比べる相手は承認済みの module の記録 ([`list`])。記録を引くのは、見比べる記録が在るときだけ。
pub async fn report_facts(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> Result<Facts, tokio_postgres::Error> {
    let emails = recipients(tx, tenant_id).await?;
    if emails.is_empty() {
        return Ok(Facts::default());
    }
    let window = [
        (
            &tenant_id as &(dyn tokio_postgres::types::ToSql + Sync),
            Type::UUID,
        ),
        (&from, Type::TIMESTAMPTZ),
        (&to, Type::TIMESTAMPTZ),
    ];
    let enrolled: Vec<Enrolled> = tx
        .query_typed(report::sql::ENROLLED, &window)
        .await?
        .iter()
        .map(|r| Enrolled {
            employee_id: r.get(0),
            name: r.get(1),
            record: r.get(2),
            per_device: r.get(3),
            device_id: r.get(5),
        })
        .collect();
    let others = if enrolled.is_empty() {
        Vec::new()
    } else {
        tx.query_typed(report::sql::OTHERS, &[(&tenant_id, Type::UUID)])
            .await?
            .iter()
            .map(|r| Other {
                employee_id: r.get(0),
                name: r.get(1),
                record: r.get(2),
            })
            .collect()
    };
    let shots: i64 = tx
        .query_typed_one(report::sql::SHOT_COUNT, &window)
        .await?
        .get(0);
    let shot_log = tx
        .query_typed(report_events::sql::SHOT_LOG, &window)
        .await?
        .iter()
        .map(|r| ShotLog {
            at: r.get(0),
            device_id: r.get(1),
        })
        .collect();
    let mismatches = tx
        .query_typed(report::sql::MISMATCHES, &window)
        .await?
        .iter()
        .map(|r| Mismatch {
            at: r.get(0),
            name: r.get(1),
            fv_slot: r.get(2),
            fp_slot: r.get(3),
            fv_score: r.get(4),
            via: r.get(5),
            rule: r.get(6),
            hit: r.get(7),
            fv_owner: Owner::of(r.get(8), r.get(9), r.get(10)),
            fp_owner: Owner::of(r.get(8), r.get(11), r.get(12)),
        })
        .collect();
    let match_events = tx
        .query_typed(report_events::sql::MATCH_EVENTS, &window)
        .await?
        .iter()
        .map(|r| MatchEvent {
            at: r.get(0),
            device_id: r.get(1),
            mode: r.get(2),
            expected_id: r.get(3),
            expected_name: r.get(4),
            result: r.get(5),
            slot: r.get(6),
            slot_id: r.get(7),
            slot_name: r.get(8),
            via: r.get(9),
            rule: r.get(10),
            score: r.get(11),
            threshold: r.get(12),
            fv_slot: r.get(13),
            fp_slot: r.get(14),
            fv_score: r.get(15),
            learned_slot: r.get(16),
            gray: r.get(17),
            xg: r.get(18),
            frames: r.get(19),
            ident_ms: r.get(20),
            error: r.get(21),
        })
        .collect();
    let study_events = tx
        .query_typed(report_events::sql::STUDY_EVENTS, &window)
        .await?
        .iter()
        .map(|r| StudyEvent {
            at: r.get(0),
            device_id: r.get(1),
            slot: r.get(2),
            employee_id: r.get(3),
            name: r.get(4),
            keep: r.get(5),
            owner_failed: r.get(6),
            others_matched: r.get(7),
            kept: r.get(8),
        })
        .collect();
    let face_events = tx
        .query_typed(face_events::sql::REPORT_EVENTS, &window)
        .await?
        .iter()
        .map(|r| FaceReportEvent {
            at: r.get(0),
            device_id: r.get(1),
            kind: r.get(2),
            result: r.get(3),
            reason: r.get(4),
            similarity: r.get(5),
            employee_id: r.get(6),
            name: r.get(7),
        })
        .collect();
    Ok(Facts {
        emails,
        enrolled,
        others,
        shots,
        shot_log,
        mismatches,
        match_events,
        study_events,
        face_events,
    })
}

/// ログは出さない (出すのは呼び手 = worker)。
fn db_err(e: tokio_postgres::Error) -> DbError {
    // tokio_postgres::Error の Display は "db error" だけなので、DB の message も載せる
    match e.as_db_error() {
        Some(db) => DbError::Other(format!("{} ({})", db.message(), db.code().code())),
        None => DbError::Other(e.to_string()),
    }
}

/// 1 本の接続の上の repo。`tenant_tx` に `&mut PgClient` が要るので async の Mutex で包む。
pub struct PgVeinTemplates {
    client: Mutex<PgClient>,
}

impl PgVeinTemplates {
    pub fn new(client: PgClient) -> Self {
        Self {
            client: Mutex::new(client),
        }
    }

    /// この接続の `current_user` (`PgClient::current_user`。テナントを取らず、transaction も張らない
    /// 固定の 1 文)。失敗は `None` (エラーの詳細は返さない)。
    pub async fn current_user(&self) -> Option<String> {
        let client = self.client.lock().await;
        client.current_user().await.ok().flatten()
    }
}

// `tenant_tx` の閉包は `'static` でない借用を future へ持ち込めないので、`&str` は先に owned にする
#[async_trait::async_trait]
impl VeinTemplatesRepository for PgVeinTemplates {
    async fn upsert(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        template: &str,
        format: &str,
        registered_device_id: Option<&str>,
    ) -> Result<Option<DateTime<Utc>>, DbError> {
        let template = template.to_owned();
        let format = format.to_owned();
        let registered_device_id = registered_device_id.map(str::to_owned);
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    upsert(
                        tx,
                        tenant_id,
                        employee_id,
                        &template,
                        &format,
                        registered_device_id.as_deref(),
                    )
                    .await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn list(&self, tenant_id: Uuid, format: &str) -> Result<Vec<VeinTemplateRow>, DbError> {
        let format = format.to_owned();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { list(tx, tenant_id, &format).await })
            })
            .await
            .map_err(db_err)
    }

    async fn update_learned(
        &self,
        tenant_id: Uuid,
        id: Uuid,
        template: &str,
        read_updated_at: DateTime<Utc>,
    ) -> Result<bool, DbError> {
        let template = template.to_owned();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    update_learned(tx, tenant_id, id, &template, read_updated_at).await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn append_device_record_history(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        rows: Vec<(&'static str, String)>,
    ) -> Result<(), DbError> {
        let device_id = device_id.to_owned();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    append_device_record_history(tx, tenant_id, employee_id, &device_id, &rows)
                        .await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn list_device_record_history(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        kind: &'static str,
        limit: i64,
    ) -> Result<Vec<String>, DbError> {
        let device_id = device_id.to_owned();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    list_device_record_history(tx, tenant_id, employee_id, &device_id, kind, limit)
                        .await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn insert_auth_shot(
        &self,
        tenant_id: Uuid,
        shot: &NewAuthShot,
        judgments: &[Judgment],
    ) -> Result<bool, DbError> {
        let (shot, judgments) = (shot.clone(), judgments.to_vec());
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { insert_auth_shot(tx, tenant_id, &shot, &judgments).await })
            })
            .await
            .map_err(db_err)
    }

    async fn list_auth_shots(
        &self,
        tenant_id: Uuid,
        since: Option<DateTime<Utc>>,
        limit: i64,
    ) -> Result<Vec<StoredShot>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { list_auth_shots(tx, tenant_id, since, limit).await })
            })
            .await
            .map_err(db_err)
    }

    async fn insert_judgments(
        &self,
        tenant_id: Uuid,
        judgments: &[(Uuid, Judgment)],
    ) -> Result<(), DbError> {
        let judgments = judgments.to_vec();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    for (shot_id, judgment) in &judgments {
                        insert_judgment(tx, tenant_id, *shot_id, judgment).await?;
                    }
                    Ok(())
                })
            })
            .await
            .map_err(db_err)
    }

    async fn list_auth_shot_status(
        &self,
        tenant_id: Uuid,
        limit: i64,
    ) -> Result<Vec<AuthShotStatus>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { list_auth_shot_status(tx, tenant_id, limit).await })
            })
            .await
            .map_err(db_err)
    }

    async fn list_auth_log(
        &self,
        tenant_id: Uuid,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        device_id: Option<String>,
        limit: i64,
    ) -> Result<Vec<AuthLogEntry>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(
                    async move { list_auth_log(tx, tenant_id, from, to, device_id, limit).await },
                )
            })
            .await
            .map_err(db_err)
    }

    /// テナントをまたぐ定時の掃除。テナントは nil で、消すのは SECURITY DEFINER の関数
    async fn purge_auth_shots(&self) -> Result<i64, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(Uuid::nil(), |tx| {
                Box::pin(async move { purge_auth_shots(tx).await })
            })
            .await
            .map_err(db_err)
    }

    async fn insert_match_event(
        &self,
        tenant_id: Uuid,
        event: &NewMatchEvent,
    ) -> Result<(), DbError> {
        let event = event.clone();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { insert_match_event(tx, tenant_id, &event).await })
            })
            .await
            .map_err(db_err)
    }

    async fn insert_enroll_report(
        &self,
        tenant_id: Uuid,
        device_id: Option<String>,
        report: &crate::enroll_report::Report,
    ) -> Result<(), DbError> {
        let report = report.clone();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(
                    async move { insert_enroll_report(tx, tenant_id, &device_id, &report).await },
                )
            })
            .await
            .map_err(db_err)
    }

    async fn mismatch_decision(
        &self,
        tenant_id: Uuid,
        source: crate::mismatch_alert::Source,
        device_id: &str,
        anchor: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<crate::mismatch_alert::Decision, DbError> {
        let device_id = device_id.to_owned();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    crate::mismatch_alert::lookup(tx, tenant_id, source, &device_id, anchor, now)
                        .await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn capture_mark_decision(
        &self,
        tenant_id: Uuid,
    ) -> Result<crate::capture_mark_alert::Decision, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { crate::capture_mark_alert::lookup(tx, tenant_id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn enroll_report_context(
        &self,
        tenant_id: Uuid,
        ids: &[Uuid],
    ) -> Result<crate::enroll_report::Context, DbError> {
        let ids = ids.to_vec();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { enroll_report_context(tx, tenant_id, &ids).await })
            })
            .await
            .map_err(db_err)
    }

    async fn insert_study_check_event(
        &self,
        tenant_id: Uuid,
        event: &NewStudyCheckEvent,
    ) -> Result<(), DbError> {
        let event = event.clone();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { insert_study_check_event(tx, tenant_id, &event).await })
            })
            .await
            .map_err(db_err)
    }

    /// テナントをまたぐ定時の掃除。テナントは nil で、消すのは SECURITY DEFINER の関数
    async fn purge_match_events(&self) -> Result<i64, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(Uuid::nil(), |tx| {
                Box::pin(async move { purge_match_events(tx).await })
            })
            .await
            .map_err(db_err)
    }

    /// テナントの一覧は nil のテナントで読む (`tenants` は RLS が無い)
    async fn insert_face_event(
        &self,
        tenant_id: Uuid,
        event: &NewFaceEvent,
    ) -> Result<Uuid, DbError> {
        let event = event.clone();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { insert_face_event(tx, tenant_id, &event).await })
            })
            .await
            .map_err(db_err)
    }

    async fn report_tenants(&self) -> Result<Vec<Uuid>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(Uuid::nil(), |tx| {
                Box::pin(async move { report_tenants(tx).await })
            })
            .await
            .map_err(db_err)
    }

    async fn report_facts(
        &self,
        tenant_id: Uuid,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Facts, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { report_facts(tx, tenant_id, from, to).await })
            })
            .await
            .map_err(db_err)
    }

    async fn claim_collision_notice(
        &self,
        tenant_id: Uuid,
        enrolling_employee_id: Uuid,
        colliding_employee_id: Uuid,
        device_id: &str,
        enrolling_capture: Option<&str>,
    ) -> Result<CollisionNotice, DbError> {
        let device_id = device_id.to_owned();
        let capture = enrolling_capture.map(str::to_owned);
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    claim_collision_notice(
                        tx,
                        tenant_id,
                        enrolling_employee_id,
                        colliding_employee_id,
                        &device_id,
                        capture.as_deref(),
                    )
                    .await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn upsert_device_exclusion(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        excluded_by_user_id: Uuid,
        reason: Option<&str>,
    ) -> Result<Option<(Uuid, DateTime<Utc>)>, DbError> {
        let device_id = device_id.to_owned();
        let reason = reason.map(str::to_owned);
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    upsert_device_exclusion(
                        tx,
                        tenant_id,
                        employee_id,
                        &device_id,
                        excluded_by_user_id,
                        reason.as_deref(),
                    )
                    .await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn list_biometric_consents(
        &self,
        tenant_id: Uuid,
        employee_id: Option<Uuid>,
        limit: i64,
    ) -> Result<Vec<BiometricConsentItem>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(
                    async move { list_biometric_consents(tx, tenant_id, employee_id, limit).await },
                )
            })
            .await
            .map_err(db_err)
    }

    async fn insert_consent_exclusion(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        excluded_by: Uuid,
    ) -> Result<bool, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    insert_consent_exclusion(tx, tenant_id, employee_id, excluded_by).await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn list_consent_exclusions(
        &self,
        tenant_id: Uuid,
    ) -> Result<Vec<ConsentExclusionItem>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { list_consent_exclusions(tx, tenant_id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn delete_consent_exclusion(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<bool, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { delete_consent_exclusion(tx, tenant_id, employee_id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn list_device_exclusions(
        &self,
        tenant_id: Uuid,
    ) -> Result<Vec<DeviceExclusionItem>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { list_device_exclusions(tx, tenant_id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn delete_device_exclusion(&self, tenant_id: Uuid, id: Uuid) -> Result<bool, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { delete_device_exclusion(tx, tenant_id, id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn excluded_on_device(
        &self,
        tenant_id: Uuid,
        device_id: &str,
    ) -> Result<Vec<Uuid>, DbError> {
        let device_id = device_id.to_owned();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { excluded_on_device(tx, tenant_id, &device_id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn insert_biometric_consent(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        consent_version: &str,
        device_id: Option<&str>,
    ) -> Result<bool, DbError> {
        let consent_version = consent_version.to_owned();
        let device_id = device_id.map(str::to_owned);
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    insert_biometric_consent(
                        tx,
                        tenant_id,
                        employee_id,
                        &consent_version,
                        device_id.as_deref(),
                    )
                    .await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn clear_device_exclusion(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
    ) -> Result<(), DbError> {
        let device_id = device_id.to_owned();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    clear_device_exclusion(tx, tenant_id, employee_id, &device_id).await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn enrolling_capture(
        &self,
        tenant_id: Uuid,
        enrolling_employee_id: Uuid,
        colliding_employee_id: Uuid,
        device_id: &str,
    ) -> Result<Option<String>, DbError> {
        let device_id = device_id.to_owned();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    enrolling_capture(
                        tx,
                        tenant_id,
                        enrolling_employee_id,
                        colliding_employee_id,
                        &device_id,
                    )
                    .await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn upsert_sync_report(
        &self,
        tenant_id: Uuid,
        report: &NewSyncReport,
    ) -> Result<bool, DbError> {
        let report = report.clone();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { upsert_sync_report(tx, tenant_id, &report).await })
            })
            .await
            .map_err(db_err)
    }

    async fn sync_reports_of_employee(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Vec<SyncReportRow>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { sync_reports_of_employee(tx, tenant_id, employee_id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn approve(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        approved_by: Uuid,
        updated_at: DateTime<Utc>,
    ) -> Result<bool, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    approve(tx, tenant_id, employee_id, approved_by, updated_at).await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn list_by_approval(
        &self,
        tenant_id: Uuid,
        approved: bool,
    ) -> Result<Vec<ApprovalItem>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { list_by_approval(tx, tenant_id, approved).await })
            })
            .await
            .map_err(db_err)
    }

    async fn registration_count(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<(i64, bool), DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { registration_count(tx, tenant_id, employee_id, false).await })
            })
            .await
            .map_err(db_err)
    }

    async fn module_registration_count(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<(i64, bool), DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { registration_count(tx, tenant_id, employee_id, true).await })
            })
            .await
            .map_err(db_err)
    }

    async fn delete(&self, tenant_id: Uuid, employee_id: Uuid) -> Result<bool, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { delete(tx, tenant_id, employee_id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn servable_generations(
        &self,
        tenant_id: Uuid,
        employee_id: Option<Uuid>,
        device_id: Option<&str>,
    ) -> Result<Vec<GenerationRow>, DbError> {
        let device_id = device_id.map(str::to_owned);
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    servable_generations(tx, tenant_id, employee_id, device_id.as_deref()).await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn approved_generations(&self, tenant_id: Uuid) -> Result<Vec<GenerationRow>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { approved_generations(tx, tenant_id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn generations_of_employee(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Vec<GenerationRow>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { generations_of_employee(tx, tenant_id, employee_id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn generation_by_id(
        &self,
        tenant_id: Uuid,
        generation_id: Uuid,
    ) -> Result<Option<GenerationRow>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { generation_by_id(tx, tenant_id, generation_id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn generations_since(
        &self,
        tenant_id: Uuid,
        since: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<GenerationRow>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { generations_since(tx, tenant_id, since, limit).await })
            })
            .await
            .map_err(db_err)
    }

    async fn create_generation(
        &self,
        tenant_id: Uuid,
        new: &NewGeneration,
    ) -> Result<Option<CreatedGeneration>, DbError> {
        let new = new.clone();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { create_generation(tx, tenant_id, &new).await })
            })
            .await
            .map_err(db_err)
    }

    async fn approve_generation(
        &self,
        tenant_id: Uuid,
        selector: &GenSelector,
        approver: Approver,
    ) -> Result<ApproveByEmployee, DbError> {
        let selector = selector.clone();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(
                    async move { approve_generation(tx, tenant_id, &selector, approver).await },
                )
            })
            .await
            .map_err(db_err)
    }

    async fn revoke_generation(
        &self,
        tenant_id: Uuid,
        generation_id: Uuid,
        revoked_by: Uuid,
        reason: &'static str,
        allow_empty: bool,
    ) -> Result<RevokeOutcome, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    revoke_generation(
                        tx,
                        tenant_id,
                        generation_id,
                        revoked_by,
                        reason,
                        allow_empty,
                    )
                    .await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn list_pending_modules(
        &self,
        tenant_id: Uuid,
    ) -> Result<Vec<PendingModuleItem>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { list_pending_modules(tx, tenant_id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn set_generation_trim(
        &self,
        tenant_id: Uuid,
        generation_id: Uuid,
        removed_indexes: &[i32],
        trimmed_record: &str,
        created_by: Uuid,
    ) -> Result<Option<GenerationTrim>, DbError> {
        let removed = removed_indexes.to_vec();
        let trimmed = trimmed_record.to_owned();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    set_generation_trim(
                        tx,
                        tenant_id,
                        generation_id,
                        &removed,
                        &trimmed,
                        created_by,
                    )
                    .await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn revert_generation_trim(
        &self,
        tenant_id: Uuid,
        trim_id: Uuid,
        reverted_by: Uuid,
    ) -> Result<bool, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    revert_generation_trim(tx, tenant_id, trim_id, reverted_by).await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn list_generation_trims(&self, tenant_id: Uuid) -> Result<Vec<RecordTrimItem>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { list_generation_trims(tx, tenant_id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn add_generation_note(
        &self,
        tenant_id: Uuid,
        generation_id: Uuid,
        body: &str,
        tags: &[String],
        author_user_id: Uuid,
    ) -> Result<Option<GenerationNote>, DbError> {
        let body = body.to_owned();
        let tags = tags.to_vec();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    add_generation_note(tx, tenant_id, generation_id, &body, &tags, author_user_id)
                        .await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn generation_notes(
        &self,
        tenant_id: Uuid,
        generation_id: Uuid,
    ) -> Result<Vec<GenerationNote>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { generation_notes(tx, tenant_id, generation_id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn search_generation_notes(
        &self,
        tenant_id: Uuid,
        search: &NoteSearch,
    ) -> Result<Vec<GenerationNote>, DbError> {
        let search = search.clone();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { search_generation_notes(tx, tenant_id, &search).await })
            })
            .await
            .map_err(db_err)
    }

    async fn retract_generation_note(
        &self,
        tenant_id: Uuid,
        note_id: Uuid,
        retracted_by: Uuid,
    ) -> Result<bool, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    retract_generation_note(tx, tenant_id, note_id, retracted_by).await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn generation_note_counts(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Vec<NoteCount>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { generation_note_counts(tx, tenant_id, employee_id).await })
            })
            .await
            .map_err(db_err)
    }
}
