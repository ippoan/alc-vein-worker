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

use crate::auth_shots::{
    AuthShotStatus, Candidate, Judgment, NewAuthShot, StoredJudgment, StoredShot,
};
use crate::repo::{
    sql, ApprovalItem, ApproveByEmployee, BaseRecord, BaseTrimInfo, BiometricConsentItem,
    CollisionNotice, ConsentExclusionItem, DeviceApproval, DeviceExclusionItem, DeviceRecordRow,
    DeviceRecordStateRow, NewMatchEvent, NewStudyCheckEvent, NewSyncReport, PendingModuleItem,
    RecordTrimItem, RecordTrimRow, SyncReportRow, VeinTemplateRow, VeinTemplatesRepository,
    FORMAT_MODULE, HISTORY_PREVIOUS,
};
use crate::report::{self, Enrolled, Facts, Mismatch, Other, Owner, REPORT_GROUP};
use crate::report_events::{self, MatchEvent, ShotLog, StudyEvent};

impl TxOutput for VeinTemplateRow {}
impl TxOutput for ApprovalItem {}
impl TxOutput for BaseRecord {}
impl TxOutput for PendingModuleItem {}
impl TxOutput for ApproveByEmployee {}
impl TxOutput for DeviceRecordRow {}
impl TxOutput for DeviceRecordStateRow {}
impl TxOutput for StoredShot {}
impl TxOutput for AuthShotStatus {}
impl TxOutput for CollisionNotice {}
impl TxOutput for crate::mismatch_alert::Decision {}
impl TxOutput for crate::enroll_report::Context {}
impl TxOutput for DeviceExclusionItem {}
impl TxOutput for BiometricConsentItem {}
impl TxOutput for ConsentExclusionItem {}
impl TxOutput for RecordTrimRow {}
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

/// [`sql::BASE_RECORD`]。
pub async fn base_record(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> Result<Option<BaseRecord>, tokio_postgres::Error> {
    let row = tx
        .query_typed_opt(
            sql::BASE_RECORD,
            &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
        )
        .await?;
    Ok(row.map(|r| BaseRecord {
        template: r.get(0),
        updated_at: r.get(1),
        original_record: r.get(2),
        trim: base_trim_info(&r, 3),
    }))
}

/// [`sql::BASE_TRIM`]。`Ok(None)` = 0 行 (版が違う・承認済みの module の行が無い)。
pub async fn base_trim(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    expected_updated_at: DateTime<Utc>,
    trimmed_record: &str,
    removed_indexes: &[i32],
    trimmed_by_user_id: Uuid,
) -> Result<Option<(DateTime<Utc>, DateTime<Utc>)>, tokio_postgres::Error> {
    let removed = removed_indexes.to_vec();
    let row = tx
        .query_typed_opt(
            sql::BASE_TRIM,
            &[
                (&tenant_id, Type::UUID),
                (&employee_id, Type::UUID),
                (&expected_updated_at, Type::TIMESTAMPTZ),
                (&trimmed_record, Type::TEXT),
                (&removed, Type::INT4_ARRAY),
                (&trimmed_by_user_id, Type::UUID),
            ],
        )
        .await?;
    Ok(row.map(|r| (r.get(0), r.get(1))))
}

/// [`sql::BASE_TRIM_REVERT`]。`Ok(None)` = 抜いていない。
pub async fn base_trim_revert(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> Result<Option<DateTime<Utc>>, tokio_postgres::Error> {
    let row = tx
        .query_typed_opt(
            sql::BASE_TRIM_REVERT,
            &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
        )
        .await?;
    Ok(row.map(|r| r.get(0)))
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

/// [`sql::APPROVE`] (`device_id` があれば [`sql::APPROVE_DEVICE`])。`Ok(true)` = 1 行承認した。
pub async fn approve(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    approved_by: Uuid,
    updated_at: DateTime<Utc>,
    device_id: Option<&str>,
) -> Result<bool, tokio_postgres::Error> {
    let n = match device_id {
        None => {
            tx.execute_typed(
                sql::APPROVE,
                &[
                    (&tenant_id, Type::UUID),
                    (&employee_id, Type::UUID),
                    (&approved_by, Type::UUID),
                    (&updated_at, Type::TIMESTAMPTZ),
                ],
            )
            .await?
        }
        Some(device_id) => {
            tx.execute_typed(
                sql::APPROVE_DEVICE,
                &[
                    (&tenant_id, Type::UUID),
                    (&employee_id, Type::UUID),
                    (&updated_at, Type::TIMESTAMPTZ),
                    (&device_id, Type::TEXT),
                ],
            )
            .await?
        }
    };
    Ok(n == 1)
}

/// [`sql::LIST_PENDING_MODULE`]。
pub async fn list_pending_modules(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
) -> Result<Vec<PendingModuleItem>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(sql::LIST_PENDING_MODULE, &[(&tenant_id, Type::UUID)])
        .await?;
    Ok(rows
        .into_iter()
        .map(|r| PendingModuleItem {
            employee_id: r.get(0),
            name: r.get(1),
            updated_at: r.get(2),
            registered_device_id: r.get(3),
            device_id: r.get(4),
        })
        .collect())
}

/// [`sql::APPROVER_CHECK`] → [`sql::APPROVE_BY_EMPLOYEE`] を、渡された 1 つの transaction の中で続けて流す。
pub async fn approve_by_employee(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    approver_employee_id: Uuid,
    updated_at: DateTime<Utc>,
    device_id: Option<&str>,
) -> Result<ApproveByEmployee, tokio_postgres::Error> {
    let check = tx
        .query_typed_opt(
            sql::APPROVER_CHECK,
            &[
                (&tenant_id, Type::UUID),
                (&approver_employee_id, Type::UUID),
            ],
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
    let n = match device_id {
        None => {
            tx.execute_typed(
                sql::APPROVE_BY_EMPLOYEE,
                &[
                    (&tenant_id, Type::UUID),
                    (&employee_id, Type::UUID),
                    (&approver_employee_id, Type::UUID),
                    (&updated_at, Type::TIMESTAMPTZ),
                ],
            )
            .await?
        }
        Some(device_id) => {
            tx.execute_typed(
                sql::APPROVE_DEVICE_BY_EMPLOYEE,
                &[
                    (&tenant_id, Type::UUID),
                    (&employee_id, Type::UUID),
                    (&approver_employee_id, Type::UUID),
                    (&updated_at, Type::TIMESTAMPTZ),
                    (&device_id, Type::TEXT),
                ],
            )
            .await?
        }
    };
    Ok(if n == 1 {
        ApproveByEmployee::Approved
    } else {
        ApproveByEmployee::Conflict
    })
}

/// [`sql::REGISTRATION_COUNT`]。
pub async fn registration_count(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    format: &str,
) -> Result<(i64, bool), tokio_postgres::Error> {
    let row = tx
        .query_typed_one(
            sql::REGISTRATION_COUNT,
            &[
                (&tenant_id, Type::UUID),
                (&employee_id, Type::UUID),
                (&format, Type::TEXT),
            ],
        )
        .await?;
    Ok((row.get(0), row.get(1)))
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

/// [`sql::UPSERT_DEVICE_RECORD`]。`Ok(None)` = 承認済みの module の行が在る乗務員が居ない。
pub async fn upsert_device_record(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    device_id: &str,
    record: &str,
    approval: DeviceApproval,
) -> Result<Option<DateTime<Utc>>, tokio_postgres::Error> {
    let (approved, auto_approved) = approval.flags();
    let row = tx
        .query_typed_opt(
            sql::UPSERT_DEVICE_RECORD,
            &[
                (&tenant_id, Type::UUID),
                (&employee_id, Type::UUID),
                (&device_id, Type::TEXT),
                (&record, Type::TEXT),
                (&approved, Type::BOOL),
                (&auto_approved, Type::BOOL),
            ],
        )
        .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    // 端末での登録 (自動承認・承認待ち) は、乗務員の記録の登録と同じく履歴に 1 行残す (拠点カメラの切り出し、
    // ippoan/alc-cam#2)。「この端末の指を足す」・入れ替え (承認済み) は登録ではないので残さない
    if approval != DeviceApproval::Approved {
        tx.execute_typed(
            sql::INSERT_ENROLL_EVENT,
            &[
                (&tenant_id, Type::UUID),
                (&employee_id, Type::UUID),
                (&Some(device_id), Type::TEXT),
            ],
        )
        .await?;
    }
    Ok(Some(row.get(0)))
}

/// [`upsert_device_record`] (承認済み) と、入れ替える前の記録の履歴 [`sql::INSERT_DEVICE_RECORD_HISTORY`]
/// ([`HISTORY_PREVIOUS`])。`Ok(None)` = 承認済みの module の行が在る乗務員が居ない (履歴も足さない)。
pub async fn replace_device_record(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    device_id: &str,
    previous: &str,
    record: &str,
) -> Result<Option<DateTime<Utc>>, tokio_postgres::Error> {
    let updated_at = upsert_device_record(
        tx,
        tenant_id,
        employee_id,
        device_id,
        record,
        DeviceApproval::Approved,
    )
    .await?;
    if updated_at.is_some() {
        insert_history(
            tx,
            tenant_id,
            employee_id,
            device_id,
            HISTORY_PREVIOUS,
            previous,
        )
        .await?;
    }
    Ok(updated_at)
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

/// [`sql::LIST_DEVICE_RECORDS`]。
pub async fn list_device_records(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
) -> Result<Vec<DeviceRecordRow>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(sql::LIST_DEVICE_RECORDS, &[(&tenant_id, Type::UUID)])
        .await?;
    Ok(rows
        .into_iter()
        .map(|r| DeviceRecordRow {
            employee_id: r.get(0),
            device_id: r.get(1),
            record: r.get(2),
            updated_at: r.get(3),
        })
        .collect())
}

/// [`sql::LIST_DEVICE_RECORDS_SINCE`]。
pub async fn list_device_records_since(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    since: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<DeviceRecordStateRow>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            sql::LIST_DEVICE_RECORDS_SINCE,
            &[
                (&tenant_id, Type::UUID),
                (&since, Type::TIMESTAMPTZ),
                (&limit, Type::INT8),
            ],
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|r| DeviceRecordStateRow {
            employee_id: r.get(0),
            device_id: r.get(1),
            record: r.get(2),
            updated_at: r.get(3),
            approved_at: r.get(4),
            auto_approved: r.get(5),
        })
        .collect())
}

/// [`sql::DELETE_DEVICE_RECORDS`] → [`sql::DELETE`] を、渡された 1 つの transaction の中で続けて流す。
/// `Ok(true)` = テンプレートの行を 1 行消した。
pub async fn delete(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> Result<bool, tokio_postgres::Error> {
    tx.execute_typed(
        sql::DELETE_DEVICE_RECORDS,
        &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
    )
    .await?;
    let n = tx
        .execute_typed(
            sql::DELETE,
            &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
        )
        .await?;
    Ok(n == 1)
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

/// [`sql::PURGE_MATCH_EVENTS`]。消した行数 (2 表の合計)。
pub async fn purge_match_events(tx: &TenantTx<'_>) -> Result<i64, tokio_postgres::Error> {
    let row = tx.query_typed_one(sql::PURGE_MATCH_EVENTS, &[]).await?;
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

/// [`sql::REVERT_ACTIVE_RECORD_TRIM`]。
pub async fn revert_active_record_trim(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    device_id: &str,
) -> Result<(), tokio_postgres::Error> {
    tx.execute_typed(
        sql::REVERT_ACTIVE_RECORD_TRIM,
        &[
            (&tenant_id, Type::UUID),
            (&employee_id, Type::UUID),
            (&device_id, Type::TEXT),
        ],
    )
    .await?;
    Ok(())
}

/// `vein_record_trims` の 1 行 (列の並びは [`sql::INSERT_RECORD_TRIM`] と [`sql::RECORD_TRIMS_ON_DEVICE`])。
fn record_trim_row(r: &tokio_postgres::Row) -> RecordTrimRow {
    RecordTrimRow {
        id: r.get(0),
        employee_id: r.get(1),
        device_id: r.get(2),
        removed_indexes: r.get(3),
        trimmed_record: r.get(4),
        created_at: r.get(5),
        created_by_user_id: r.get(6),
    }
}

/// [`revert_active_record_trim`] → [`sql::INSERT_RECORD_TRIM`] (効いている行は組ごとに 1 つ)。`Ok(None)` = 生きている社員が居ない。
pub async fn create_record_trim(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    device_id: &str,
    removed_indexes: &[i32],
    trimmed_record: &str,
    created_by_user_id: Uuid,
) -> Result<Option<RecordTrimRow>, tokio_postgres::Error> {
    revert_active_record_trim(tx, tenant_id, employee_id, device_id).await?;
    let removed = removed_indexes.to_vec();
    let row = tx
        .query_typed_opt(
            sql::INSERT_RECORD_TRIM,
            &[
                (&tenant_id, Type::UUID),
                (&employee_id, Type::UUID),
                (&device_id, Type::TEXT),
                (&removed, Type::INT4_ARRAY),
                (&trimmed_record, Type::TEXT),
                (&created_by_user_id, Type::UUID),
            ],
        )
        .await?;
    Ok(row.as_ref().map(record_trim_row))
}

/// [`sql::REVERT_RECORD_TRIM`]。`Ok(true)` = 1 行戻した。
pub async fn revert_record_trim(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    id: Uuid,
) -> Result<bool, tokio_postgres::Error> {
    let n = tx
        .execute_typed(
            sql::REVERT_RECORD_TRIM,
            &[(&tenant_id, Type::UUID), (&id, Type::UUID)],
        )
        .await?;
    Ok(n == 1)
}

/// [`sql::RECORD_TRIMS_ON_DEVICE`]。
pub async fn record_trims_on_device(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    device_id: &str,
) -> Result<Vec<RecordTrimRow>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            sql::RECORD_TRIMS_ON_DEVICE,
            &[(&tenant_id, Type::UUID), (&device_id, Type::TEXT)],
        )
        .await?;
    Ok(rows.iter().map(record_trim_row).collect())
}

/// [`sql::LIST_RECORD_TRIMS`]。
pub async fn list_record_trims(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
) -> Result<Vec<RecordTrimItem>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(sql::LIST_RECORD_TRIMS, &[(&tenant_id, Type::UUID)])
        .await?;
    Ok(rows
        .iter()
        .map(|r| RecordTrimItem {
            id: r.get(0),
            employee_id: r.get(1),
            name: r.get(2),
            device_id: r.get(3),
            removed_indexes: r.get(4),
            created_at: r.get(5),
            created_by_user_id: r.get(6),
        })
        .collect())
}

/// [`sql::RECORD_TRIMS_OF_TENANT`]。
pub async fn record_trims_of_tenant(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
) -> Result<Vec<RecordTrimRow>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(sql::RECORD_TRIMS_OF_TENANT, &[(&tenant_id, Type::UUID)])
        .await?;
    Ok(rows.iter().map(record_trim_row).collect())
}

/// [`sql::RECORD_TRIMS_OF_EMPLOYEE`]。
pub async fn record_trims_of_employee(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> Result<Vec<RecordTrimRow>, tokio_postgres::Error> {
    let rows = tx
        .query_typed(
            sql::RECORD_TRIMS_OF_EMPLOYEE,
            &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
        )
        .await?;
    Ok(rows.iter().map(record_trim_row).collect())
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
        list(tx, tenant_id, FORMAT_MODULE)
            .await?
            .into_iter()
            .map(|r| Other {
                employee_id: r.employee_id,
                name: r.name,
                record: r.template,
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
    Ok(Facts {
        emails,
        enrolled,
        others,
        shots,
        shot_log,
        mismatches,
        match_events,
        study_events,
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

    async fn approve(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        approved_by: Uuid,
        updated_at: DateTime<Utc>,
        device_id: Option<&str>,
    ) -> Result<bool, DbError> {
        let device_id = device_id.map(str::to_owned);
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    approve(
                        tx,
                        tenant_id,
                        employee_id,
                        approved_by,
                        updated_at,
                        device_id.as_deref(),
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

    async fn approve_by_employee(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        approver_employee_id: Uuid,
        updated_at: DateTime<Utc>,
        device_id: Option<&str>,
    ) -> Result<ApproveByEmployee, DbError> {
        let device_id = device_id.map(str::to_owned);
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    approve_by_employee(
                        tx,
                        tenant_id,
                        employee_id,
                        approver_employee_id,
                        updated_at,
                        device_id.as_deref(),
                    )
                    .await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn registration_count(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        format: &str,
    ) -> Result<(i64, bool), DbError> {
        let format = format.to_owned();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(
                    async move { registration_count(tx, tenant_id, employee_id, &format).await },
                )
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

    async fn upsert_device_record(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        record: &str,
        approval: DeviceApproval,
    ) -> Result<Option<DateTime<Utc>>, DbError> {
        let device_id = device_id.to_owned();
        let record = record.to_owned();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    upsert_device_record(tx, tenant_id, employee_id, &device_id, &record, approval)
                        .await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn replace_device_record(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
        device_id: &str,
        previous: &str,
        record: &str,
    ) -> Result<Option<DateTime<Utc>>, DbError> {
        let device_id = device_id.to_owned();
        let previous = previous.to_owned();
        let record = record.to_owned();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    replace_device_record(
                        tx,
                        tenant_id,
                        employee_id,
                        &device_id,
                        &previous,
                        &record,
                    )
                    .await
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

    async fn list_device_records(&self, tenant_id: Uuid) -> Result<Vec<DeviceRecordRow>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { list_device_records(tx, tenant_id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn list_device_records_since(
        &self,
        tenant_id: Uuid,
        since: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<DeviceRecordStateRow>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(
                    async move { list_device_records_since(tx, tenant_id, since, limit).await },
                )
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

    async fn base_record(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Option<BaseRecord>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { base_record(tx, tenant_id, employee_id).await })
            })
            .await
            .map_err(db_err)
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
        let trimmed = trimmed_record.to_owned();
        let removed = removed_indexes.to_vec();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    base_trim(
                        tx,
                        tenant_id,
                        employee_id,
                        expected_updated_at,
                        &trimmed,
                        &removed,
                        trimmed_by_user_id,
                    )
                    .await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn base_trim_revert(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Option<DateTime<Utc>>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { base_trim_revert(tx, tenant_id, employee_id).await })
            })
            .await
            .map_err(db_err)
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
        let device_id = device_id.to_owned();
        let removed = removed_indexes.to_vec();
        let trimmed = trimmed_record.to_owned();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move {
                    create_record_trim(
                        tx,
                        tenant_id,
                        employee_id,
                        &device_id,
                        &removed,
                        &trimmed,
                        created_by_user_id,
                    )
                    .await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn revert_record_trim(&self, tenant_id: Uuid, id: Uuid) -> Result<bool, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { revert_record_trim(tx, tenant_id, id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn revert_active_record_trim(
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
                    revert_active_record_trim(tx, tenant_id, employee_id, &device_id).await
                })
            })
            .await
            .map_err(db_err)
    }

    async fn record_trims_on_device(
        &self,
        tenant_id: Uuid,
        device_id: &str,
    ) -> Result<Vec<RecordTrimRow>, DbError> {
        let device_id = device_id.to_owned();
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { record_trims_on_device(tx, tenant_id, &device_id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn list_record_trims(&self, tenant_id: Uuid) -> Result<Vec<RecordTrimItem>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { list_record_trims(tx, tenant_id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn record_trims_of_tenant(&self, tenant_id: Uuid) -> Result<Vec<RecordTrimRow>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { record_trims_of_tenant(tx, tenant_id).await })
            })
            .await
            .map_err(db_err)
    }

    async fn record_trims_of_employee(
        &self,
        tenant_id: Uuid,
        employee_id: Uuid,
    ) -> Result<Vec<RecordTrimRow>, DbError> {
        let mut client = self.client.lock().await;
        client
            .tenant_tx(tenant_id, move |tx| {
                Box::pin(async move { record_trims_of_employee(tx, tenant_id, employee_id).await })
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
}
