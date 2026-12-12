//! 指静脈のモジュールの記録を「世代」で持つ口 (表は alc-migrations 243。Refs ippoan/alc-app#745)。
//!
//! 登録するたびにその人の新しい世代ができる。世代ごとに登録した端末・承認の状態・印 (外した枚)・備考を持ち、
//! **全端末に配るのは承認済みの一番新しい世代 1 つだけ** (端末ごとに違う記録は無い)。新しい世代が承認待ちの間は、
//! 登録した端末だけがその世代を使い (`?generations=1` の新しい画面だけに配る)、ほかの端末は 1 つ前の承認済みの世代のまま。
//! 承認 (自動承認・管理者・運行管理者) で全端末が切り替わる。登録で承認済みの世代を上書きしないので、登録しても
//! 今配っている記録は動かない (基を上書きして全端末が承認待ちになり、照合できなくなった 2026-11-06 の原因が消える)。
//!
//! - `GET /vein/module-templates` → 配る世代の一覧 (`X-Device-Id` があればその端末向け)
//! - `PUT /vein/templates/{id}/module` → 新しい世代を作る (承認済みの世代がある人は自動承認の判定をする)
//! - `PUT /vein/templates/{id}/module/devices` → この端末の指を足す: 判定を通さず、承認済みの新しい世代にする
//!   (足す枚は既に厳しい線を通っている)
//! - `POST /vein/templates/{id}/module/devices/rotate` → 止めてある (記録を書き換えず、配っている記録を返すだけ)
//! - `POST /vein/templates/{id}/module/devices/study-check` → 覚えの確かめ (配っている世代の記録を材料に)
//! - `POST /vein/templates/{id}/approve-by-employee`・`POST /vein/generations/{id}/approve[-by-employee]` → 承認
//! - `POST /vein/generations/{id}/revoke`・`POST /vein/templates/{id}/rollback` → 取り消す・1 つ前に戻す
//! - `GET /vein/templates/{id}/generations` → その人の世代の一覧 (管理者だけ)
//! - 印: `POST /vein/generations/{id}/trim[/revert]`。古い口 (`/vein/record-trims`・`.../base-trim`) は世代の印に向ける
//! - 備考: `GET|POST /vein/generations/{id}/notes`・`GET /vein/generation-notes`・`POST /vein/generation-notes/{id}/retract`
//!   (管理者だけ。追記と取り下げだけ)

use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post, put},
    Extension, Json, Router,
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use alc_core_wasm::api_error::{internal_error, not_found, unprocessable, ApiError};
use alc_core_wasm::{AuthUser, TenantId};

use crate::repo::{
    ApproveByEmployee, Approver, GenApproval, GenSelector, GenerationRow, GenerationTrim,
    ModuleRecordItem, NewGeneration, NewStudyCheckEvent, NoteSearch, RevokeOutcome, SyncReportRow,
    APPROVAL_AUTO, APPROVAL_STRICT_LINE, GEN_PENDING, GEN_REVOKED, HISTORY_ACCEPTED,
    KEPT_HISTORY_LIMIT, ORIGIN_ADD_FINGER, ORIGIN_GROW, ORIGIN_REGISTER, ORIGIN_REPLACE,
};
use crate::routes::{
    bad_request, check_device_id, forbidden, record_consent, record_count, record_hash,
    registered_device_id, require_admin, trim_record, unreadable_record, validate_module_record,
    validate_record, MAX_MODULE_RECORDS, MAX_STUDY_RECORD_BYTES,
};
use crate::routes::{AUTO_APPROVE_MIN_MATCHES, BASE_TRIM_MAX_REMOVED, BASE_TRIM_MIN_KEPT};
use crate::VeinState;

pub fn router() -> Router<VeinState> {
    Router::new()
        .route("/vein/module-templates", get(list_module_templates))
        .route("/vein/module-templates/pending", get(list_pending_modules))
        .route(
            "/vein/templates/{employee_id}/approve-by-employee",
            post(approve_by_employee),
        )
        .route(
            "/vein/templates/{employee_id}/module",
            put(upsert_module_record),
        )
        .route(
            "/vein/templates/{employee_id}/module/devices",
            put(add_finger),
        )
        .route(
            "/vein/templates/{employee_id}/module/devices/rotate",
            post(rotate_device_record),
        )
        .route(
            "/vein/templates/{employee_id}/module/devices/study-check",
            post(study_check),
        )
        .route("/vein/devices/approval-check", get(approval_check))
        .route(
            "/vein/templates/{employee_id}/generations",
            get(list_generations),
        )
        .route("/vein/templates/{employee_id}/rollback", post(rollback))
        .route("/vein/generations/{id}/approve", post(approve_generation))
        .route(
            "/vein/generations/{id}/approve-by-employee",
            post(approve_generation_by_employee),
        )
        .route("/vein/generations/{id}/revoke", post(revoke_generation))
        .route("/vein/generations/{id}/trim", post(create_generation_trim))
        .route(
            "/vein/generations/{id}/trim/revert",
            post(revert_generation_trim),
        )
        .route(
            "/vein/generations/{id}/notes",
            get(list_notes).post(add_note),
        )
        .route("/vein/generation-notes", get(search_notes))
        .route("/vein/generation-notes/{id}/retract", post(retract_note))
        .route(
            "/vein/record-trims",
            get(list_record_trims).post(create_record_trim),
        )
        .route("/vein/record-trims/candidates", get(record_trim_candidates))
        .route("/vein/record-trims/{id}/revert", post(revert_record_trim))
        .route(
            "/vein/templates/{employee_id}/base-trim",
            get(base_trim_candidates).post(create_base_trim),
        )
        .route(
            "/vein/templates/{employee_id}/base-trim/revert",
            post(revert_base_trim),
        )
        .route(
            "/vein/templates/{employee_id}/served-devices",
            get(served_devices),
        )
}

// ---------------------------------------------------------------------------------------------
// 配る世代の選び方
// ---------------------------------------------------------------------------------------------

/// 端末へ配る世代と、その状態。
#[derive(Debug, Clone, Copy)]
pub(crate) struct Served<'a> {
    pub generation: &'a GenerationRow,
    /// `approved` / `pending_own`
    pub state: &'static str,
}

/// 1 人の配る世代 (`gens` = [`crate::repo::VeinTemplatesRepository::servable_generations`] のその人の分) から、端末
/// `requester` へ配る 1 つを選ぶ。**端末ごとに配る**: その端末 R で登録した世代のうち承認済みで一番新しいもの (登録・指を足す・
/// R の照合で育てた世代・移行した元の端末の記録)。R で登録した世代が無ければ、全体の承認済みで一番新しいもの。
/// ただし `with_pending` (`?generations=1` の新しい画面) で、R で登録した承認待ちの世代が、今 R に配る世代より新しければ、
/// それ (`pending_own`。R にだけ)。承認済みが 1 つも無ければ承認待ちだけ。端末が分からない (管理者のログイン) ときは全体の最新。
/// 別の端末で撮った記録は指の位置がずれて通りにくいので、端末で撮った記録を使う (Refs ippoan/alc-app#745)。
pub(crate) fn serve<'a>(
    gens: &[&'a GenerationRow],
    requester: Option<&str>,
    with_pending: bool,
) -> Option<Served<'a>> {
    // 配る世代: 端末 R には、R で登録した世代のうち承認済みで一番新しいもの。無ければ全体の承認済みの一番新しいもの
    // (端末が分からない = 管理者のログインは後者だけ)。印・取り消し・戻すは世代単位 (取り消した世代は材料に入らない)
    let approved = |device: Option<&str>| {
        gens.iter()
            .copied()
            .filter(|g| {
                g.is_approved()
                    && device.is_none_or(|d| g.registered_device_id.as_deref() == Some(d))
            })
            .max_by_key(|g| g.generation)
    };
    let base = requester
        .and_then(|d| approved(Some(d)))
        .or_else(|| approved(None));
    let own_pending = requester.filter(|_| with_pending).and_then(|device| {
        gens.iter()
            .copied()
            .filter(|g| {
                g.status == GEN_PENDING
                    && g.registered_device_id.as_deref() == Some(device)
                    && base.is_none_or(|b| g.generation > b.generation)
            })
            .max_by_key(|g| g.generation)
    });
    match (own_pending, base) {
        (Some(generation), _) => Some(Served {
            generation,
            state: "pending_own",
        }),
        (None, Some(generation)) => Some(Served {
            generation,
            state: "approved",
        }),
        (None, None) => None,
    }
}

impl From<Served<'_>> for ModuleRecordItem {
    fn from(s: Served<'_>) -> Self {
        let g = s.generation;
        Self {
            employee_id: g.employee_id,
            record: g.served_record().to_owned(),
            updated_at: g.content_version,
            registered_device_id: g.registered_device_id.clone(),
            composed: false,
            // 印が効いていれば `trimmed`、診断の撮影で置き換えた世代なら `replaced`。端末はどちらも「その場の記録を残す」
            // 設定でも書き直す (Refs ippoan/alc-app-s3#390)
            record_kind: match (&g.trim, g.origin.as_str()) {
                (Some(_), _) => Some("trimmed"),
                (None, ORIGIN_REPLACE) => Some("replaced"),
                (None, _) => None,
            },
            generation: g.generation,
            generation_id: g.id,
            generation_state: s.state,
        }
    }
}

/// 乗務員ごとにまとめる (乗務員の順を保つ)。
fn by_employee(gens: &[GenerationRow]) -> Vec<(Uuid, Vec<&GenerationRow>)> {
    let mut out: Vec<(Uuid, Vec<&GenerationRow>)> = Vec::new();
    for g in gens {
        match out.last_mut() {
            Some((id, list)) if *id == g.employee_id => list.push(g),
            _ => out.push((g.employee_id, vec![g])),
        }
    }
    out
}

#[derive(Deserialize)]
struct ModuleTemplatesQuery {
    /// この乗務員だけに絞る
    employee_id: Option<Uuid>,
    /// `1` = この端末で登録した承認待ちの世代も配る (承認待ちを知っている新しい画面だけが付ける)
    generations: Option<u8>,
}

/// 配る世代の一覧 (端末のモジュールへ書き戻す元)。`X-Device-Id` があれば、その端末向けに [`serve`] で選ぶ。
/// 無ければ (管理者のログイン) 承認済みの一番新しい世代。`?employee_id=` はその 1 人に絞る (居なければ空の一覧)。
///
/// `X-Device-Id` があるとき、その端末で一時的に外している乗務員 (`POST /vein/device-exclusions`) は返さない。
/// `?employee_id=` も付いていれば応答に `excluded` (その人をこの端末で外しているか) を、付いていなければ
/// `excluded_employee_ids` (この端末で外している生きている社員の一覧。端末の同期がモジュールの枠を消す元) を足す
/// (Refs ippoan/alc-app#745)。同じく、配る世代に印 (外した枚) が効いている人を `trimmed` / `trimmed_employee_ids` で返す
/// (画面は「指静脈を登録し直してください」を出す。照合は抜いた記録で通す)。各件の `generation` が配る世代の番号。
async fn list_module_templates(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Query(query): Query<ModuleTemplatesQuery>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let requester = registered_device_id(&headers)?;
    let gens = state
        .templates
        .servable_generations(tenant_id, query.employee_id, requester.as_deref())
        .await
        .map_err(|e| internal_error("vein list_module_templates", e))?;
    let people = by_employee(&gens);
    let Some(requester) = requester else {
        let templates: Vec<ModuleRecordItem> = people
            .iter()
            .filter_map(|(_, list)| serve(list, None, false))
            .map(Into::into)
            .collect();
        return Ok(Json(json!({ "templates": templates })));
    };
    let excluded = state
        .templates
        .excluded_on_device(tenant_id, &requester)
        .await
        .map_err(|e| internal_error("vein excluded_on_device", e))?;
    let with_pending = query.generations == Some(1);
    let templates: Vec<ModuleRecordItem> = people
        .iter()
        .filter(|(id, _)| !excluded.contains(id))
        .filter_map(|(_, list)| serve(list, Some(&requester), with_pending))
        .map(Into::into)
        .collect();
    let trimmed: Vec<Uuid> = templates
        .iter()
        .filter(|t| t.record_kind == Some("trimmed"))
        .map(|t| t.employee_id)
        .collect();
    let mut out = json!({ "templates": templates });
    match query.employee_id {
        Some(employee_id) => {
            out["excluded"] = json!(excluded.contains(&employee_id));
            out["trimmed"] = json!(trimmed.contains(&employee_id));
        }
        None => {
            out["excluded_employee_ids"] = json!(excluded);
            out["trimmed_employee_ids"] = json!(trimmed);
        }
    }
    Ok(Json(out))
}

// ---------------------------------------------------------------------------------------------
// 見比べ (自動承認・点検・覚えの確かめ)
// ---------------------------------------------------------------------------------------------

/// 自動承認を止める理由。`None` なら自動で承認する。`matched` は本人の承認済みの記録と前の線
/// (`count_matching_entries`) で合った件の数、`others` は他の人との見比べ ([`others_passing`])。
/// 登録 ([`upsert_module_record`]) と点検 ([`approval_check`]) が同じ判定を使う。
pub(crate) fn auto_approve_blocked(
    matched: usize,
    others: &Result<Vec<(Uuid, usize)>, &'static str>,
) -> Option<&'static str> {
    match others {
        _ if matched < AUTO_APPROVE_MIN_MATCHES => Some("too_few_matches"),
        Err(_) => Some("others_check_failed"),
        Ok(people) if !people.is_empty() => Some("near_other"),
        Ok(_) => None,
    }
}

/// 他の人の承認済みの記録 (配る記録。`approved` のうち `employee_id` 以外)。
fn others_of(approved: &[GenerationRow], employee_id: Uuid) -> Vec<(Uuid, String)> {
    approved
        .iter()
        .filter(|g| g.employee_id != employee_id)
        .map(|g| (g.employee_id, g.served_record().to_owned()))
        .collect()
}

/// `record` の件が、他の人の承認済みの記録と合格の線で合った件の数 (人ごと)。確かめられなければ `Err`
/// ([`crate::auth_shots::passing_others`])。
fn others_passing(
    record: &str,
    approved: &[GenerationRow],
    employee_id: Uuid,
) -> Result<Vec<(Uuid, usize)>, &'static str> {
    crate::auth_shots::passing_others(record, &others_of(approved, employee_id))
}

/// 本人の承認済みの記録 (配る記録)。
fn mine_of(approved: &[GenerationRow], employee_id: Uuid) -> Vec<&str> {
    approved
        .iter()
        .filter(|g| g.employee_id == employee_id)
        .map(GenerationRow::served_record)
        .collect()
}

/// `record` の件が、相手 `approved` のどれかといちばん多く合った (合った件の数, 件の総数)。数え方は `count`
/// (自動承認は `count_matching_entries`、点検は加えて `count_passing_entries`)。比べられる相手が無ければ (0, 0)。
fn best_match<'a>(
    record: &str,
    approved: impl Iterator<Item = &'a str>,
    count: fn(&str, &str) -> Option<(usize, usize)>,
) -> (usize, usize) {
    approved
        .filter_map(|a| count(record, a))
        .max_by_key(|(m, _)| *m)
        .unwrap_or((0, 0))
}

/// 登録した記録に近い他の人 (警告用の `near`)。
fn near_of(approved: &[GenerationRow], employee_id: Uuid, record: &str) -> Value {
    Value::Array(crate::auth_shots::near_others(
        record,
        &others_of(approved, employee_id),
    ))
}

/// 登録の結果 (自動承認の判定)。
pub(crate) struct Judgement {
    matched: usize,
    entries: usize,
    others: Result<Vec<(Uuid, usize)>, &'static str>,
    pub(crate) blocked: Option<&'static str>,
}

/// 承認済みの世代がある人の登録を、承認済みの記録と見比べて自動承認できるか判定する。
/// 自動で承認するのは次の両方のとき ([`auto_approve_blocked`])。どちらかを欠けば承認待ちにする:
///
/// - 本人: 登録した記録の件のうち [`AUTO_APPROVE_MIN_MATCHES`] 件以上が、本人の承認済みの記録と `chara_verify` で合う
/// - 他の人: 登録した記録の件が、他の人の承認済みの記録と合格の線で 1 件も合わない ([`others_passing`])。
///   確かめられなかったときも承認待ちにする
///
/// 本人の承認済みの記録が無い人 (初めての登録) は判定せず `None` (承認待ち)。他の人の確かめは本人の側が届いたときだけ。
pub(crate) fn judge(
    approved: &[GenerationRow],
    employee_id: Uuid,
    record: &str,
) -> Option<Judgement> {
    let mine = mine_of(approved, employee_id);
    if mine.is_empty() {
        return None;
    }
    let (matched, entries) = best_match(
        record,
        mine.iter().copied(),
        crate::auth_shots::count_matching_entries,
    );
    let others = if matched >= AUTO_APPROVE_MIN_MATCHES {
        others_passing(record, approved, employee_id)
    } else {
        Ok(vec![])
    };
    let blocked = auto_approve_blocked(matched, &others);
    Some(Judgement {
        matched,
        entries,
        others,
        blocked,
    })
}

// ---------------------------------------------------------------------------------------------
// 登録
// ---------------------------------------------------------------------------------------------

#[derive(Deserialize)]
struct ModuleRecordBody {
    record: String,
    /// 画面が出した同意の文面の版 ([`record_consent`])
    #[serde(default)]
    consent_version: Option<String>,
}

/// 端末のモジュールの記録を、新しい世代として預かる。検査は base64 として読めることと長さだけ。新規の登録 (その乗務員が
/// まだ世代を持たない) で [`MAX_MODULE_RECORDS`] 人を超えるなら 409。
///
/// 承認済みの世代がある人の登録 (`X-Device-Id` つき) は、承認済みの記録と見比べて自動承認する (上の [`judge`])。承認待ちに
/// したときは応答の `auto_approve_blocked` に理由 (`too_few_matches` / `near_other` / `others_check_failed`) を返す。
/// 承認済みの世代は動かさないので、承認待ちの間も全端末は今の承認済みの記録で照合できる。承認待ちの世代はこの端末だけが
/// 使う ([`serve`])。同じ端末の前の承認待ちは取り消す (置き換わった)。
///
/// 応答: `employee_id`・`updated_at` (その世代の版)・`generation`・`generation_id`・`approved`・`auto_approved`・`near`。
/// 承認済みの世代がある人なら `device_record: true` と `matched`・`entries` も返す (古い画面が結果を言い分けるため)。
async fn upsert_module_record(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(employee_id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<ModuleRecordBody>,
) -> Result<Json<Value>, ApiError> {
    let device_id = registered_device_id(&headers)?;
    validate_module_record(&body.record)?;
    record_consent(
        &state,
        tenant_id,
        employee_id,
        body.consent_version.as_deref(),
        device_id.as_deref(),
    )
    .await?;
    let (registered, enrolled) = state
        .templates
        .module_registration_count(tenant_id, employee_id)
        .await
        .map_err(|e| internal_error("vein module registration_count", e))?;
    if !enrolled && registered as usize >= MAX_MODULE_RECORDS {
        let message = format!("モジュールの記録が上限の {MAX_MODULE_RECORDS} 人に達しています");
        return Err((
            StatusCode::CONFLICT,
            Json(json!({ "error": "too_many_module_records", "message": message })),
        ));
    }
    let approved = state
        .templates
        .approved_generations(tenant_id)
        .await
        .map_err(|e| internal_error("vein register approved_generations", e))?;
    let judgement = device_id
        .as_deref()
        .and_then(|_| judge(&approved, employee_id, &body.record));
    let auto = judgement.as_ref().is_some_and(|j| j.blocked.is_none());
    let created = state
        .templates
        .create_generation(
            tenant_id,
            &NewGeneration {
                employee_id,
                device_id: device_id.clone(),
                record: body.record.clone(),
                origin: ORIGIN_REGISTER,
                approval: if auto {
                    GenApproval::Approved(APPROVAL_AUTO)
                } else {
                    GenApproval::Pending
                },
            },
        )
        .await
        .map_err(|e| internal_error("vein upsert_module_record", e))?
        .ok_or_else(|| not_found("employee_not_found"))?;
    if let Some(device_id) = device_id.as_deref() {
        clear_device_exclusion(&state, tenant_id, employee_id, device_id).await?;
    }
    let mut out = json!({
        "employee_id": employee_id,
        "updated_at": created.content_version,
        "generation": created.generation,
        "generation_id": created.id,
        "approved": auto,
        "auto_approved": auto,
        "near": near_of(&approved, employee_id, &body.record),
    });
    if let Some(j) = judgement {
        out["device_record"] = json!(true);
        out["matched"] = json!(j.matched);
        out["entries"] = json!(j.entries);
        if let Some(reason) = j.blocked {
            out["auto_approve_blocked"] = json!(reason);
        }
        match &j.others {
            Ok(people) if !people.is_empty() => {
                let (count, most) = (people.len(), people[0].1);
                // 文は先に組む (warn! が複数行になると、CI の計測で文字列の行が未実行に数えられる)
                let why = format!("他の人 {count} 人に合う (最多 {most} 件)");
                tracing::warn!("vein 自動承認を止めた: {why}");
                out["others_people"] = json!(count);
                out["others_matched"] = json!(most);
            }
            Ok(_) => {}
            Err(reason) => {
                tracing::warn!("vein 自動承認を止めた: 他の人と見比べられない ({reason})");
                out["others_error"] = json!(reason);
            }
        }
    }
    Ok(Json(out))
}

/// その端末で登録し直した乗務員の、一時的に外す印を消す (Refs ippoan/alc-app#745)。
async fn clear_device_exclusion(
    state: &VeinState,
    tenant_id: Uuid,
    employee_id: Uuid,
    device_id: &str,
) -> Result<(), ApiError> {
    state
        .templates
        .clear_device_exclusion(tenant_id, employee_id, device_id)
        .await
        .map_err(|e| internal_error("vein clear_device_exclusion", e))
}

/// この端末で撮った指を足す (`X-Device-Id` 必須、422 `device_id_required`)。足す枚は既に厳しい線を通っているので、
/// **承認の判定は通さず**、承認済みの新しい世代 (`origin = add_finger`、`approval_kind = strict_line`) にして全端末に配る。
/// 検査は [`upsert_module_record`] と同じ。承認済みの世代が無い乗務員には足せない (409 `no_approved_module_record`)。
async fn add_finger(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(employee_id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<ModuleRecordBody>,
) -> Result<Json<Value>, ApiError> {
    let Some(device_id) = registered_device_id(&headers)? else {
        return Err(unprocessable(
            "device_id_required",
            "X-Device-Id (端末の token) が要ります",
        ));
    };
    validate_module_record(&body.record)?;
    let approved = state
        .templates
        .approved_generations(tenant_id)
        .await
        .map_err(|e| internal_error("vein add_finger approved_generations", e))?;
    if mine_of(&approved, employee_id).is_empty() {
        return Err(no_approved_module_record(
            "承認済みの module の記録が在る乗務員だけ、端末の記録を足せます",
        ));
    }
    let created = state
        .templates
        .create_generation(
            tenant_id,
            &NewGeneration {
                employee_id,
                device_id: Some(device_id.clone()),
                record: body.record.clone(),
                origin: ORIGIN_ADD_FINGER,
                approval: GenApproval::Approved(APPROVAL_STRICT_LINE),
            },
        )
        .await
        .map_err(|e| internal_error("vein add_finger", e))?
        .ok_or_else(|| not_found("employee_not_found"))?;
    clear_device_exclusion(&state, tenant_id, employee_id, &device_id).await?;
    Ok(Json(json!({
        "employee_id": employee_id,
        "updated_at": created.content_version,
        "generation": created.generation,
        "generation_id": created.id,
        "near": near_of(&approved, employee_id, &body.record),
    })))
}

pub(crate) fn no_approved_module_record(message: &str) -> ApiError {
    (
        StatusCode::CONFLICT,
        Json(json!({ "error": "no_approved_module_record", "message": message })),
    )
}

// ---------------------------------------------------------------------------------------------
// rotate (止めてある)・覚えの確かめ
// ---------------------------------------------------------------------------------------------

#[derive(Deserialize)]
struct RotateBody {
    #[serde(default)]
    record: Option<String>,
    #[serde(default)]
    study_record: Option<String>,
}

/// 照合が通った端末の記録の入れ替え。**止めてある**: 記録は書き換えず、その端末へ配っている記録をそのまま返す
/// (世代は登録・承認でだけ変わる)。`X-Device-Id` 必須 (422 `device_id_required`)。本文の検査は今までどおり
/// (`record` も `study_record` も無ければ 400 `record_required`、読めなければ 422)。承認済みの世代が無ければ 409
/// `no_approved_module_record`。応答は `record`・`updated_at`・`generation` と `rotated: false`。
async fn rotate_device_record(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(employee_id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<RotateBody>,
) -> Result<Json<Value>, ApiError> {
    let Some(requester) = registered_device_id(&headers)? else {
        return Err(unprocessable(
            "device_id_required",
            "X-Device-Id (端末の token) が要ります",
        ));
    };
    match &body.record {
        Some(record) => validate_module_record(record)?,
        None if body.study_record.is_none() => {
            return Err(bad_request(
                "record_required",
                "record か study_record のどちらかを送ってください",
            ))
        }
        None => {}
    }
    if let Some(study) = &body.study_record {
        validate_record(study, MAX_STUDY_RECORD_BYTES)?;
    }
    let gens = state
        .templates
        .servable_generations(tenant_id, Some(employee_id), Some(&requester))
        .await
        .map_err(|e| internal_error("vein rotate servable_generations", e))?;
    let refs: Vec<&GenerationRow> = gens.iter().collect();
    let served = serve(&refs, Some(&requester), true).ok_or_else(|| {
        no_approved_module_record(
            "承認済みの module の記録が在る乗務員だけ、端末の記録を入れ替えられます",
        )
    })?;
    let item: ModuleRecordItem = served.into();
    Ok(Json(json!({
        "employee_id": employee_id,
        "record": item.record,
        "updated_at": item.updated_at,
        "generation": item.generation,
        "rotated": false,
    })))
}

#[derive(Deserialize)]
struct StudyCheckBody {
    /// モジュールの覚え込みの記録 (`VEIN SYNC READ <id> STUDY`、base64)
    study_record: String,
    /// 越えた件をその端末の覚えに足し、組んだ覚え込みの記録を返す (無し / `false` は照らすだけ)
    #[serde(default)]
    keep: bool,
    /// 確かめた枠 (10〜100。日報の覚えの確かめに載せる。古い画面は送らない)
    #[serde(default)]
    slot: Option<i64>,
}

/// 覚え込みの記録の覚えの各件が、本人の指か・他の誰かの指かを照らす口 (世代は書き換えない)。判定は
/// [`crate::refine::judge_entries`]。`X-Device-Id` 必須 (422 `device_id_required`)。承認済みの世代が無ければ 409
/// `no_approved_module_record`。記録が読めなければ 422 `invalid_study_record`。他の人と見比べられなければ 500
/// `others_unchecked`。返すのは件の番号・bool・社員 id と、件の要約 `digest` (件のバイトの FNV-1a 64bit。中身は復元
/// できない) と本人の記録の本との s2 の最大 `owner_score` (読める本が無ければ null) (特徴量は返さない)。
///
/// `keep: true` のときは、越えた件 (本人と合い、他の誰とも合わない件) のうち、その端末の履歴
/// (`vein_device_record_history`、kind = accepted) に同じ件が無いものを 1 件だけの記録で足す。そのうえで、その端末に
/// 配っている登録部と、その端末で越えた覚えの件 (同じ件を除いて新しい方から 6 件、古い順) で組んだ記録を `kept_study`
/// (base64、mode 0 = 層なし。件が無ければ null) と `kept` (件数) で返す。Refs ippoan/alc-app#817
///
/// **育てる** (`keep: true` のとき。Refs ippoan/alc-app#745): 越えた件のうち、承認済みの世代の本が 6 件に満たない分だけを本へ移し、
/// 判定なしで承認済みの新しい世代 (`origin = grow`、`approval_kind = strict_line`) にして全端末へ配る。応答の `grown` に
/// 新しい本 (`record`・`updated_at` = 世代の版・`generation`・`generation_id`) と、覚えから消す件の位置 (`moved`)。
/// `kept_study` は新しい本の登録部で組み、移した件を含めない。1 回の確かめで 1 世代まで。この端末だけの承認待ちの世代・
/// 本が満杯のときは育てない (今までどおり覚えに残す)。
async fn study_check(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(employee_id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<StudyCheckBody>,
) -> Result<Json<Value>, ApiError> {
    let Some(requester) = registered_device_id(&headers)? else {
        return Err(unprocessable(
            "device_id_required",
            "X-Device-Id (端末の token) が要ります",
        ));
    };
    validate_record(&body.study_record, MAX_STUDY_RECORD_BYTES)?;
    let approved = state
        .templates
        .approved_generations(tenant_id)
        .await
        .map_err(|e| internal_error("vein study-check approved_generations", e))?;
    let mine = mine_of(&approved, employee_id);
    if mine.is_empty() {
        return Err(no_approved_module_record(
            "承認済みの module の記録が在る乗務員だけ、覚えを照らせます",
        ));
    }
    let others = others_of(&approved, employee_id);
    let judged = crate::refine::judge_entries(&body.study_record, &mine, &others)
        .ok_or_else(|| unprocessable("invalid_study_record", "覚え込みの記録が読めません"))?;
    if !judged.others_checked {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({
                "error": "others_unchecked",
                "message": "他の乗務員の記録と見比べられませんでした",
            })),
        ));
    }
    let entries: Vec<Value> = judged
        .entries
        .iter()
        .map(|(j, _)| {
            json!({
                "index": j.index,
                "owner_pass": j.owner_pass,
                "others": j.others,
                "digest": j.digest,
                "owner_score": j.owner_score,
            })
        })
        .collect();
    let mut out = json!({
        "learned": judged.learned,
        "entries": entries,
    });
    let mut kept_count = None;
    if body.keep {
        // 端末に配っている世代の記録 (GET /vein/module-templates と同じ選び方。印が効いていれば抜いた後の記録)
        let gens = state
            .templates
            .servable_generations(tenant_id, Some(employee_id), Some(&requester))
            .await
            .map_err(|e| internal_error("vein study-check servable_generations", e))?;
        let refs: Vec<&GenerationRow> = gens.iter().collect();
        let served: ModuleRecordItem = serve(&refs, Some(&requester), true)
            .ok_or_else(|| {
                no_approved_module_record(
                    "承認済みの module の記録が在る乗務員だけ、覚えを照らせます",
                )
            })?
            .into();
        let history = state
            .templates
            .list_device_record_history(
                tenant_id,
                employee_id,
                &requester,
                HISTORY_ACCEPTED,
                KEPT_HISTORY_LIMIT,
            )
            .await
            .map_err(|e| internal_error("vein study-check list_device_record_history", e))?;
        // 育てる: 越えた件を本へ移し、判定なしで承認済みの新しい世代にする (1 回の確かめで 1 世代まで)。
        // 元にするのは、承認済みの世代の配る記録 (印が効いていれば抜いた後の記録。新しい世代に印は引き継がない)。
        // この端末だけの承認待ちの世代 (`pending_own`) は育てない。本が満杯なら覚えに残す
        let grown = if served.generation_state == "approved" {
            crate::refine::grow(&served.record, &judged)
        } else {
            None
        };
        let mut book = served.record.clone();
        let mut skip: Vec<[u8; vein_match_search::ENTRY]> = Vec::new();
        if let Some(grown) = grown {
            let created = state
                .templates
                .create_generation(
                    tenant_id,
                    &NewGeneration {
                        employee_id,
                        device_id: Some(requester.clone()),
                        record: grown.record.clone(),
                        origin: ORIGIN_GROW,
                        approval: GenApproval::Approved(APPROVAL_STRICT_LINE),
                    },
                )
                .await
                .map_err(|e| internal_error("vein study-check create_generation", e))?
                .ok_or_else(|| not_found("employee_not_found"))?;
            mail_grown(
                &state,
                tenant_id,
                &requester,
                &served.record,
                &grown.record,
                employee_id,
                &created,
            )
            .await;
            out["grown"] = json!({
                "record": grown.record,
                "updated_at": created.content_version,
                "generation": created.generation,
                "generation_id": created.id,
                "moved": grown.moved_indexes,
            });
            book = grown.record;
            skip = grown.moved;
        }
        let kept = crate::refine::keep(&book, &judged, &history, &skip)
            .ok_or_else(|| unprocessable("invalid_module_record", "記録を組めません"))?;
        if !kept.append.is_empty() {
            let rows = kept
                .append
                .into_iter()
                .map(|r| (HISTORY_ACCEPTED, r))
                .collect();
            state
                .templates
                .append_device_record_history(tenant_id, employee_id, &requester, rows)
                .await
                .map_err(|e| internal_error("vein study-check append_device_record_history", e))?;
        }
        out["kept_study"] = json!(kept.study);
        out["kept"] = json!(kept.kept);
        kept_count = Some(kept.kept);
    }
    // 判定できたら 1 行残す (日報の覚えの確かめ)。書けなくても照合の後の手入れは止めない (ログは 1 行だけ)
    let event = study_check_event(&judged, &body, requester, employee_id, kept_count);
    if state
        .templates
        .insert_study_check_event(tenant_id, &event)
        .await
        .is_err()
    {
        tracing::error!("vein study-check event not saved");
    }
    Ok(Json(out))
}

/// 同じ人の育った知らせは、この時間に 1 通まで (直前の育った世代の作った時刻から)。
const GROWN_MAIL_INTERVAL_HOURS: i64 = 1;

/// 育ったことを管理者へメールで知らせる (登録結果のメールと同じ送り手・宛先。生体データは載せない)。
/// **育てるのを失敗にしない**: 読めない・送れないときはログだけ。同じ人の直前の育った世代が 1 時間以内なら送らない。
async fn mail_grown(
    state: &VeinState,
    tenant_id: Uuid,
    device_id: &str,
    before: &str,
    after: &str,
    employee_id: Uuid,
    created: &crate::repo::CreatedGeneration,
) {
    let earlier = match state
        .templates
        .generations_of_employee(tenant_id, employee_id)
        .await
    {
        Ok(gens) => gens,
        Err(_) => {
            tracing::error!("vein grown mail: generations not read");
            return;
        }
    };
    let since = created.content_version - chrono::Duration::hours(GROWN_MAIL_INTERVAL_HOURS);
    if earlier
        .iter()
        .any(|g| g.origin == ORIGIN_GROW && g.id != created.id && g.created_at > since)
    {
        return;
    }
    let mail = crate::enroll_report::GrownMail {
        employee_id,
        generation: created.generation,
        before: record_count(before).unwrap_or(0),
        after: record_count(after).unwrap_or(0),
        at: created.content_version,
    };
    if crate::enroll_report::notify_grown(state, tenant_id, device_id, &mail)
        .await
        .is_err()
    {
        tracing::error!("vein grown mail not sent");
    }
}

// ---------------------------------------------------------------------------------------------
// 承認・取り消し・戻す
// ---------------------------------------------------------------------------------------------

/// 承認待ちのモジュールの記録 (世代) の一覧 (端末の画面で承認する 1 人を選ぶ元)。管理者でなくてよい。記録の中身は返さない。
async fn list_pending_modules(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
) -> Result<Json<Value>, ApiError> {
    let templates = state
        .templates
        .list_pending_modules(tenant_id)
        .await
        .map_err(|e| internal_error("vein list_pending_modules", e))?;
    Ok(Json(json!({ "templates": templates })))
}

#[derive(Deserialize)]
struct ApproveByEmployeeBody {
    approver_employee_id: Uuid,
    updated_at: DateTime<Utc>,
    /// 承認待ちの世代を登録した端末 (一覧の `device_id`)。無ければ端末は見ない
    #[serde(default)]
    device_id: Option<String>,
}

fn approve_conflict() -> ApiError {
    (
        StatusCode::CONFLICT,
        Json(json!({
            "error": "approve_conflict",
            "message": "承認待ちの登録が変わっています。一覧を読み直してください",
        })),
    )
}

/// 運行管理者 (社員) の承認の結果を口の応答に写す。
fn approval_outcome(outcome: ApproveByEmployee) -> Result<StatusCode, ApiError> {
    match outcome {
        ApproveByEmployee::Approved => Ok(StatusCode::NO_CONTENT),
        ApproveByEmployee::ApproverNotManager => Err(forbidden(
            "approver_not_manager",
            "承認できるのは運行管理者だけです",
        )),
        ApproveByEmployee::ApproverNotEnrolled => Err(forbidden(
            "approver_not_enrolled",
            "承認者の指静脈が承認済みで登録されていません",
        )),
        ApproveByEmployee::Conflict => Err(approve_conflict()),
    }
}

fn self_approval() -> ApiError {
    forbidden("self_approval", "自分の登録は自分で承認できません")
}

/// 運行管理者 (社員) による承認 (古い口。人と版で承認待ちの世代を選ぶ)。端末の token で呼ばれ、利用者 (`AuthUser`) は見ない。
/// 承認者は端末の 1:N 照合で決まった社員で、ここでは承認者の役割 (manager か admin)・承認者自身の登録・自己承認でない
/// ことを検査する。承認すると、その世代が承認済みの一番新しい世代なら全端末が次の同期で切り替わる。
async fn approve_by_employee(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(employee_id): Path<Uuid>,
    Json(body): Json<ApproveByEmployeeBody>,
) -> Result<StatusCode, ApiError> {
    if body.approver_employee_id == employee_id {
        return Err(self_approval());
    }
    let selector = GenSelector::Version {
        employee_id,
        version: body.updated_at,
        device_id: body.device_id,
    };
    let outcome = state
        .templates
        .approve_generation(
            tenant_id,
            &selector,
            Approver::Employee(body.approver_employee_id),
        )
        .await
        .map_err(|e| internal_error("vein approve_by_employee", e))?;
    approval_outcome(outcome)
}

fn generation_not_found() -> ApiError {
    not_found("generation_not_found")
}

/// 世代の id で承認する (管理者だけ)。承認待ちの世代と、取り消した世代の承認し直し (戻したことを取り消す)。
/// 204、承認待ち・取り消しでなければ 409 `approve_conflict`。
async fn approve_generation(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    let approved_by = require_admin(user)?;
    let outcome = state
        .templates
        .approve_generation(tenant_id, &GenSelector::Id(id), Approver::User(approved_by))
        .await
        .map_err(|e| internal_error("vein approve_generation", e))?;
    approval_outcome(outcome)
}

#[derive(Deserialize)]
struct ApproverBody {
    approver_employee_id: Uuid,
}

/// 世代の id で、運行管理者 (社員) として承認する (端末の token)。検査は [`approve_by_employee`] と同じ。世代が無ければ 404
/// `generation_not_found`。
async fn approve_generation_by_employee(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(id): Path<Uuid>,
    Json(body): Json<ApproverBody>,
) -> Result<StatusCode, ApiError> {
    let generation = state
        .templates
        .generation_by_id(tenant_id, id)
        .await
        .map_err(|e| internal_error("vein approve_generation_by_employee generation_by_id", e))?
        .ok_or_else(generation_not_found)?;
    if body.approver_employee_id == generation.employee_id {
        return Err(self_approval());
    }
    let outcome = state
        .templates
        .approve_generation(
            tenant_id,
            &GenSelector::Id(id),
            Approver::Employee(body.approver_employee_id),
        )
        .await
        .map_err(|e| internal_error("vein approve_generation_by_employee", e))?;
    approval_outcome(outcome)
}

#[derive(Deserialize, Default)]
struct RevokeBody {
    /// 承認済みの最後の 1 つを取り消す (全端末がその人の枠を消す)
    #[serde(default)]
    allow_empty: bool,
}

fn revoke_outcome(outcome: RevokeOutcome) -> Result<StatusCode, ApiError> {
    match outcome {
        RevokeOutcome::Revoked => Ok(StatusCode::NO_CONTENT),
        RevokeOutcome::NotFound => Err(generation_not_found()),
        RevokeOutcome::WouldEmpty => Err((
            StatusCode::CONFLICT,
            Json(json!({
                "error": "would_leave_no_approved_generation",
                "message": "承認済みの最後の世代です。取り消すと全端末からその人の指静脈が消えます (allow_empty で取り消せます)",
            })),
        )),
    }
}

/// 世代を取り消す (管理者だけ)。承認待ちでも承認済みでも。最新の承認済みを取り消せば 1 つ前の承認済みが配られる。
/// 承認済みの最後の 1 つは `allow_empty: true` が無いと 409 `would_leave_no_approved_generation`。204、無い・もう取り消してあれば 404。
async fn revoke_generation(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(id): Path<Uuid>,
    body: axum::body::Bytes,
) -> Result<StatusCode, ApiError> {
    let revoked_by = require_admin(user)?;
    // 本文は無くてもよい (空・`{}` は `allow_empty: false`)
    let allow_empty = serde_json::from_slice::<RevokeBody>(&body).is_ok_and(|b| b.allow_empty);
    let outcome = state
        .templates
        .revoke_generation(tenant_id, id, revoked_by, "manual", allow_empty)
        .await
        .map_err(|e| internal_error("vein revoke_generation", e))?;
    revoke_outcome(outcome)
}

/// 1 つ前に戻す (管理者だけ): 承認済みの一番新しい世代を取り消し (`revoke_reason = rollback`)、1 つ前の承認済みの世代を
/// 全端末に配る。1 つ前の承認済みが無ければ 409 `no_previous_generation`。取り消した世代は後で承認し直せる。
/// 200 `{"revoked_generation", "serving_generation"}`
async fn rollback(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(employee_id): Path<Uuid>,
) -> Result<Json<Value>, ApiError> {
    let revoked_by = require_admin(user)?;
    let gens = state
        .templates
        .generations_of_employee(tenant_id, employee_id)
        .await
        .map_err(|e| internal_error("vein rollback generations_of_employee", e))?;
    // 新しい順。最新の承認済みと、その 1 つ前の承認済み
    let mut approved = gens.iter().filter(|g| g.is_approved());
    let (Some(latest), Some(previous)) = (approved.next(), approved.next()) else {
        return Err((
            StatusCode::CONFLICT,
            Json(json!({
                "error": "no_previous_generation",
                "message": "1 つ前の承認済みの世代がありません",
            })),
        ));
    };
    let outcome = state
        .templates
        .revoke_generation(tenant_id, latest.id, revoked_by, "rollback", false)
        .await
        .map_err(|e| internal_error("vein rollback revoke_generation", e))?;
    revoke_outcome(outcome)?;
    Ok(Json(json!({
        "revoked_generation": latest.generation,
        "serving_generation": previous.generation,
    })))
}

// ---------------------------------------------------------------------------------------------
// 点検 (開発者用)
// ---------------------------------------------------------------------------------------------

/// 点検の 1 回で見る記録の数の上限。超えたら `more: true` と、続きの `next_since` を返す。
pub const APPROVAL_CHECK_LIMIT: usize = 10;

/// 点検の `since` の既定 (今からこの時間だけ前)。
const APPROVAL_CHECK_DEFAULT_HOURS: i64 = 24;

#[derive(Deserialize)]
struct ApprovalCheckQuery {
    since: Option<DateTime<Utc>>,
}

/// 世代の状態の言い方 (点検の `status`): `auto_approved` (自動承認) / `pending` (承認待ち) / `revoked` (取り消し) /
/// `manual` (それ以外の承認済み = 運行管理者・管理者の承認、指を足した世代、移行)。
fn status_label(g: &GenerationRow) -> &'static str {
    match (g.status.as_str(), g.approval_kind.as_deref()) {
        (GEN_PENDING, _) => "pending",
        (GEN_REVOKED, _) => "revoked",
        (_, Some(APPROVAL_AUTO)) => "auto_approved",
        _ => "manual",
    }
}

/// 世代を、今の合格の線で点検する (開発者だけ。Refs ippoan/alc-app-s3#352)。
/// 自動承認 ([`upsert_module_record`]) の本人の側は `chara_verify` が通したかだけで数え、合格の条件 (`passes`) は他の人の側に使う。
/// 登録のときの数は保存していないので、`since` (既定は直近 24 時間) 以降に作った世代ごとに数え直す。自動で承認された
/// 世代だけでなく、承認待ちで止めた世代も載せる (止めた登録が見えないと、線が厳しすぎるのか正しく止めたのかを後から確かめられない)。
/// 絞るのも並べるのも作った時刻 (承認では変わらない):
///
/// - `status`: [`status_label`]。`approved_at` は承認待ちなら null
/// - `verified`: 前の線 (`count_matching_entries` = 自動承認が今使っている数え方) で合った件の数と、件の総数
/// - `passes`: 参考。本人の側を今の合格の線 (`count_passing_entries`) で数えた件の数と、件の総数 (自動承認の判定には使わない)
/// - `others`: 同じ記録が、他の人の承認済みの記録と今の合格の線で合った件の数 (人ごと。合う人だけ)。
///   確かめられなかったときは空で、`others_error` に理由
/// - `auto_approve_now`: 今 登録し直したら自動で承認されるか ([`auto_approve_blocked`] = 登録と同じ判定)
/// - `auto_approve_blocked`: 承認待ちの世代だけ。今の判定で止まる理由。今の判定なら通るときは付けない
///
/// 相手は本人の承認済みの世代で、点検する世代そのものと、それより後に作った世代は外す。記録そのものは返さない。
async fn approval_check(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    headers: HeaderMap,
    Query(query): Query<ApprovalCheckQuery>,
) -> Result<Json<Value>, ApiError> {
    crate::auth_shots::require_developer(&headers)?;
    let since = query
        .since
        .unwrap_or_else(|| Utc::now() - chrono::Duration::hours(APPROVAL_CHECK_DEFAULT_HOURS));
    let mut rows = state
        .templates
        .generations_since(tenant_id, since, APPROVAL_CHECK_LIMIT as i64 + 1)
        .await
        .map_err(|e| internal_error("vein approval_check generations_since", e))?;
    let next_since = rows.get(APPROVAL_CHECK_LIMIT).map(|r| r.created_at);
    rows.truncate(APPROVAL_CHECK_LIMIT);
    let approved = state
        .templates
        .approved_generations(tenant_id)
        .await
        .map_err(|e| internal_error("vein approval_check approved_generations", e))?;
    let records: Vec<Value> = rows
        .iter()
        .map(|row| {
            let mut out = json!({
                "employee_id": row.employee_id,
                "generation": row.generation,
                "device_id": row.registered_device_id,
                "status": status_label(row),
                "updated_at": row.created_at,
                "approved_at": row.approved_at,
            });
            let record = row.served_record();
            let others = others_passing(record, &approved, row.employee_id);
            out["others"] = others
                .iter()
                .flatten()
                .map(|(id, matched)| json!({ "employee_id": id, "matched": matched }))
                .collect();
            if let Err(reason) = &others {
                out["others_error"] = json!(reason);
            }
            let compared: Vec<&str> = approved
                .iter()
                .filter(|g| {
                    g.employee_id == row.employee_id
                        && g.id != row.id
                        && g.created_at < row.created_at
                })
                .map(GenerationRow::served_record)
                .collect();
            if compared.is_empty() {
                out["error"] = json!("no_approved_record");
                return out;
            }
            let (verified, entries) = best_match(
                record,
                compared.iter().copied(),
                crate::auth_shots::count_matching_entries,
            );
            let (passed, passed_entries) = best_match(
                record,
                compared.iter().copied(),
                crate::auth_shots::count_passing_entries,
            );
            out["compared"] = json!(compared.len());
            out["verified"] = json!({ "matched": verified, "entries": entries });
            out["passes"] = json!({ "matched": passed, "entries": passed_entries });
            let blocked = auto_approve_blocked(verified, &others);
            out["auto_approve_now"] = json!(blocked.is_none());
            if let (None, Some(reason)) = (row.approved_at, blocked) {
                out["auto_approve_blocked"] = json!(reason);
            }
            out
        })
        .collect();
    let mut out = json!({
        "since": since,
        "min_matches": AUTO_APPROVE_MIN_MATCHES,
        "logic_version": crate::auth_shots::logic_version(),
        "records": records,
    });
    if next_since.is_some() {
        out["more"] = json!(true);
        out["next_since"] = json!(next_since);
    }
    Ok(Json(out))
}

// ---------------------------------------------------------------------------------------------
// 世代の一覧
// ---------------------------------------------------------------------------------------------

/// 世代 1 つの応答の形 (記録そのものは返さない)。
fn generation_json(g: &GenerationRow, serving: bool, note_count: i64) -> Value {
    json!({
        "id": g.id,
        "generation": g.generation,
        "status": g.status,
        "origin": g.origin,
        "approval_kind": g.approval_kind,
        "registered_device_id": g.registered_device_id,
        "created_at": g.created_at,
        "approved_at": g.approved_at,
        "revoked_at": g.revoked_at,
        "revoke_reason": g.revoke_reason,
        "content_version": g.content_version,
        "entry_count": g.entry_count,
        "served_count": record_count(g.served_record()),
        "record_hash": record_hash(g.served_record()),
        "trim": g.trim.as_ref().map(trim_json),
        "serving": serving,
        "note_count": note_count,
    })
}

/// 印の応答の形 (記録そのものは返さない)。
fn trim_json(t: &GenerationTrim) -> Value {
    json!({
        "id": t.id,
        "removed_indexes": t.removed_indexes,
        "created_at": t.created_at,
        "created_by_user_id": t.created_by_user_id,
    })
}

/// 乗務員 1 人の世代の一覧 (管理者だけ。新しい順。取り消しも)。`serving` = いま全端末に配っている世代 (承認済みで
/// 一番新しい)。承認待ちが `serving` より新しければ、その端末 (`registered_device_id`) だけが使っている。
async fn list_generations(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(employee_id): Path<Uuid>,
) -> Result<Json<Value>, ApiError> {
    require_admin(user)?;
    let gens = state
        .templates
        .generations_of_employee(tenant_id, employee_id)
        .await
        .map_err(|e| internal_error("vein list_generations", e))?;
    let counts = state
        .templates
        .generation_note_counts(tenant_id, employee_id)
        .await
        .map_err(|e| internal_error("vein list_generations generation_note_counts", e))?;
    let serving = gens.iter().find(|g| g.is_approved()).map(|g| g.id);
    let list: Vec<Value> = gens
        .iter()
        .map(|g| {
            let notes = counts
                .iter()
                .find(|c| c.generation_id == g.id)
                .map_or(0, |c| c.count);
            generation_json(g, Some(g.id) == serving, notes)
        })
        .collect();
    Ok(Json(
        json!({ "employee_id": employee_id, "generations": list }),
    ))
}

// ---------------------------------------------------------------------------------------------
// 印 (外した枚)
// ---------------------------------------------------------------------------------------------

/// 世代 `generation_id` の元の記録から `removed` の枚を外した記録を、世代の印にする (効いている印があれば戻してから)。
/// 外す枚の数と残す枚の数は [`check_trim_limits`] の上限。世代が無い・取り消してあれば 404。
async fn trim_generation(
    state: &VeinState,
    tenant_id: Uuid,
    generation: &GenerationRow,
    removed: &[usize],
    created_by: Uuid,
) -> Result<GenerationTrim, ApiError> {
    let (trimmed, removed) = trim_record(&generation.record, removed)?;
    check_trim_limits(&removed, &trimmed)?;
    state
        .templates
        .set_generation_trim(tenant_id, generation.id, &removed, &trimmed, created_by)
        .await
        .map_err(|e| internal_error("vein set_generation_trim", e))?
        .ok_or_else(generation_not_found)
}

/// 外す枚の数と残す枚の数の上限 (6 枚中 2 枚まで外し、4 枚以上残す。2026-12-11 オーナー決定): 外した枚が
/// [`BASE_TRIM_MAX_REMOVED`] 枚を超える・残りが [`BASE_TRIM_MIN_KEPT`] 枚に満たなければ 422
/// (`too_many_removed` / `too_few_remaining`)。
fn check_trim_limits(removed: &[i32], trimmed: &str) -> Result<(), ApiError> {
    if removed.len() > BASE_TRIM_MAX_REMOVED {
        return Err(unprocessable(
            "too_many_removed",
            "一度に抜けるのは 2 本までです",
        ));
    }
    if record_count(trimmed).is_none_or(|n| n < BASE_TRIM_MIN_KEPT) {
        return Err(unprocessable(
            "too_few_remaining",
            "残りが 4 本以上になるように抜いてください",
        ));
    }
    Ok(())
}

/// 世代 `id` を読む。無い・取り消してあれば 404 `generation_not_found`。
async fn live_generation(
    state: &VeinState,
    tenant_id: Uuid,
    id: Uuid,
) -> Result<GenerationRow, ApiError> {
    state
        .templates
        .generation_by_id(tenant_id, id)
        .await
        .map_err(|e| internal_error("vein generation_by_id", e))?
        .filter(|g| g.status != GEN_REVOKED)
        .ok_or_else(generation_not_found)
}

#[derive(Deserialize)]
struct GenerationTrimBody {
    /// 外す枚の位置 (0 始まり、世代の元の記録の中での順。最大 [`BASE_TRIM_MAX_REMOVED`] 枚)
    removed_indexes: Vec<usize>,
}

/// 世代に印を付ける (管理者だけ。Refs ippoan/alc-app#745)。元の記録から `removed_indexes` の枚を外して組み直した記録を、
/// その世代の配る記録にする (元の記録は書き換えない)。世代は全端末に配るので、承認済みの最新の世代なら全端末に効く。
/// 世代の版を進めるので、端末は次の同期で書き直す。200 `{"generation", "trim"}`
async fn create_generation_trim(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(id): Path<Uuid>,
    Json(body): Json<GenerationTrimBody>,
) -> Result<Json<Value>, ApiError> {
    let created_by = require_admin(user)?;
    let generation = live_generation(&state, tenant_id, id).await?;
    let trim = trim_generation(
        &state,
        tenant_id,
        &generation,
        &body.removed_indexes,
        created_by,
    )
    .await?;
    Ok(Json(json!({
        "generation": generation.generation,
        "trim": trim_json(&trim),
    })))
}

/// 世代の印を戻す (管理者だけ)。204、印が無ければ 404 `trim_not_found`。
async fn revert_generation_trim(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    let reverted_by = require_admin(user)?;
    let generation = live_generation(&state, tenant_id, id).await?;
    let Some(trim) = generation.trim else {
        return Err(not_found("trim_not_found"));
    };
    revert_trim_by_id(&state, tenant_id, trim.id, reverted_by, "trim_not_found").await
}

/// 印の id で戻す。`code` は戻せなかった (無い・もう戻した) ときの 404 の code。
async fn revert_trim_by_id(
    state: &VeinState,
    tenant_id: Uuid,
    trim_id: Uuid,
    reverted_by: Uuid,
    code: &str,
) -> Result<StatusCode, ApiError> {
    let reverted = state
        .templates
        .revert_generation_trim(tenant_id, trim_id, reverted_by)
        .await
        .map_err(|e| internal_error("vein revert_generation_trim", e))?;
    if reverted {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(not_found(code))
    }
}

/// 乗務員の、いま全端末に配っている世代 (承認済みで一番新しい)。無ければ 404 `no_approved_module_record`。
async fn serving_generation(
    state: &VeinState,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> Result<GenerationRow, ApiError> {
    let gens = state
        .templates
        .servable_generations(tenant_id, Some(employee_id), None)
        .await
        .map_err(|e| internal_error("vein serving_generation", e))?;
    gens.into_iter()
        .filter(GenerationRow::is_approved)
        .max_by_key(|g| g.generation)
        .ok_or_else(|| not_found("no_approved_module_record"))
}

/// 重複の相手 A (`partner_id`) の材料: A の承認済みの世代の記録 (`"record"`)、無ければ重複の通知で撮った A の 1 本
/// (`"capture"`、端末 `device_id` の行を先に)、どちらも無ければ `(None, None)`。`partner_id` が無ければ探さない。
async fn partner_material(
    state: &VeinState,
    tenant_id: Uuid,
    partner_id: Option<Uuid>,
    employee_id: Uuid,
    device_id: &str,
) -> Result<(Option<&'static str>, Option<String>), ApiError> {
    let Some(partner_id) = partner_id else {
        return Ok((None, None));
    };
    let approved = state
        .templates
        .approved_generations(tenant_id)
        .await
        .map_err(|e| internal_error("vein partner_material approved_generations", e))?;
    // 承認済みで一番新しい世代の記録 (印は見ない。A の指が紛れていないかを元の記録で見るため、相手には配る記録を使う)
    match approved.iter().rev().find(|g| g.employee_id == partner_id) {
        Some(g) => Ok((Some("record"), Some(g.served_record().to_owned()))),
        None => {
            let capture = state
                .templates
                .enrolling_capture(tenant_id, partner_id, employee_id, device_id)
                .await
                .map_err(|e| internal_error("vein enrolling_capture", e))?;
            Ok((capture.is_some().then_some("capture"), capture))
        }
    }
}

#[derive(Deserialize)]
struct TrimCandidatesQuery {
    /// 本を抜く乗務員 (B)
    employee_id: Uuid,
    /// 配る端末 (その端末へ配っている世代を選ぶ。古い画面の口)
    device_id: String,
    /// 重複した登録しようとした人 (A)。省略すると相手の材料は探さず、B の本ごとの「他の本との点数」だけを出す
    partner_id: Option<Uuid>,
}

/// 端末 `device_id` へ配っている世代を読む (承認待ちの自分の世代も含む)。無ければ 404 `no_approved_module_record`。
async fn served_generation(
    state: &VeinState,
    tenant_id: Uuid,
    employee_id: Uuid,
    device_id: &str,
) -> Result<GenerationRow, ApiError> {
    let gens = state
        .templates
        .servable_generations(tenant_id, Some(employee_id), Some(device_id))
        .await
        .map_err(|e| internal_error("vein served_generation", e))?;
    let refs: Vec<&GenerationRow> = gens.iter().collect();
    serve(&refs, Some(device_id), true)
        .map(|s| s.generation.clone())
        .ok_or_else(|| not_found("no_approved_module_record"))
}

/// 本ごとの点数 (管理者だけ。古い口 `GET /vein/record-trims/candidates`。Refs ippoan/alc-app#745)。B (`employee_id`) の、
/// その端末へ配っている世代の元の記録を 1 本ずつに分け、本ごとに [`crate::auth_shots::entry_scores`] で「B の他の本との点数」と
/// 「A (`partner_id`) の材料との点数」を出す。`active_trim` はその世代の効いている印。
/// B の世代が無ければ 404 `no_approved_module_record`、本に分けられなければ 422 `unreadable_record`、
/// A == B は 400 `same_employee` (`partner_id` を指定したときだけ)
async fn record_trim_candidates(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Query(query): Query<TrimCandidatesQuery>,
) -> Result<Json<Value>, ApiError> {
    require_admin(user)?;
    let device_id = check_device_id(&query.device_id)?;
    let (employee_id, partner_id) = (query.employee_id, query.partner_id);
    if partner_id == Some(employee_id) {
        return Err(bad_request(
            "same_employee",
            "本を抜く人と重複した相手が同じです",
        ));
    }
    let generation = served_generation(&state, tenant_id, employee_id, &device_id).await?;
    candidates_json(&state, tenant_id, &generation, partner_id, &device_id).await
}

/// 候補の応答 (本ごとの点数)。`device_id` は相手の材料 (重複の通知の 1 本) を探す端末。
async fn candidates_json(
    state: &VeinState,
    tenant_id: Uuid,
    generation: &GenerationRow,
    partner_id: Option<Uuid>,
    device_id: &str,
) -> Result<Json<Value>, ApiError> {
    let (partner_source, partner) = partner_material(
        state,
        tenant_id,
        partner_id,
        generation.employee_id,
        device_id,
    )
    .await?;
    let templates = crate::auth_shots::entry_scores(&generation.record, partner.as_deref())
        .ok_or_else(unreadable_record)?;
    Ok(Json(json!({
        "employee_id": generation.employee_id,
        "device_id": device_id,
        "generation": generation.generation,
        "generation_id": generation.id,
        "record_kind": "generation",
        "templates": templates,
        "partner_source": partner_source,
        "active_trim": generation.trim.as_ref().map(trim_json),
        "base_trim": generation.trim.as_ref().map(trim_json),
    })))
}

#[derive(Deserialize)]
struct TrimBody {
    employee_id: Uuid,
    device_id: String,
    /// 抜く本の位置 (0 始まり。`GET /vein/record-trims/candidates` の `index`)
    remove_indexes: Vec<usize>,
}

/// 本を抜く (管理者だけ。古い口。Refs ippoan/alc-app#745)。B の、その端末へ配っている世代に印を付ける
/// ([`create_generation_trim`] と同じ。印は世代に付くので全端末に効く)。B の世代が無ければ 404
/// `no_approved_module_record`。200 `{"id", "employee_id", "device_id", "removed_indexes", "created_at", "created_by_user_id"}`
async fn create_record_trim(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Json(body): Json<TrimBody>,
) -> Result<Json<Value>, ApiError> {
    let created_by = require_admin(user)?;
    let device_id = check_device_id(&body.device_id)?;
    let generation = served_generation(&state, tenant_id, body.employee_id, &device_id).await?;
    let trim = trim_generation(
        &state,
        tenant_id,
        &generation,
        &body.remove_indexes,
        created_by,
    )
    .await?;
    Ok(Json(json!({
        "id": trim.id,
        "employee_id": body.employee_id,
        "device_id": device_id,
        "generation": generation.generation,
        "removed_indexes": trim.removed_indexes,
        "created_at": trim.created_at,
        "created_by_user_id": trim.created_by_user_id,
    })))
}

/// 本を抜いた記録 (世代の印) を元に戻す (管理者だけ。古い口)。204、無いか もう戻したなら 404 `record_trim_not_found`
async fn revert_record_trim(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    let reverted_by = require_admin(user)?;
    revert_trim_by_id(&state, tenant_id, id, reverted_by, "record_trim_not_found").await
}

/// 効いている印の一覧 (管理者だけ。新しい順。乗務員の氏名・世代つき、記録は返さない)。200 `{"trims": [...]}`
async fn list_record_trims(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
) -> Result<Json<Value>, ApiError> {
    require_admin(user)?;
    let trims = state
        .templates
        .list_generation_trims(tenant_id)
        .await
        .map_err(|e| internal_error("vein list_generation_trims", e))?;
    Ok(Json(json!({ "trims": trims })))
}

#[derive(Deserialize)]
struct BaseTrimCandidatesQuery {
    /// 重複した登録しようとした人 (A)。省略すると相手の材料は探さない
    partner_id: Option<Uuid>,
}

/// 基の記録の本ごとの点数 (管理者だけ。古い口。Refs ippoan/alc-app#745)。基 = 承認済みで一番新しい世代。点数の出し方は
/// [`record_trim_candidates`] と同じ。世代が無ければ 404 `no_approved_module_record`、A == B は 400 `same_employee`。
async fn base_trim_candidates(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(employee_id): Path<Uuid>,
    Query(query): Query<BaseTrimCandidatesQuery>,
) -> Result<Json<Value>, ApiError> {
    require_admin(user)?;
    if query.partner_id == Some(employee_id) {
        return Err(bad_request(
            "same_employee",
            "本を抜く人と重複した相手が同じです",
        ));
    }
    let generation = serving_generation(&state, tenant_id, employee_id).await?;
    candidates_json(&state, tenant_id, &generation, query.partner_id, "").await
}

#[derive(Deserialize)]
struct BaseTrimBody {
    /// 抜く本の位置 (0 始まり。最大 [`BASE_TRIM_MAX_REMOVED`] 本)
    removed_indexes: Vec<usize>,
}

/// 基の記録から本を抜く (管理者だけ。古い口)。承認済みで一番新しい世代に印を付ける ([`create_generation_trim`] と同じ)。
/// 200 `{"employee_id", "removed_indexes", "base_trimmed_at", "updated_at"}`
async fn create_base_trim(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(employee_id): Path<Uuid>,
    Json(body): Json<BaseTrimBody>,
) -> Result<Json<Value>, ApiError> {
    let trimmed_by = require_admin(user)?;
    let generation = serving_generation(&state, tenant_id, employee_id).await?;
    let trim = trim_generation(
        &state,
        tenant_id,
        &generation,
        &body.removed_indexes,
        trimmed_by,
    )
    .await?;
    Ok(Json(json!({
        "employee_id": employee_id,
        "generation": generation.generation,
        "removed_indexes": trim.removed_indexes,
        "base_trimmed_at": trim.created_at,
        "updated_at": trim.created_at,
    })))
}

/// 基の記録に付けた印を戻す (管理者だけ。古い口)。204、印が無ければ 404 `base_trim_not_found`
async fn revert_base_trim(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(employee_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    let reverted_by = require_admin(user)?;
    let generation = serving_generation(&state, tenant_id, employee_id).await?;
    let Some(trim) = generation.trim else {
        return Err(not_found("base_trim_not_found"));
    };
    revert_trim_by_id(
        &state,
        tenant_id,
        trim.id,
        reverted_by,
        "base_trim_not_found",
    )
    .await
}

// ---------------------------------------------------------------------------------------------
// 端末ごとの配り方の見え方
// ---------------------------------------------------------------------------------------------

/// 端末 1 台に配っている世代の見え方 (`GET /vein/templates/{employee_id}/served-devices` の 1 件)。
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
struct ServedDevice {
    device_id: String,
    /// 古い画面の言い方: `base` (承認済みの世代) / `own` (この端末だけの承認待ちの世代) / `trimmed` (印が効いている) /
    /// `excluded` (この端末で一時的に外していて何も配らない)
    record_kind: &'static str,
    /// 配っている世代の番号 (配らなければ null)
    generation: Option<i32>,
    /// `approved` / `pending_own` (配らなければ null)
    generation_state: Option<&'static str>,
    /// 配っている記録の件数 (枚。読めなければ・配らなければ null)
    record_count: Option<usize>,
    /// 配っている記録の版 (配らなければ null)
    updated_at: Option<DateTime<Utc>>,
    record_hash: Option<String>,
    /// 配っている記録から外してある枚の位置 (0 始まり、元の記録の中での順。外していなければ空)
    removed_indexes: Vec<i32>,
    sync: ServedSync,
}

/// 端末が最後に書いた報告と、配っている版との比べ。
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
struct ServedSync {
    /// `synced` (配っている記録と hash が同じ) / `stale` (報告はあるが hash が違う = 古い版か別の記録) / `none` (報告なし、
    /// または記録を配っていない)
    state: &'static str,
    slot: Option<i32>,
    record_hash: Option<String>,
    record_updated_at: Option<DateTime<Utc>>,
    written_at: Option<DateTime<Utc>>,
    reported_at: Option<DateTime<Utc>>,
}

/// 端末 `device_id` へ配っている世代を [`serve`] と同じ規則で組み、見え方にする。`excluded` = その端末で一時的に外している、
/// `report` = その端末の最後の報告。
fn served_device(
    gens: &[&GenerationRow],
    device_id: &str,
    excluded: bool,
    report: Option<&SyncReportRow>,
) -> ServedDevice {
    let served = (!excluded)
        .then(|| serve(gens, Some(device_id), true))
        .flatten();
    let record_kind = match &served {
        None if excluded => "excluded",
        None => "none",
        Some(s) if s.generation.trim.is_some() => "trimmed",
        Some(s) if s.state == "pending_own" => "own",
        Some(_) => "base",
    };
    let hash = served.map(|s| record_hash(s.generation.served_record()));
    let state = match (report, &hash) {
        (Some(r), Some(h)) if &r.record_hash == h => "synced",
        (Some(_), Some(_)) => "stale",
        _ => "none",
    };
    ServedDevice {
        device_id: device_id.to_owned(),
        record_kind,
        generation: served.map(|s| s.generation.generation),
        generation_state: served.map(|s| s.state),
        record_count: served.and_then(|s| record_count(s.generation.served_record())),
        updated_at: served.map(|s| s.generation.content_version),
        record_hash: hash,
        removed_indexes: served
            .and_then(|s| s.generation.trim.as_ref())
            .map(|t| t.removed_indexes.clone())
            .unwrap_or_default(),
        sync: ServedSync {
            state,
            slot: report.map(|r| r.slot),
            record_hash: report.map(|r| r.record_hash.clone()),
            record_updated_at: report.map(|r| r.record_updated_at),
            written_at: report.map(|r| r.written_at),
            reported_at: report.map(|r| r.reported_at),
        },
    }
}

#[derive(Deserialize)]
struct ServedDevicesQuery {
    /// 端末の一覧 (カンマ区切り。画面が端末の一覧から渡す)。サーバーが知っている端末 (世代を登録した端末・報告) には
    /// 足される。形が不正な id は 422 `invalid_device_id`
    device_ids: Option<String>,
}

/// 乗務員 1 人の記録を各端末へ何として配っているかと、端末が最後に書いた版 (管理者だけ。Refs ippoan/alc-app#745)。
/// 端末ごとに [`serve`] を試して、配る世代・件数・版・印が効いているかを返し、端末の報告
/// (`POST /vein/device-sync-reports`) と突き合わせる。記録そのものは返さない。配る世代も承認待ちの世代も無ければ 404
/// `no_approved_module_record`。`base` はいま全端末に配っている世代 (承認済みで一番新しい)、`pending` はそれより新しい承認待ちの
/// 世代 (登録した端末だけが使う)。
async fn served_devices(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(employee_id): Path<Uuid>,
    Query(query): Query<ServedDevicesQuery>,
) -> Result<Json<Value>, ApiError> {
    require_admin(user)?;
    let gens = state
        .templates
        .servable_generations(tenant_id, Some(employee_id), None)
        .await
        .map_err(|e| internal_error("vein served_devices servable_generations", e))?;
    if gens.is_empty() {
        return Err(not_found("no_approved_module_record"));
    }
    let exclusions = state
        .templates
        .list_device_exclusions(tenant_id)
        .await
        .map_err(|e| internal_error("vein served_devices exclusions", e))?;
    let reports = state
        .templates
        .sync_reports_of_employee(tenant_id, employee_id)
        .await
        .map_err(|e| internal_error("vein served_devices sync_reports", e))?;
    let mut ids: std::collections::BTreeSet<String> = gens
        .iter()
        .filter_map(|g| g.registered_device_id.clone())
        .chain(
            exclusions
                .iter()
                .filter(|x| x.employee_id == employee_id)
                .map(|x| x.device_id.clone()),
        )
        .chain(reports.iter().map(|r| r.device_id.clone()))
        .collect();
    for raw in query.device_ids.as_deref().unwrap_or("").split(',') {
        if raw.is_empty() {
            continue;
        }
        if !crate::routes::valid_device_id(raw) {
            return Err(unprocessable(
                "invalid_device_id",
                "device_ids は 1〜64 文字の英数字と : _ - だけをカンマで区切って送ってください",
            ));
        }
        ids.insert(crate::routes::normalize_device_id(raw));
    }
    let refs: Vec<&GenerationRow> = gens.iter().collect();
    let served: Vec<ServedDevice> = ids
        .iter()
        .map(|id| {
            served_device(
                &refs,
                id,
                exclusions
                    .iter()
                    .any(|x| x.employee_id == employee_id && &x.device_id == id),
                reports.iter().find(|r| &r.device_id == id),
            )
        })
        .collect();
    let latest = gens
        .iter()
        .filter(|g| g.is_approved())
        .max_by_key(|g| g.generation);
    let pending: Vec<Value> = gens
        .iter()
        .filter(|g| g.status == GEN_PENDING)
        .map(|g| {
            json!({
                "generation": g.generation,
                "generation_id": g.id,
                "registered_device_id": g.registered_device_id,
                "created_at": g.created_at,
                "newer_than_serving": latest.is_none_or(|l| g.generation > l.generation),
            })
        })
        .collect();
    Ok(Json(json!({
        "employee_id": employee_id,
        "base": latest.map(|g| json!({
            "generation": g.generation,
            "generation_id": g.id,
            "updated_at": g.content_version,
            "record_count": record_count(g.served_record()),
            "record_hash": record_hash(g.served_record()),
            "base_trim": g.trim.as_ref().map(|t| json!({
                "removed_indexes": t.removed_indexes,
                "trimmed_at": t.created_at,
                "trimmed_by_user_id": t.created_by_user_id,
            })),
        })),
        "pending": pending,
        "devices": served,
    })))
}

// ---------------------------------------------------------------------------------------------
// 備考
// ---------------------------------------------------------------------------------------------

/// 備考の本文の長さの上限 (文字数。表の CHECK と同じ) と、タグの数・長さの上限。
const NOTE_BODY_MAX: usize = 1000;
const NOTE_TAGS_MAX: usize = 10;
const NOTE_TAG_LEN_MAX: usize = 32;
/// 備考の検索の件数の既定と上限。
const NOTES_LIMIT_DEFAULT: i64 = 100;
const NOTES_LIMIT_MAX: i64 = 500;

#[derive(Deserialize)]
struct NoteBody {
    body: String,
    #[serde(default)]
    tags: Vec<String>,
}

/// 世代の備考を書く (管理者だけ。端末では書かない)。書いた人はログインした管理者。追記だけで、間違いは取り下げる。
/// 本文は 1〜[`NOTE_BODY_MAX`] 文字 (前後の空白は除く)、タグは [`NOTE_TAGS_MAX`] 個まで・各 1〜[`NOTE_TAG_LEN_MAX`] 文字
/// (違えば 422 `invalid_note`)。世代が無ければ 404 `generation_not_found`。200 で書いた備考を返す。
async fn add_note(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(id): Path<Uuid>,
    Json(body): Json<NoteBody>,
) -> Result<Json<Value>, ApiError> {
    let author = require_admin(user)?;
    let text = body.body.trim();
    let tags: Vec<String> = body.tags.iter().map(|t| t.trim().to_owned()).collect();
    let bad_tag = |t: &String| t.is_empty() || t.chars().count() > NOTE_TAG_LEN_MAX;
    if text.is_empty()
        || text.chars().count() > NOTE_BODY_MAX
        || tags.len() > NOTE_TAGS_MAX
        || tags.iter().any(bad_tag)
    {
        return Err(unprocessable(
            "invalid_note",
            "本文は 1〜1000 文字、タグは 10 個まで・各 1〜32 文字で送ってください",
        ));
    }
    let note = state
        .templates
        .add_generation_note(tenant_id, id, text, &tags, author)
        .await
        .map_err(|e| internal_error("vein add_generation_note", e))?
        .ok_or_else(generation_not_found)?;
    Ok(Json(json!(note)))
}

/// 世代の備考の一覧 (管理者だけ。古い順。取り下げたものも `retracted_at` つきで返す)。
async fn list_notes(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(id): Path<Uuid>,
) -> Result<Json<Value>, ApiError> {
    require_admin(user)?;
    let notes = state
        .templates
        .generation_notes(tenant_id, id)
        .await
        .map_err(|e| internal_error("vein generation_notes", e))?;
    Ok(Json(json!({ "notes": notes })))
}

#[derive(Deserialize)]
struct NoteSearchQuery {
    /// 本文の部分一致
    query: Option<String>,
    tag: Option<String>,
    employee_id: Option<Uuid>,
    limit: Option<i64>,
}

/// 備考の検索 (管理者だけ。取り下げを除く、新しい順)。本文の部分一致 (`query`)・タグ・乗務員で絞る。件数は既定
/// [`NOTES_LIMIT_DEFAULT`]・最大 [`NOTES_LIMIT_MAX`]。空の `query`・`tag` は絞らない。
async fn search_notes(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Query(q): Query<NoteSearchQuery>,
) -> Result<Json<Value>, ApiError> {
    require_admin(user)?;
    let search = NoteSearch {
        query: q.query.filter(|s| !s.trim().is_empty()),
        tag: q.tag.filter(|s| !s.trim().is_empty()),
        employee_id: q.employee_id,
        limit: q
            .limit
            .unwrap_or(NOTES_LIMIT_DEFAULT)
            .clamp(1, NOTES_LIMIT_MAX),
    };
    let notes = state
        .templates
        .search_generation_notes(tenant_id, &search)
        .await
        .map_err(|e| internal_error("vein search_generation_notes", e))?;
    Ok(Json(json!({ "notes": notes })))
}

/// 備考を取り下げる (管理者だけ。消さず、取り下げた印と人を残す)。204、無いか もう取り下げてあれば 404 `note_not_found`。
async fn retract_note(
    State(state): State<VeinState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    user: Option<Extension<AuthUser>>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    let retracted_by = require_admin(user)?;
    let retracted = state
        .templates
        .retract_generation_note(tenant_id, id, retracted_by)
        .await
        .map_err(|e| internal_error("vein retract_generation_note", e))?;
    if retracted {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(not_found("note_not_found"))
    }
}

/// study-check の判定 1 回の記録。learned = 件数、passed = 持ち主に合格して他の誰とも合わない件、owner_failed = 持ち主に
/// 合格しない件、others_matched = 他の人とも合う件、kept = 返した件数 (返さなければ `None`)。`slot` は 10〜100 だけ残す
fn study_check_event(
    judged: &crate::refine::StudyJudge,
    body: &StudyCheckBody,
    device_id: String,
    employee_id: Uuid,
    kept: Option<usize>,
) -> NewStudyCheckEvent {
    let count = |f: &dyn Fn(&crate::refine::EntryJudge) -> bool| {
        judged.entries.iter().filter(|(j, _)| f(j)).count() as i32
    };
    NewStudyCheckEvent {
        device_id,
        slot: body
            .slot
            .filter(|s| (10..=100).contains(s))
            .map(|s| s as i32),
        employee_id,
        keep: body.keep,
        learned: judged.learned as i32,
        passed: count(&|j| j.owner_pass && j.others.is_empty()),
        owner_failed: count(&|j| !j.owner_pass),
        others_matched: count(&|j| !j.others.is_empty()),
        kept: kept.map(|k| k as i32),
    }
}
