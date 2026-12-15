//! `repo::sql` の定数を、テストの process の中で起こす組み込みの PostgreSQL で確かめる
//! (Refs ippoan/rust-alc-api#721 / ippoan/rust-alc-api#727)。
//!
//! 口の分岐 (422 / 0〜2 人 / 501 人 / 書き戻しの競合) は `src/routes_tests.rs` が fake の repo で見る。
//! ここは SQL の側 — `ON CONFLICT (tenant_id, employee_id)` の upsert・`updated_at` を条件にした書き戻し・
//! 削除済みの乗務員の除外・テナント分離 (`WHERE tenant_id` と RLS が合わさった結果) — と、登録 → 照合で当たる → 学習後のテンプレートが
//! 書き戻される、の一連を固定する (backend に在った `tests/vein_templates_test.rs` の 4 本と同じ事柄)。
//! 加えて `current_user` と、`tokio_postgres::Error` → `DbError` の写し (DB のエラー / DB でない失敗) を通す。
//! RLS が実際に行を止めることは ippoan/alc-migrations の CI (`ci/check_rls_rows.sql`、全部の表を実行用ロールから実際の行で) が確かめる。ここでは確かめない。
//!
//! repo は worker が使うものと同じ実装 ([`alc_vein::pg::PgVeinTemplates`]) — メソッド 1 回 = 1 トランザクション、
//! `BEGIN` → `alc_worker_db::SET_TENANT` → `repo::sql` の定数 (型付きの名前なしの文) → `COMMIT`。
//! 写しは持たない。接続だけ native の tokio-postgres でここが張る (Refs ippoan/rust-alc-api#723)。
//!
//! DB は `pglite-oxide` (PostgreSQL 17.5) をテストごとに 1 つ起こす (`embedded/mod.rs`)。**docker も外の DB も
//! env も要らず**、`#[ignore]` でもない (`cargo test -p alc-vein` と `cargo llvm-cov` に入る)。回し方:
//!
//! ```bash
//! bash scripts/fetch-migrations.sh && cargo test -p alc-vein --test sql_db
//! ```
//!
//! - **migration が未取得 (`container/.alc-migrations` が無い) なら失敗する** (skip して緑にしない)
//! - ロールは RLS が効く `alc_api_app` (superuser / BYPASSRLS / 表の所有者なら、準備の `Embedded::start` が落とす)
//! - **同時に張れる接続は 1 本。** 準備の接続と repo の接続を**順に**張り替える (閉じ切ってから次を張る)
//! - 直結で流す。PgBouncer (transaction mode) 越しの確かめは `tests/run-local.sh` が持つ
//!
//! 特徴量は `alc_vein::matcher::synth` の合成 (0xBDBD 構造体)。

mod embedded;

use std::collections::BTreeMap;
use std::sync::Arc;

use alc_core_wasm::{AuthUser, DbError, TenantId};
use alc_vein::auth_shots::{Candidate, Judgment, NewAuthShot};
use alc_vein::matcher::{self, synth};
use alc_vein::pg::PgVeinTemplates;
use alc_vein::repo::{
    ApproveByEmployee, Approver, GenApproval, GenSelector, GenerationRow, NewGeneration,
    NewSyncReport, NoteSearch, RevokeOutcome, VeinTemplatesRepository, APPROVAL_AUTO,
    APPROVAL_STRICT_LINE, FORMAT_CHARA, FORMAT_MODULE, ORIGIN_ADD_FINGER, ORIGIN_GROW,
    ORIGIN_REGISTER,
};
use alc_vein::routes::tenant_router;
use alc_vein::VeinState;
use alc_worker_db::PgClient;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Extension;
use base64::{engine::general_purpose::STANDARD, Engine};
use embedded::{employee, set_roles, soft_delete_employee, tenant, Embedded, APP_ROLE};
use serde_json::{json, Value};
use tokio_postgres::types::Type;
use tower::ServiceExt;
use uuid::Uuid;

fn hex(seed: u64) -> String {
    synth::hex(&synth::chara(seed))
}

/// 登録の口 (`PUT /vein/templates/{id}` と `…/module`) へ送る本文に、同意の文面の版が無ければ足す
/// (登録は同意が要る。`consent_version: null` を明示した本文はそのまま送る)。
fn with_consent(method: &str, uri: &str, body: Value) -> Value {
    let path = uri.split('?').next().unwrap_or(uri);
    let rest = path.strip_prefix("/vein/templates/").unwrap_or("");
    let registers = method == "PUT"
        && !rest.is_empty()
        && (!rest.contains('/') || (rest.ends_with("/module") && rest.matches('/').count() == 1));
    match body {
        Value::Object(mut m) if registers && !m.contains_key("consent_version") => {
            m.insert("consent_version".into(), json!("sql-test"));
            Value::Object(m)
        }
        other => other,
    }
}

/// 口 (`routes::tenant_router`) を `tenant_id` で叩く (端末の鍵 = `AuthUser` 無し)。
async fn send(
    repo: &Arc<PgVeinTemplates>,
    tenant_id: Uuid,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    send_as(repo, tenant_id, None, method, uri, body).await
}

/// `send` に、追加のリクエストヘッダ (`X-Device-Id`) を付けたもの。
async fn send_with_device(
    repo: &Arc<PgVeinTemplates>,
    tenant_id: Uuid,
    device: &str,
    uri: &str,
    body: Value,
) -> (StatusCode, Value) {
    let state = VeinState {
        templates: repo.clone(),
        auth_shot_key: None,
        mailer: None,
        labels: None,
        enroll_trail: None,
    };
    let app = tenant_router()
        .with_state(state)
        .layer(Extension(TenantId(tenant_id)));
    let req = Request::builder()
        .method("PUT")
        .uri(uri)
        .header("content-type", "application/json")
        .header("x-device-id", device)
        .body(Body::from(with_consent("PUT", uri, body).to_string()))
        .unwrap();
    let res = app.oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// `POST` (端末の token。`device` が None なら `X-Device-Id` を付けない)。同意の欄は付けない。
async fn send_post(
    repo: &Arc<PgVeinTemplates>,
    tenant_id: Uuid,
    device: Option<&str>,
    uri: &str,
    body: Value,
) -> (StatusCode, Value) {
    let state = VeinState {
        templates: repo.clone(),
        auth_shot_key: None,
        mailer: None,
        labels: None,
        enroll_trail: None,
    };
    let app = tenant_router()
        .with_state(state)
        .layer(Extension(TenantId(tenant_id)));
    let mut req = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json");
    if let Some(device) = device {
        req = req.header("x-device-id", device);
    }
    let res = app
        .oneshot(req.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// `role` が `Some` なら、tenant_header が復元する `AuthUser` を付けて叩く (user_id は `admin_id()`)。
async fn send_as(
    repo: &Arc<PgVeinTemplates>,
    tenant_id: Uuid,
    role: Option<&str>,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let state = VeinState {
        templates: repo.clone(),
        auth_shot_key: None,
        mailer: None,
        labels: None,
        enroll_trail: None,
    };
    let mut app = tenant_router()
        .with_state(state)
        .layer(Extension(TenantId(tenant_id)));
    if let Some(role) = role {
        app = app.layer(Extension(AuthUser {
            user_id: admin_id(),
            email: "admin@example.com".to_string(),
            name: String::new(),
            tenant_id,
            tenant_slug: None,
            role: role.to_string(),
        }));
    }
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(body.map_or_else(Body::empty, |b| {
            Body::from(with_consent(method, uri, b).to_string())
        }))
        .unwrap();
    let res = app.oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn put_template(
    repo: &Arc<PgVeinTemplates>,
    tenant_id: Uuid,
    employee_id: Uuid,
    seed: u64,
) -> (StatusCode, Value) {
    let body = json!({ "charas": [hex(seed), hex(seed)] });
    let uri = format!("/vein/templates/{employee_id}");
    send(repo, tenant_id, "PUT", &uri, Some(body)).await
}

/// 承認する管理者の user_id。
fn admin_id() -> Uuid {
    Uuid::from_u128(0xAD)
}

/// 登録して管理者が承認する (照合・一覧に載る)。PUT の結果を返す。
async fn put_approved(
    repo: &Arc<PgVeinTemplates>,
    tenant_id: Uuid,
    employee_id: Uuid,
    seed: u64,
) -> (StatusCode, Value) {
    let (status, put) = put_template(repo, tenant_id, employee_id, seed).await;
    if status == StatusCode::OK {
        let (approved, _) = approve(repo, tenant_id, employee_id, &put["updated_at"]).await;
        assert_eq!(approved, StatusCode::NO_CONTENT, "{put}");
    }
    (status, put)
}

/// 管理者として承認する。
async fn approve(
    repo: &Arc<PgVeinTemplates>,
    tenant_id: Uuid,
    employee_id: Uuid,
    updated_at: &Value,
) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{employee_id}/approve");
    let body = json!({ "updated_at": updated_at });
    send_as(repo, tenant_id, Some("admin"), "POST", &uri, Some(body)).await
}

/// 管理者として承認待ちの一覧を読む。
async fn pending(repo: &Arc<PgVeinTemplates>, tenant_id: Uuid) -> Value {
    let uri = "/vein/templates/pending";
    let (status, v) = send_as(repo, tenant_id, Some("admin"), "GET", uri, None).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    v
}

/// 管理者として承認済みの一覧を読む。
async fn approved(repo: &Arc<PgVeinTemplates>, tenant_id: Uuid) -> Value {
    let uri = "/vein/templates/approved";
    let (status, v) = send_as(repo, tenant_id, Some("admin"), "GET", uri, None).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    v
}

/// 管理者として登録を消す (DELETE は管理者だけ)。
async fn delete_as_admin(
    repo: &Arc<PgVeinTemplates>,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> (StatusCode, Value) {
    let uri = format!("/vein/templates/{employee_id}");
    send_as(repo, tenant_id, Some("admin"), "DELETE", &uri, None).await
}

async fn identify(repo: &Arc<PgVeinTemplates>, tenant_id: Uuid, seed: u64) -> Value {
    let body = json!({ "chara": hex(seed) });
    let (status, v) = send(repo, tenant_id, "POST", "/vein/identify", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    v
}

async fn list(repo: &Arc<PgVeinTemplates>, tenant_id: Uuid) -> Value {
    let (status, v) = send(repo, tenant_id, "GET", "/vein/templates", None).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    v
}

fn templates(list: &Value) -> &Vec<Value> {
    list["templates"].as_array().unwrap()
}

fn row_of(list: &Value, employee_id: Uuid) -> Value {
    templates(list)
        .iter()
        .find(|t| t["employee_id"] == employee_id.to_string())
        .unwrap()
        .clone()
}

/// 当たった乗務員の名前を返し、学習後のテンプレートを DB に書き戻す。
#[tokio::test(flavor = "multi_thread")]
async fn enroll_identify_writes_back_learned_template() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let t = tenant(&mut prep.inner, "Vein Roundtrip Tenant").await;
    let yamada = employee(&mut prep.inner, t, "山田 太郎").await;
    let suzuki = employee(&mut prep.inner, t, "鈴木 花子").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;

    let (status, put) = put_approved(r, t, yamada, 11).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    assert_eq!(put["employee_id"], yamada.to_string());
    assert!(put["updated_at"].is_string());
    assert_eq!(put_approved(r, t, suzuki, 12).await.0, StatusCode::OK);

    let before = list(r, t).await;
    assert_eq!(before["logic_version"], vein_match_search::VERSION);
    assert_eq!(templates(&before).len(), 2);
    let yamada_before = row_of(&before, yamada);

    let hit = identify(r, t, 11).await;
    assert_eq!(hit, json!({ "employee_id": yamada, "name": "山田 太郎" }));

    // 学習後のテンプレートが書き戻され、updated_at が進む (鈴木さんの行は触らない)
    let after = list(r, t).await;
    let yamada_after = row_of(&after, yamada);
    assert_ne!(yamada_after["template"], yamada_before["template"]);
    assert_ne!(yamada_after["updated_at"], yamada_before["updated_at"]);
    assert_eq!(row_of(&after, suzuki), row_of(&before, suzuki));

    // 書き戻したテンプレートでも同じ指で当たる (import_temp_b64 で読み戻せる)
    let learned = yamada_after["template"].as_str().unwrap();
    let again = matcher::identify(&[learned], &synth::chara(11), 0).unwrap();
    assert_eq!(again.unreadable, Vec::<usize>::new());
    assert!(again.hit.is_some());

    // 登録していない指は外れ
    assert_eq!(identify(r, t, 13).await, json!({ "employee_id": null }));
    repo.close().await;
    db.shutdown();
}

/// 同じ乗務員の PUT は 1 行を上書きし、別の指に置き換わる。
#[tokio::test(flavor = "multi_thread")]
async fn put_upserts_one_row_per_employee() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let t = tenant(&mut prep.inner, "Vein Upsert Tenant").await;
    let yamada = employee(&mut prep.inner, t, "山田").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;

    assert_eq!(put_approved(r, t, yamada, 21).await.0, StatusCode::OK);
    assert_eq!(put_approved(r, t, yamada, 22).await.0, StatusCode::OK);
    assert_eq!(templates(&list(r, t).await).len(), 1);
    assert_eq!(identify(r, t, 22).await["employee_id"], yamada.to_string());
    assert_eq!(identify(r, t, 21).await["employee_id"], Value::Null);

    // 未対応の形式は 422 で、登録は変わらない (照合の学習で変わった後の一覧と比べる)
    let listed = list(r, t).await;
    let body = json!({ "charas": ["9911AABB"] });
    let uri = format!("/vein/templates/{yamada}");
    let (status, v) = send(r, t, "PUT", &uri, Some(body)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["error"], "unsupported_chara_format");
    assert!(list(r, t).await == listed, "422 の PUT で登録が変わった");
    repo.close().await;
    db.shutdown();
}

/// 読んだ後に登録し直されていたら、学習の書き戻しは 0 行で捨てる。
#[tokio::test(flavor = "multi_thread")]
async fn update_learned_discards_on_conflict() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let t = tenant(&mut prep.inner, "Vein Conflict Tenant").await;
    let yamada = employee(&mut prep.inner, t, "山田").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;

    assert_eq!(put_approved(r, t, yamada, 31).await.0, StatusCode::OK);
    let read = r.list(t, FORMAT_CHARA).await.unwrap().remove(0);

    // 間に登録し直し (updated_at が進む)
    assert_eq!(put_approved(r, t, yamada, 32).await.0, StatusCode::OK);
    let written = r
        .update_learned(t, read.id, "stale", read.updated_at)
        .await
        .unwrap();
    assert!(!written);
    let now = r.list(t, FORMAT_CHARA).await.unwrap().remove(0);
    assert_ne!(now.template, "stale");

    // 読んだ値のままなら書ける
    let written = r
        .update_learned(t, now.id, "fresh", now.updated_at)
        .await
        .unwrap();
    assert!(written);
    let fresh = r.list(t, FORMAT_CHARA).await.unwrap().remove(0);
    assert_eq!(fresh.template, "fresh");
    assert!(fresh.updated_at > now.updated_at);
    repo.close().await;
    db.shutdown();
}

/// 別テナントからは見えず・当たらず・登録できない。削除済みの乗務員は除く。
#[tokio::test(flavor = "multi_thread")]
async fn tenant_isolation_and_deleted_employees() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Vein Tenant A").await;
    let b = tenant(&mut prep.inner, "Vein Tenant B").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let tanaka = employee(&mut prep.inner, a, "田中").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    assert_eq!(put_approved(r, a, yamada, 41).await.0, StatusCode::OK);
    assert_eq!(put_approved(r, a, tanaka, 42).await.0, StatusCode::OK);

    assert_eq!(list(r, b).await["templates"], json!([]));
    assert_eq!(identify(r, b, 41).await, json!({ "employee_id": null }));
    let (status, v) = put_template(r, b, yamada, 41).await;
    assert_eq!(
        (status, v["error"].clone()),
        (StatusCode::NOT_FOUND, json!("employee_not_found"))
    );

    // 乗務員を削除 (soft delete) すると、一覧にも照合にも出ず、登録もできない
    // (準備の接続は repo の接続と同時に持てないので、張り替える)
    repo.close().await;
    let mut prep = db.client(APP_ROLE).await;
    soft_delete_employee(&mut prep.inner, a, tanaka).await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    assert_eq!(templates(&list(r, a).await).len(), 1);
    assert_eq!(identify(r, a, 42).await, json!({ "employee_id": null }));
    assert_eq!(
        put_template(r, a, tanaka, 42).await.0,
        StatusCode::NOT_FOUND
    );
    // PUT の上限判定の人数も削除済みを数えない (identify と同じ条件)
    let counted = r.registration_count(a, yamada).await;
    assert_eq!(counted.unwrap(), (1, true));
    let counted = r.registration_count(a, tanaka).await;
    assert_eq!(counted.unwrap(), (1, false));

    // テンプレートの削除: 204 → 2 回目は 404。別テナントからは消せない
    // (別テナントへは管理者でも 404。403 で先に止まると RLS を見なくなるので管理者を付ける)
    assert_eq!(delete_as_admin(r, b, yamada).await.0, StatusCode::NOT_FOUND);
    assert_eq!(
        delete_as_admin(r, a, yamada).await.0,
        StatusCode::NO_CONTENT
    );
    let (status, v) = delete_as_admin(r, a, yamada).await;
    assert_eq!(
        (status, v["error"].clone()),
        (StatusCode::NOT_FOUND, json!("vein_template_not_found"))
    );
    assert_eq!(list(r, a).await["templates"], json!([]));
    repo.close().await;
    db.shutdown();
}

/// 承認済みの一覧は承認済みだけを (テンプレートなしで) 返し、別テナント・削除済みの乗務員は載せない。
/// 管理者以外は 403 で、DELETE も管理者だけ (承認済みの削除で一覧から消える)。
#[tokio::test(flavor = "multi_thread")]
async fn approved_list_and_admin_only_delete() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Vein Approved Tenant A").await;
    let b = tenant(&mut prep.inner, "Vein Approved Tenant B").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let tanaka = employee(&mut prep.inner, a, "田中").await;
    let sato = employee(&mut prep.inner, a, "佐藤").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;

    // 承認済み 2 人 (山田・田中) と承認待ち 1 人 (佐藤)
    let (_, yamada_put) = put_approved(r, a, yamada, 61).await;
    assert_eq!(put_approved(r, a, tanaka, 62).await.0, StatusCode::OK);
    assert_eq!(put_template(r, a, sato, 63).await.0, StatusCode::OK);

    // 承認済みだけが employee_id と updated_at の 2 つで出る。承認待ちは pending のまま
    let listed = approved(r, a).await;
    assert_eq!(listed.as_array().unwrap().len(), 2);
    assert_eq!(listed[0]["employee_id"], yamada.to_string());
    assert_eq!(listed[0]["updated_at"], yamada_put["updated_at"]);
    assert_eq!(listed[0].as_object().unwrap().len(), 2);
    assert_eq!(pending(r, a).await[0]["employee_id"], sato.to_string());
    assert_eq!(approved(r, b).await, json!([]));

    // 管理者以外 (AuthUser 無し・admin 以外) は一覧も DELETE も 403 で、何も消えない
    let path = format!("/vein/templates/{yamada}");
    for role in [None, Some("user")] {
        let uri = "/vein/templates/approved";
        assert_eq!(
            send_as(r, a, role, "GET", uri, None).await.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send_as(r, a, role, "DELETE", &path, None).await.0,
            StatusCode::FORBIDDEN
        );
    }
    assert_eq!(approved(r, a).await.as_array().unwrap().len(), 2);

    // 乗務員の削除 (soft delete) で一覧から消え、承認済みの DELETE でも消える
    repo.close().await;
    let mut prep = db.client(APP_ROLE).await;
    soft_delete_employee(&mut prep.inner, a, tanaka).await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    assert_eq!(approved(r, a).await.as_array().unwrap().len(), 1);
    assert_eq!(
        delete_as_admin(r, a, yamada).await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(approved(r, a).await, json!([]));
    repo.close().await;
    db.shutdown();
}

/// 登録は承認待ちで、照合にも一覧にも載らない。管理者が `updated_at` を固定して承認すると載る。
/// 登録し直すと承認待ちに戻り、別テナントからは承認できず、管理者以外は 403。
#[tokio::test(flavor = "multi_thread")]
async fn registration_is_pending_until_an_admin_approves() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Vein Approval Tenant A").await;
    let b = tenant(&mut prep.inner, "Vein Approval Tenant B").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;

    // 登録 (端末の鍵) は承認待ち。照合にも一覧にも出ず、承認待ちの一覧に出る (テンプレートは返さない)
    let (status, put) = put_template(r, a, yamada, 51).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    assert_eq!(identify(r, a, 51).await, json!({ "employee_id": null }));
    assert_eq!(list(r, a).await["templates"], json!([]));
    let waiting = pending(r, a).await;
    assert_eq!(
        waiting,
        json!([{ "employee_id": yamada, "updated_at": put["updated_at"] }])
    );
    // 承認待ちも人数に数える (上限の判定)
    assert_eq!(r.registration_count(a, yamada).await.unwrap(), (1, true));

    // 管理者以外 (AuthUser 無し・admin 以外) は一覧も承認も 403 で、承認されない
    let approve_uri = format!("/vein/templates/{yamada}/approve");
    let body = json!({ "updated_at": put["updated_at"] });
    for role in [None, Some("user")] {
        let uri = "/vein/templates/pending";
        assert_eq!(
            send_as(r, a, role, "GET", uri, None).await.0,
            StatusCode::FORBIDDEN
        );
        let sent = send_as(r, a, role, "POST", &approve_uri, Some(body.clone())).await;
        assert_eq!(sent.0, StatusCode::FORBIDDEN);
    }
    assert_eq!(list(r, a).await["templates"], json!([]));

    // 別テナントの管理者は承認できない (0 行 → 409)
    assert_eq!(
        approve(r, b, yamada, &put["updated_at"]).await.0,
        StatusCode::CONFLICT
    );
    // 古い updated_at は 409。登録し直しても承認待ちのまま
    let (_, again) = put_template(r, a, yamada, 52).await;
    assert_ne!(again["updated_at"], put["updated_at"]);
    let stale = approve(r, a, yamada, &put["updated_at"]).await;
    assert_eq!(stale.0, StatusCode::CONFLICT);
    assert_eq!(stale.1["error"], "approve_conflict");
    assert_eq!(identify(r, a, 52).await, json!({ "employee_id": null }));

    // 一致する updated_at で承認すると照合・一覧に載り、承認待ちから消える
    let ok = approve(r, a, yamada, &again["updated_at"]).await;
    assert_eq!(ok.0, StatusCode::NO_CONTENT);
    assert_eq!(identify(r, a, 52).await["employee_id"], yamada.to_string());
    assert_eq!(templates(&list(r, a).await).len(), 1);
    assert_eq!(pending(r, a).await, json!([]));
    // 承認済みの再承認は 409
    let twice = approve(r, a, yamada, &again["updated_at"]).await;
    assert_eq!(twice.0, StatusCode::CONFLICT);

    // 承認済みの乗務員を登録し直すと承認待ちに戻り、照合から外れる
    let (_, third) = put_template(r, a, yamada, 53).await;
    assert_eq!(identify(r, a, 53).await, json!({ "employee_id": null }));
    assert_eq!(list(r, a).await["templates"], json!([]));
    assert_eq!(pending(r, a).await[0]["updated_at"], third["updated_at"]);
    // 承認待ちの却下は DELETE
    assert_eq!(
        delete_as_admin(r, a, yamada).await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(pending(r, a).await, json!([]));

    // approved_by に承認した管理者が残る (承認し直して superuser で読む)
    let (_, fourth) = put_template(r, a, yamada, 54).await;
    assert_eq!(
        approve(r, a, yamada, &fourth["updated_at"]).await.0,
        StatusCode::NO_CONTENT
    );
    repo.close().await;
    let su = db.superuser().await;
    let row = su
        .inner
        .query_one(
            "SELECT approved_by, approved_at IS NOT NULL FROM alc_api.vein_templates WHERE employee_id = $1",
            &[&yamada],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, Option<Uuid>>(0), Some(admin_id()));
    assert!(row.get::<_, bool>(1));
    su.close().await;
    db.shutdown();
}

/// モジュールの記録 (`template_format = 'module'`) は、形式の列で chara の行と分かれる:
/// module の一覧にだけ出て (承認済みだけ)、identify・`GET /vein/templates`・chara の人数には載らない。
/// 承認・承認待ちの一覧・削除は形式を問わず、chara で登録し直すと chara に戻る。
#[tokio::test(flavor = "multi_thread")]
async fn module_records_are_kept_apart_from_chara_rows() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Vein Module Tenant A").await;
    let b = tenant(&mut prep.inner, "Vein Module Tenant B").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let suzuki = employee(&mut prep.inner, a, "鈴木").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let rec = "AAECAw==";
    let put_module = |employee_id: Uuid, record: &'static str| async move {
        let uri = format!("/vein/templates/{employee_id}/module");
        send(r, a, "PUT", &uri, Some(json!({ "record": record }))).await
    };
    let module_list = || async {
        let (status, v) = send(r, a, "GET", "/vein/module-templates", None).await;
        assert_eq!(status, StatusCode::OK, "{v}");
        v
    };

    // chara の山田 (承認済み) と module の鈴木 (承認待ち)
    assert_eq!(put_approved(r, a, yamada, 71).await.0, StatusCode::OK);
    // 登録した端末 (X-Device-Id) つきで登録する
    let device = "alarm:0123456789abcdef";
    let uri = format!("/vein/templates/{suzuki}/module");
    let body = json!({ "record": rec });
    let (status, put) = send_with_device(r, a, device, &uri, body).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    // 承認待ちの module は module の一覧に出ず、承認待ちの一覧には形式を問わず出る
    assert_eq!(module_list().await["templates"], json!([]));
    assert_eq!(pending(r, a).await[0]["employee_id"], suzuki.to_string());
    // 人数は形式ごと (承認待ちを含む)
    assert_eq!(
        r.module_registration_count(a, suzuki).await.unwrap(),
        (1, true)
    );
    assert_eq!(
        r.module_registration_count(a, yamada).await.unwrap(),
        (1, false)
    );
    assert_eq!(r.registration_count(a, suzuki).await.unwrap(), (1, false));

    // 承認すると module の一覧に record をそのまま載せて出る。chara の一覧・identify には出ない
    assert_eq!(
        approve(r, a, suzuki, &put["updated_at"]).await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        module_list().await,
        json!({ "templates": [{
            "employee_id": suzuki,
            "record": rec,
            "updated_at": put["updated_at"],
            "registered_device_id": device,
            "composed": false,
            "generation": 1,
            "generation_id": put["generation_id"],
            "generation_state": "approved",
        }] })
    );
    let chara_list = list(r, a).await;
    assert_eq!(templates(&chara_list).len(), 1);
    assert_eq!(templates(&chara_list)[0]["employee_id"], yamada.to_string());
    assert_eq!(identify(r, a, 71).await["employee_id"], yamada.to_string());
    assert_eq!(approved(r, a).await.as_array().unwrap().len(), 2);

    // 別テナントには出ない
    let (_, other) = send(r, b, "GET", "/vein/module-templates", None).await;
    assert_eq!(other["templates"], json!([]));

    // module の山田への登録は世代を作るだけで、chara の行 (一覧・identify) はそのまま。承認待ちの世代は配らない
    let (status, put_y) = put_module(yamada, rec).await;
    assert_eq!(status, StatusCode::OK, "{put_y}");
    assert_eq!(put_y["generation"], 1);
    assert_eq!(templates(&list(r, a).await).len(), 1);
    assert_eq!(identify(r, a, 71).await["employee_id"], yamada.to_string());
    assert_eq!(
        module_list().await["templates"].as_array().unwrap().len(),
        1
    );
    // ヘッダ無しの登録し直しは、登録した端末が無い承認待ちの世代 2 になる。承認すると配る世代が切り替わる
    let (status, put) = put_module(suzuki, rec).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    assert_eq!(put["generation"], 2);
    assert_eq!(module_list().await["templates"][0]["generation"], 1);
    assert_eq!(
        approve(r, a, suzuki, &put["updated_at"]).await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        module_list().await["templates"][0]["registered_device_id"],
        Value::Null
    );
    assert_eq!(module_list().await["templates"][0]["generation"], 2);
    // 承認済みの世代がある乗務員が別の端末で登録し直すと、承認済みの世代はそのまま、その端末の承認待ちの世代になる
    let (status, put) = send_with_device(r, a, "kiosk-2", &uri, json!({ "record": rec })).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    assert_eq!(put["device_record"], true, "{put}");
    assert_eq!(put["generation"], 3);
    assert_eq!(module_list().await["templates"][0]["generation"], 2);
    // chara で登録し直しても module の世代は動かない
    assert_eq!(put_approved(r, a, yamada, 72).await.0, StatusCode::OK);
    assert_eq!(identify(r, a, 72).await["employee_id"], yamada.to_string());
    assert_eq!(
        module_list().await["templates"].as_array().unwrap().len(),
        1
    );

    // 削除は形式を問わず管理者だけ
    assert_eq!(
        delete_as_admin(r, a, suzuki).await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(module_list().await["templates"], json!([]));
    repo.close().await;
    db.shutdown();
}

/// 端末 `device` の `X-Device-Id` つきで口を叩く。
async fn send_from(
    repo: &Arc<PgVeinTemplates>,
    tenant_id: Uuid,
    device: &str,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let state = VeinState {
        templates: repo.clone(),
        auth_shot_key: None,
        mailer: None,
        labels: None,
        enroll_trail: None,
    };
    let app = tenant_router()
        .with_state(state)
        .layer(Extension(TenantId(tenant_id)));
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .header("x-device-id", device)
        .body(body.map_or_else(Body::empty, |b| {
            Body::from(with_consent(method, uri, b).to_string())
        }))
        .unwrap();
    let res = app.oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// 同じ種の特徴量 3 件から組んだ mode 1 のテンプレート (base64)。
fn template3(seed: u64) -> String {
    matcher::enroll_template(&vec![synth::chara(seed); 3]).unwrap()
}

/// テナントの世代の行数 (乗務員 `employee_id` の分。取り消しも数える)。
async fn generation_count(db: &mut PgClient, tenant_id: Uuid, employee_id: Uuid) -> i64 {
    db.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let row = tx
                .query_typed_one(
                    "SELECT count(*) FROM vein_record_generations WHERE tenant_id = $1 AND employee_id = $2",
                    &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
                )
                .await?;
            Ok(row.get::<_, i64>(0))
        })
    })
    .await
    .unwrap()
}

/// 世代の配り方: 承認済みで番号が最大の世代 1 つを全端末に配り (端末ごとの記録は無い)、「この端末の指を足す」は判定なしで
/// 承認済みの新しい世代になり、登録 (承認待ち) では配る世代が動かず、承認で全端末が切り替わる。
/// 承認待ちの世代は `?generations=1` の登録した端末にだけ配る。rotate は止めてある。削除は世代も履歴の外の行も消す。
#[tokio::test(flavor = "multi_thread")]
async fn generations_are_served_one_per_person_and_follow_approval() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Vein Device Tenant A").await;
    let b = tenant(&mut prep.inner, "Vein Device Tenant B").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let suzuki = employee(&mut prep.inner, a, "鈴木").await;
    let sato = employee(&mut prep.inner, a, "佐藤").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let (base, rec2, rec2b, rec3) = (template3(1), template3(2), template3(4), template3(3));
    let put_device = |device: &'static str, id: Uuid, record: String| async move {
        let uri = format!("/vein/templates/{id}/module/devices");
        send_from(r, a, device, "PUT", &uri, Some(json!({ "record": record }))).await
    };
    let list_from = |device: Option<&'static str>, query: &'static str| async move {
        let uri = format!("/vein/module-templates{query}");
        let (status, v) = match device {
            Some(d) => send_from(r, a, d, "GET", &uri, None).await,
            None => send(r, a, "GET", &uri, None).await,
        };
        assert_eq!(status, StatusCode::OK, "{v}");
        v["templates"].as_array().unwrap().clone()
    };

    // 山田: kiosk-1 で登録した module (承認済み)。鈴木: 承認待ちの module。佐藤: chara (承認済み)
    let uri = format!("/vein/templates/{yamada}/module");
    let (status, put) = send_with_device(r, a, "kiosk-1", &uri, json!({ "record": base })).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    assert_eq!(put["generation"], 1);
    assert_eq!(
        approve(r, a, yamada, &put["updated_at"]).await.0,
        StatusCode::NO_CONTENT
    );
    let uri = format!("/vein/templates/{suzuki}/module");
    let (status, _) = send_with_device(r, a, "kiosk-1", &uri, json!({ "record": base })).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(put_approved(r, a, sato, 7).await.0, StatusCode::OK);

    // 承認済みの世代が無い乗務員 (承認待ち・chara・居ない人・別テナント) には足せない
    for id in [suzuki, sato, Uuid::new_v4()] {
        let (status, v) = put_device("kiosk-2", id, rec2.clone()).await;
        assert_eq!(status, StatusCode::CONFLICT, "{v}");
        assert_eq!(v["error"], "no_approved_module_record");
    }
    let uri = format!("/vein/templates/{yamada}/module/devices");
    let body = Some(json!({ "record": rec2 }));
    let (status, v) = send_from(r, b, "kiosk-2", "PUT", &uri, body).await;
    assert_eq!(status, StatusCode::CONFLICT, "{v}");
    // X-Device-Id が無ければ 422
    let (status, v) = send(r, a, "PUT", &uri, Some(json!({ "record": rec2 }))).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{v}");

    // 足す前: 山田は世代 1 (承認済み)。鈴木の承認待ちは、付けない端末にも付けた別の端末にも配らない
    let before = list_from(Some("kiosk-1"), "").await;
    assert_eq!(before.len(), 1);
    assert_eq!(before[0]["composed"], false);
    assert_eq!(before[0]["record"], base);
    assert_eq!(before[0]["generation"], 1);
    assert_eq!(before[0]["generation_state"], "approved");
    assert_eq!(list_from(Some("kiosk-2"), "?generations=1").await.len(), 1);

    // 足す: 判定なしで承認済みの新しい世代 (strict_line)。鍵のある端末が違っても全端末に同じ記録
    let (status, first) = put_device("kiosk-2", yamada, rec2.clone()).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["employee_id"], yamada.to_string());
    assert_eq!(first["generation"], 2);
    let (status, second) = put_device("kiosk-2", yamada, rec2b.clone()).await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["generation"], 3);
    assert_ne!(first["updated_at"], second["updated_at"]);
    assert_eq!(approved(r, a).await.as_array().unwrap().len(), 2);
    let plain = list_from(None, "").await;
    assert_eq!(plain[0]["record"], rec2b);
    assert_eq!(plain[0]["updated_at"], second["updated_at"]);
    // 端末ごとに配る: 足した端末 (kiosk-2) と世代を持たない端末 (kiosk-9) は新しい世代。世代 1 を登録した kiosk-1 は世代 1 のまま
    for device in ["kiosk-2", "kiosk-9"] {
        let got = list_from(Some(device), "").await;
        assert_eq!(got[0]["record"], rec2b, "{device}");
        assert_eq!(got[0]["generation"], 3, "{device}");
        assert_eq!(got[0]["registered_device_id"], "kiosk-2", "{device}");
        assert_eq!(got[0]["composed"], false);
    }
    assert_eq!(list_from(Some("kiosk-1"), "").await[0]["generation"], 1);
    // 古いアプリの pick は読んで捨てる
    let with_pick = list_from(Some("kiosk-9"), "?pick=own").await;
    assert_eq!(with_pick, list_from(Some("kiosk-9"), "").await);
    // 3 台目 (kiosk-3) を足すと、足した端末と世代を持たない端末がその記録に切り替わる。kiosk-1・kiosk-2 は自分で登録した世代のまま
    assert_eq!(
        put_device("kiosk-3", yamada, rec3.clone()).await.0,
        StatusCode::OK
    );
    for (device, record, generation) in [
        ("kiosk-3", &rec3, 4),
        ("kiosk-9", &rec3, 4),
        ("kiosk-2", &rec2b, 3),
        ("kiosk-1", &base, 1),
    ] {
        let got = list_from(Some(device), "").await;
        assert_eq!(
            (got[0]["record"].clone(), got[0]["generation"].clone()),
            (json!(record), json!(generation)),
            "{device}"
        );
    }

    // rotate は止めてある: 何も書かず、配っている記録をそのまま返す
    let rotate_uri = format!("/vein/templates/{yamada}/module/devices/rotate");
    let (status, v) = send_from(
        r,
        a,
        "kiosk-3",
        "POST",
        &rotate_uri,
        Some(json!({ "record": rec2 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (&v["rotated"], &v["record"], &v["generation"]),
        (&json!(false), &json!(rec3), &json!(4))
    );
    // 承認済みの世代が無い乗務員は 409
    let rotate_uri_s = format!("/vein/templates/{suzuki}/module/devices/rotate");
    let body = Some(json!({ "record": rec2 }));
    assert_eq!(
        send_from(r, a, "kiosk-3", "POST", &rotate_uri_s, body)
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        r.generations_of_employee(a, yamada).await.unwrap().len(),
        4,
        "rotate は世代を増やさない"
    );

    // 覚え込みの記録と選んだ件を履歴に足す (1 回で複数行)。別テナントの社員には足さない
    r.append_device_record_history(
        a,
        yamada,
        "kiosk-3",
        vec![("study", rec2b.clone()), ("accepted", rec3.clone())],
    )
    .await
    .unwrap();
    r.append_device_record_history(b, yamada, "kiosk-3", vec![("study", rec2b.clone())])
        .await
        .unwrap();
    // 端末の覚え (study-check の keep) が読む履歴: 1 人の 1 端末の 1 種類を新しい順に、上限まで。
    // 後の transaction で足した accepted が先。別の端末・別の種類・別テナントは混ざらない
    r.append_device_record_history(a, yamada, "kiosk-3", vec![("accepted", rec2.clone())])
        .await
        .unwrap();
    assert_eq!(
        r.list_device_record_history(a, yamada, "kiosk-3", "accepted", 30)
            .await
            .unwrap(),
        vec![rec2.clone(), rec3.clone()]
    );
    assert_eq!(
        r.list_device_record_history(a, yamada, "kiosk-3", "accepted", 1)
            .await
            .unwrap(),
        vec![rec2.clone()]
    );
    assert_eq!(
        r.list_device_record_history(a, yamada, "kiosk-3", "study", 30)
            .await
            .unwrap(),
        vec![rec2b.clone()]
    );
    assert_eq!(
        r.list_device_record_history(a, yamada, "kiosk-1", "accepted", 30)
            .await
            .unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(
        r.list_device_record_history(b, yamada, "kiosk-3", "accepted", 30)
            .await
            .unwrap(),
        Vec::<String>::new()
    );

    // 別テナントには出ない
    assert_eq!(r.approved_generations(b).await.unwrap(), vec![]);
    // 端末の鍵の無い登録し直しは承認待ちの世代 5 になるだけで、配る世代 (4) は動かない (全端末が照合できるまま)
    let uri = format!("/vein/templates/{yamada}/module");
    let (status, put) = send(r, a, "PUT", &uri, Some(json!({ "record": base }))).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    assert_eq!(put["generation"], 5);
    // (kiosk-1 は自分で登録した世代 1 のまま。世代を持たない端末は 4 のまま)
    assert_eq!(list_from(Some("kiosk-1"), "").await[0]["generation"], 1);
    assert_eq!(list_from(Some("kiosk-9"), "").await[0]["generation"], 4);
    // 鈴木の承認待ちは kiosk-1 で登録したので、?generations=1 の kiosk-1 には鈴木の世代も載る (山田は 4 のまま)
    let with_pending = list_from(Some("kiosk-1"), "?generations=1").await;
    assert_eq!(with_pending.len(), 2);
    let own: Vec<_> = with_pending
        .iter()
        .map(|t| {
            (
                t["employee_id"].as_str().unwrap().to_owned(),
                t["generation_state"].clone(),
            )
        })
        .collect();
    assert!(
        own.contains(&(yamada.to_string(), json!("approved"))),
        "{own:?}"
    );
    assert!(
        own.contains(&(suzuki.to_string(), json!("pending_own"))),
        "{own:?}"
    );
    assert_eq!(
        approve(r, a, yamada, &put["updated_at"]).await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(list_from(Some("kiosk-1"), "").await[0]["record"], base);
    assert_eq!(r.generations_of_employee(a, yamada).await.unwrap().len(), 5);

    // 削除は世代も一緒に消す
    repo.close().await;
    let mut chk = db.client(APP_ROLE).await;
    assert_eq!(generation_count(&mut chk.inner, a, yamada).await, 5);
    chk.close().await;
    let repo = db.repo(APP_ROLE).await;
    assert_eq!(
        delete_as_admin(&repo.inner, a, yamada).await.0,
        StatusCode::NO_CONTENT
    );
    repo.close().await;
    let mut chk = db.client(APP_ROLE).await;
    assert_eq!(generation_count(&mut chk.inner, a, yamada).await, 0);
    // 履歴は削除しても残る (追記だけ。alc-migrations 230)。別テナントからは見えない
    let mut history = device_record_history(&mut chk.inner, a).await;
    history.sort();
    let row = |kind: &str, record: &String| {
        (
            yamada,
            "kiosk-3".to_string(),
            kind.to_string(),
            record.clone(),
        )
    };
    let mut want = vec![
        row("study", &rec2b),
        row("accepted", &rec3),
        row("accepted", &rec2),
    ];
    want.sort();
    assert_eq!(history, want);
    assert_eq!(device_record_history(&mut chk.inner, b).await, vec![]);
    chk.close().await;
    db.shutdown();
}

/// テナントの端末の記録の履歴 (乗務員, 端末, kind, 記録)。足した順
async fn device_record_history(
    db: &mut PgClient,
    tenant_id: Uuid,
) -> Vec<(Uuid, String, String, String)> {
    db.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let rows = tx
                .query_typed(
                    "SELECT employee_id, device_id, kind, record FROM vein_device_record_history WHERE tenant_id = $1 ORDER BY created_at, id",
                    &[(&tenant_id, Type::UUID)],
                )
                .await?;
            Ok(rows
                .iter()
                .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
                .collect::<Vec<(Uuid, String, String, String)>>())
        })
    })
    .await
    .unwrap()
}

/// module の記録を端末の鍵で登録する (承認待ちの世代ができる)。応答 (`updated_at`・`generation_id`・`generation`) を返す。
async fn put_module_record(repo: &Arc<PgVeinTemplates>, tenant_id: Uuid, id: Uuid) -> Value {
    let uri = format!("/vein/templates/{id}/module");
    let body = json!({ "record": "AAECAw==" });
    let (status, v) = send(repo, tenant_id, "PUT", &uri, Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    v
}

/// 運行管理者 (社員) の承認を端末の鍵で叩く。`(status, error の code)`。
async fn approve_by_employee(
    repo: &Arc<PgVeinTemplates>,
    tenant_id: Uuid,
    id: Uuid,
    approver: Uuid,
    updated_at: Value,
) -> (StatusCode, Option<String>) {
    let uri = format!("/vein/templates/{id}/approve-by-employee");
    let body = json!({ "approver_employee_id": approver, "updated_at": updated_at });
    let (status, v) = send(repo, tenant_id, "POST", &uri, Some(body)).await;
    (status, v["error"].as_str().map(str::to_owned))
}

fn rejected(status: StatusCode, code: &str) -> (StatusCode, Option<String>) {
    (status, Some(code.to_owned()))
}

async fn pending_modules(repo: &Arc<PgVeinTemplates>, tenant_id: Uuid) -> Vec<Value> {
    let (status, v) = send(
        repo,
        tenant_id,
        "GET",
        "/vein/module-templates/pending",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v}");
    v["templates"].as_array().unwrap().clone()
}

/// 一番新しい世代の `(approved_by_user_id, approved_by_employee_id)`。
async fn approver_columns(
    db: &mut PgClient,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> (Option<Uuid>, Option<Uuid>) {
    db.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let row = tx
                .query_typed_one(
                    "SELECT approved_by_user_id, approved_by_employee_id FROM vein_record_generations WHERE tenant_id = $1 AND employee_id = $2 ORDER BY generation DESC LIMIT 1",
                    &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
                )
                .await?;
            Ok((row.get(0), row.get(1)))
        })
    })
    .await
    .unwrap()
}

/// 運行管理者 (社員) による承認: 承認待ちの module の一覧・承認者の検査 (役割・登録・自己承認)・版の固定・
/// `approved_by_user_id` が NULL で `approved_by_employee_id` に承認者が入ること・登録し直しは新しい承認待ちの世代になり、
/// 承認済みの世代はそのままなこと。
#[tokio::test(flavor = "multi_thread")]
async fn approve_by_employee_checks_the_approver_and_pins_the_version() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Vein Approve Tenant A").await;
    let b = tenant(&mut prep.inner, "Vein Approve Tenant B").await;
    let target = employee(&mut prep.inner, a, "山田").await;
    let manager = employee(&mut prep.inner, a, "管理者").await;
    let driver = employee(&mut prep.inner, a, "乗務員").await;
    let waiting = employee(&mut prep.inner, a, "待ち").await;
    let gone = employee(&mut prep.inner, a, "削除済み").await;
    let chara = employee(&mut prep.inner, a, "旧形式").await;
    let foreign = employee(&mut prep.inner, b, "別テナント").await;
    set_roles(&mut prep.inner, a, manager, &["driver", "manager"]).await;
    set_roles(&mut prep.inner, a, waiting, &["admin"]).await;
    set_roles(&mut prep.inner, a, gone, &["manager"]).await;
    set_roles(&mut prep.inner, b, foreign, &["manager"]).await;
    soft_delete_employee(&mut prep.inner, a, gone).await;
    prep.close().await;

    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    // 管理者・運行者・別テナントの管理者は承認済み (管理画面の admin が承認した)。待ちと山田は承認待ち
    for (t, id) in [(a, manager), (a, driver), (b, foreign)] {
        let put = put_module_record(r, t, id).await;
        let approved = approve(r, t, id, &put["updated_at"]).await;
        assert_eq!(approved.0, StatusCode::NO_CONTENT);
    }
    let waiting_put = put_module_record(r, a, waiting).await;
    let target_put = put_module_record(r, a, target).await;
    let (waiting_at, target_at) = (
        waiting_put["updated_at"].clone(),
        target_put["updated_at"].clone(),
    );
    // chara の承認待ちは module の一覧に載らない
    assert_eq!(put_template(r, a, chara, 5).await.0, StatusCode::OK);

    // 承認待ちの一覧は module だけ・古い順・記録の中身は無い・別テナントは出ない
    assert_eq!(
        pending_modules(r, a).await,
        vec![
            json!({ "employee_id": waiting, "name": "待ち", "updated_at": waiting_at, "registered_device_id": null,
                    "generation_id": waiting_put["generation_id"], "generation": 1 }),
            json!({ "employee_id": target, "name": "山田", "updated_at": target_at, "registered_device_id": null,
                    "generation_id": target_put["generation_id"], "generation": 1 }),
        ]
    );
    assert!(pending_modules(r, b).await.is_empty());

    // 承認者の検査: 運行者 / 居ない / 削除済み / 別テナント / 自分の記録が承認待ち / 自己承認
    let not_manager = rejected(StatusCode::FORBIDDEN, "approver_not_manager");
    for approver in [driver, Uuid::new_v4(), gone, foreign] {
        let got = approve_by_employee(r, a, target, approver, target_at.clone()).await;
        assert_eq!(got, not_manager);
    }
    let got = approve_by_employee(r, a, target, waiting, target_at.clone()).await;
    assert_eq!(
        got,
        rejected(StatusCode::FORBIDDEN, "approver_not_enrolled")
    );
    let got = approve_by_employee(r, a, manager, manager, json!("2026-01-01T00:00:00Z")).await;
    assert_eq!(got, rejected(StatusCode::FORBIDDEN, "self_approval"));

    // 版が違えば 409、合えば 204、もう一度は 409
    let conflict = rejected(StatusCode::CONFLICT, "approve_conflict");
    let got = approve_by_employee(r, a, target, manager, json!("2000-01-01T00:00:00Z")).await;
    assert_eq!(got, conflict);
    let got = approve_by_employee(r, a, target, manager, target_at.clone()).await;
    assert_eq!(got, (StatusCode::NO_CONTENT, None));
    let got = approve_by_employee(r, a, target, manager, target_at.clone()).await;
    assert_eq!(got, conflict);
    repo.close().await;

    // approved_by_user_id は NULL・approved_by_employee_id は承認者。削除済みの乗務員は承認待ちの一覧から外れる
    let mut prep = db.client(APP_ROLE).await;
    assert_eq!(
        approver_columns(&mut prep.inner, a, target).await,
        (None, Some(manager))
    );
    soft_delete_employee(&mut prep.inner, a, waiting).await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    assert!(pending_modules(r, a).await.is_empty());

    // 登録し直すと新しい承認待ちの世代 (承認者は空)。承認済みの世代 1 はそのまま配る
    let again = put_module_record(r, a, target).await;
    assert_eq!(again["generation"], 2);
    assert_eq!(pending_modules(r, a).await.len(), 1);
    assert_eq!(
        r.servable_generations(a, Some(target), None)
            .await
            .unwrap()
            .len(),
        2
    );
    repo.close().await;
    let mut prep = db.client(APP_ROLE).await;
    assert_eq!(
        approver_columns(&mut prep.inner, a, target).await,
        (None, None)
    );
    prep.close().await;
    db.shutdown();
}

/// テナントの登録の履歴 (`vein_enroll_events`) の `(employee_id, registered_device_id, is_dev)`、古い順。
async fn enroll_events(db: &mut PgClient, tenant_id: Uuid) -> Vec<(Uuid, Option<String>, bool)> {
    db.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let rows = tx
                .query_typed(
                    "SELECT employee_id, registered_device_id, is_dev FROM vein_enroll_events WHERE tenant_id = $1 ORDER BY created_at, id",
                    &[(&tenant_id, Type::UUID)],
                )
                .await?;
            Ok(rows
                .into_iter()
                .map(|r| (r.get(0), r.get(1), r.get(2)))
                .collect::<Vec<_>>())
        })
    })
    .await
    .unwrap()
}

/// module の記録の登録は、履歴に 1 行と登録した端末 (X-Device-Id) を残す (Refs ippoan/alc-cam#2)。
#[tokio::test(flavor = "multi_thread")]
async fn module_enroll_writes_an_event_with_the_device() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let t = tenant(&mut prep.inner, "Vein Event Module Tenant").await;
    let yamada = employee(&mut prep.inner, t, "山田").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let uri = format!("/vein/templates/{yamada}/module");
    let body = json!({ "record": "AAECAw==" });
    let (status, put) = send_with_device(&repo.inner, t, "kiosk-1", &uri, body).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    repo.close().await;
    let mut prep = db.client(APP_ROLE).await;
    assert_eq!(
        enroll_events(&mut prep.inner, t).await,
        vec![(yamada, Some("kiosk-1".to_owned()), false)]
    );
    prep.close().await;
    db.shutdown();
}

/// chara のテンプレートの登録は、履歴に 1 行 (端末は NULL) を残す。
#[tokio::test(flavor = "multi_thread")]
async fn template_enroll_writes_an_event_without_a_device() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let t = tenant(&mut prep.inner, "Vein Event Template Tenant").await;
    let yamada = employee(&mut prep.inner, t, "山田").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let (status, put) = put_template(&repo.inner, t, yamada, 81).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    repo.close().await;
    let mut prep = db.client(APP_ROLE).await;
    assert_eq!(
        enroll_events(&mut prep.inner, t).await,
        vec![(yamada, None, false)]
    );
    prep.close().await;
    db.shutdown();
}

/// 乗務員が居ない (別テナント・削除済み・存在しない) 登録は 404 で、履歴を書かない。
#[tokio::test(flavor = "multi_thread")]
async fn enroll_without_an_employee_writes_no_event() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Vein Event Missing Tenant A").await;
    let b = tenant(&mut prep.inner, "Vein Event Missing Tenant B").await;
    let foreign = employee(&mut prep.inner, b, "他社").await;
    let gone = employee(&mut prep.inner, a, "削除済み").await;
    soft_delete_employee(&mut prep.inner, a, gone).await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    for id in [foreign, gone, Uuid::new_v4()] {
        assert_eq!(put_template(r, a, id, 82).await.0, StatusCode::NOT_FOUND);
        let uri = format!("/vein/templates/{id}/module");
        let body = json!({ "record": "AAECAw==" });
        let (status, _) = send_with_device(r, a, "kiosk-1", &uri, body).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
    repo.close().await;
    let mut prep = db.client(APP_ROLE).await;
    assert_eq!(enroll_events(&mut prep.inner, a).await, vec![]);
    assert_eq!(enroll_events(&mut prep.inner, b).await, vec![]);
    prep.close().await;
    db.shutdown();
}

/// 登録し直しはテンプレートを上書きするが、履歴は上書きせず 1 回ごとに 1 行足す。
#[tokio::test(flavor = "multi_thread")]
async fn re_enroll_appends_events() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let t = tenant(&mut prep.inner, "Vein Event Append Tenant").await;
    let yamada = employee(&mut prep.inner, t, "山田").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let uri = format!("/vein/templates/{yamada}/module");
    let body = json!({ "record": "AAECAw==" });
    assert_eq!(
        send_with_device(r, t, "kiosk-1", &uri, body.clone())
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        send_with_device(r, t, "kiosk-2", &uri, body).await.0,
        StatusCode::OK
    );
    repo.close().await;
    let mut prep = db.client(APP_ROLE).await;
    assert_eq!(
        enroll_events(&mut prep.inner, t).await,
        vec![
            (yamada, Some("kiosk-1".to_owned()), false),
            (yamada, Some("kiosk-2".to_owned()), false),
        ]
    );
    prep.close().await;
    db.shutdown();
}

/// `current_user` は繋いだロール (表の所有者でない方)。
#[tokio::test(flavor = "multi_thread")]
async fn current_user_is_the_app_role() {
    let db = Embedded::start().await;
    let repo = db.repo(APP_ROLE).await;
    assert_eq!(repo.inner.current_user().await.as_deref(), Some(APP_ROLE));
    repo.close().await;
    db.shutdown();
}

/// DB のエラーは `DbError::Other` (DB の message と SQLSTATE)。失敗した transaction は残らない。
#[tokio::test(flavor = "multi_thread")]
async fn db_error_becomes_other_with_sqlstate() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let t = tenant(&mut prep.inner, "Vein DbError Tenant").await;
    let yamada = employee(&mut prep.inner, t, "山田").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;

    // NUL バイト入りの template は DB が弾く (22021 character_not_in_repertoire)
    let err = r
        .upsert(t, yamada, "a\0b", FORMAT_CHARA, None)
        .await
        .unwrap_err();
    assert!(
        matches!(&err, DbError::Other(m) if m.ends_with("(22021)")),
        "{err:?}"
    );
    // 同じ接続で次のメソッドが通る (ROLLBACK 済み)
    assert_eq!(r.list(t, FORMAT_CHARA).await.unwrap(), vec![]);
    let at = r
        .upsert(t, yamada, "ok", FORMAT_CHARA, None)
        .await
        .unwrap()
        .unwrap();
    assert!(r.approve(t, yamada, admin_id(), at).await.unwrap());
    let row = r.list(t, FORMAT_CHARA).await.unwrap().remove(0);
    let err = r
        .update_learned(t, row.id, "a\0b", row.updated_at)
        .await
        .unwrap_err();
    assert!(
        matches!(&err, DbError::Other(m) if m.ends_with("(22021)")),
        "{err:?}"
    );
    assert_eq!(r.list(t, FORMAT_CHARA).await.unwrap(), vec![row]);
    repo.close().await;

    // 表の権限を持たないロールで繋いだ repo は、7 メソッドとも 42501
    let repo = db.repo("anon").await;
    let r = &repo.inner;
    assert_eq!(r.current_user().await.as_deref(), Some("anon"));
    let denied = |e: DbError| matches!(&e, DbError::Other(m) if m.ends_with("(42501)"));
    assert!(denied(r.list(t, FORMAT_CHARA).await.unwrap_err()));
    assert!(denied(r.registration_count(t, yamada).await.unwrap_err()));
    assert!(denied(
        r.upsert(t, yamada, "x", FORMAT_CHARA, None)
            .await
            .unwrap_err()
    ));
    assert!(denied(
        r.update_learned(t, Uuid::new_v4(), "x", chrono::Utc::now())
            .await
            .unwrap_err()
    ));
    assert!(denied(r.delete(t, yamada).await.unwrap_err()));
    assert!(denied(r.list_by_approval(t, false).await.unwrap_err()));
    let denied_approve = r.approve(t, yamada, admin_id(), chrono::Utc::now()).await;
    assert!(denied(denied_approve.unwrap_err()));
    repo.close().await;
    db.shutdown();
}

/// 接続が切れているとき (DB のエラーでない失敗) は `DbError::Other`、`current_user` は `None`。
#[tokio::test(flavor = "multi_thread")]
async fn closed_connection_becomes_other() {
    let db = Embedded::start().await;
    let repo = db.repo(APP_ROLE).await;
    assert_eq!(repo.inner.current_user().await.as_deref(), Some(APP_ROLE));
    let repo = repo.sever().await;
    let t = Uuid::new_v4();
    let err = repo.list(t, FORMAT_CHARA).await.unwrap_err();
    assert!(
        matches!(&err, DbError::Other(m) if m == "connection closed"),
        "{err:?}"
    );
    assert!(matches!(
        repo.upsert(t, t, "x", FORMAT_CHARA, None).await,
        Err(DbError::Other(_))
    ));
    assert!(matches!(
        repo.registration_count(t, t).await,
        Err(DbError::Other(_))
    ));
    assert!(matches!(
        repo.update_learned(t, t, "x", chrono::Utc::now()).await,
        Err(DbError::Other(_))
    ));
    assert!(matches!(repo.delete(t, t).await, Err(DbError::Other(_))));
    let by_approval = repo.list_by_approval(t, true).await;
    assert!(matches!(by_approval, Err(DbError::Other(_))));
    let approved = repo.approve(t, t, t, chrono::Utc::now()).await;
    assert!(matches!(approved, Err(DbError::Other(_))));
    assert_eq!(repo.current_user().await, None);
    drop(repo);
    db.shutdown();
}

// ---- 認証ログ (vein_auth_shots / vein_auth_judgments、alc-migrations 202) ----

fn auth_shot(employee_id: Uuid, device: &str) -> NewAuthShot {
    NewAuthShot {
        id: Uuid::new_v4(),
        employee_id,
        device_id: device.to_string(),
        firmware: Some("fw-1.2".to_string()),
        module_result: "IDENTIFIED".to_string(),
        module_slot: Some(12),
        module_hit: "self".to_string(),
        module_score: Some(87),
        module_thresholds: Some(vec![62, 79, 81]),
        module_via: Some("FP".to_owned()),
        module_rule: Some("C".to_owned()),
        module_fv_slot: Some(12),
        module_fp_slot: Some(34),
        module_fv_score: Some(41),
        module_fv_employee_id: Some(employee_id),
        module_fp_employee_id: None,
        pick: Some("own".to_string()),
        enroll_encrypted: Some("enroll-ciphertext".to_string()),
        shot_kind: "chara",
        shot_encrypted: "ciphertext".to_string(),
        captured_at: chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap(),
    }
}

fn judgment(employee_id: Uuid, result: &str, logic_version: &str) -> Judgment {
    let matched = result == "match";
    Judgment {
        logic_version: logic_version.to_string(),
        method: "self".to_string(),
        result: result.to_string(),
        matched_employee_id: matched.then_some(employee_id),
        candidates: vec![Candidate {
            employee_id,
            matched,
            scores: [60, 61, 77],
            coarse: None,
            rank: None,
            rule: matched.then(|| "A".to_string()),
            change: false,
            shift: None,
        }],
        error: (result == "error").then(|| "no_approved_record".to_string()),
        elapsed_us: Some(1234),
    }
}

async fn judgment_count(db: &Embedded) -> i64 {
    let su = db.superuser().await;
    let n: i64 = su
        .inner
        .query_one("SELECT count(*) FROM alc_api.vein_auth_judgments", &[])
        .await
        .unwrap()
        .get(0);
    su.close().await;
    n
}

/// 撮影と最初の判定は 1 つの transaction で入り、一覧は最新の判定を返す。生きている乗務員だけ。テナントをまたがない。
#[tokio::test(flavor = "multi_thread")]
async fn auth_shots_are_inserted_listed_and_kept_within_the_tenant() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let (a, b) = (
        tenant(&mut prep.inner, "Auth Shot A").await,
        tenant(&mut prep.inner, "Auth Shot B").await,
    );
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let sato = employee(&mut prep.inner, a, "佐藤").await;
    let other = employee(&mut prep.inner, b, "他社").await;
    soft_delete_employee(&mut prep.inner, a, sato).await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;

    let shot = auth_shot(yamada, "kiosk-1");
    assert!(r
        .insert_auth_shot(a, &shot, &[judgment(yamada, "match", "v1")])
        .await
        .unwrap());
    // 削除済み・他のテナント・居ない乗務員には書けない (判定も書かない)
    for (tenant_id, employee_id) in [(a, sato), (a, other), (b, yamada), (a, Uuid::new_v4())] {
        let s = auth_shot(employee_id, "kiosk-1");
        assert!(!r
            .insert_auth_shot(tenant_id, &s, &[judgment(employee_id, "match", "v1")])
            .await
            .unwrap());
    }

    let listed = r.list_auth_shot_status(a, 10).await.unwrap();
    assert_eq!(listed.len(), 1);
    let item = &listed[0];
    assert_eq!((item.id, item.employee_id), (shot.id, yamada));
    // 社員 ID だけでなく名前も添える
    assert_eq!(item.employee_name.as_deref(), Some("山田"));
    // 撮影 (認証ログ) は端末ごとの認証の一覧の元ではない (元は照合の記録と登録の結果。Refs ippoan/alc-app#953)
    let day_from = item.created_at - chrono::Duration::hours(1);
    let day_to = item.created_at + chrono::Duration::hours(1);
    assert_eq!(
        r.list_auth_log(a, day_from, day_to, None, 10)
            .await
            .unwrap(),
        vec![]
    );
    assert_eq!(item.device_id, "kiosk-1");
    assert_eq!(item.firmware.as_deref(), Some("fw-1.2"));
    assert_eq!(
        (
            item.module_result.as_str(),
            item.module_slot,
            item.module_hit.as_str(),
            item.module_score
        ),
        ("IDENTIFIED", Some(12), "self", Some(87))
    );
    assert_eq!(item.module_thresholds, Some(vec![62, 79, 81]));
    assert_eq!(item.pick.as_deref(), Some("own"));
    assert!(item.has_enroll_snapshot);
    assert_eq!(item.shot_kind, "chara");
    assert_eq!(item.captured_at, shot.captured_at);
    let stored = item.judgment.as_ref().unwrap();
    assert_eq!(stored.judgment, judgment(yamada, "match", "v1"));
    // 判定を足しても前のは消えず、一覧は新しいほうを出す
    r.insert_judgments(a, &[(shot.id, judgment(yamada, "nomatch", "v2"))])
        .await
        .unwrap();
    r.insert_judgments(a, &[]).await.unwrap();
    // 接続は 1 本ずつ: 数えるあいだは repo を閉じる
    repo.close().await;
    assert_eq!(judgment_count(&db).await, 2);
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let item = r.list_auth_shot_status(a, 10).await.unwrap().remove(0);
    assert_eq!(item.judgment.unwrap().judgment.logic_version, "v2");

    // method = top10 の判定 (粗い点数と順位つき) は別に最新が残る
    let mut top10 = judgment(yamada, "again", "v2-top10");
    top10.method = "top10".to_string();
    top10.candidates[0].coarse = Some(1234);
    top10.candidates[0].rank = Some(1);
    r.insert_judgments(a, &[(shot.id, top10.clone())])
        .await
        .unwrap();
    let item = r.list_auth_shot_status(a, 10).await.unwrap().remove(0);
    assert_eq!(item.judgment.unwrap().judgment.logic_version, "v2");
    assert_eq!(item.judgment_top10.unwrap().judgment, top10);

    // 別のテナントからは見えない・足せない (RLS と WHERE tenant_id)
    assert_eq!(r.list_auth_shot_status(b, 10).await.unwrap(), vec![]);
    assert_eq!(r.list_auth_shots(b, None, 10).await.unwrap(), vec![]);
    assert!(r
        .insert_judgments(b, &[(shot.id, judgment(yamada, "match", "v1"))])
        .await
        .is_err());

    // 判定し直しの対象: 暗号文のまま、since で絞れる
    let rows = r.list_auth_shots(a, None, 10).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (
            rows[0].id,
            rows[0].employee_id,
            rows[0].device_id.as_str(),
            rows[0].shot_encrypted.as_str()
        ),
        (shot.id, yamada, "kiosk-1", "ciphertext")
    );
    assert_eq!(rows[0].pick.as_deref(), Some("own"));
    assert_eq!(
        rows[0].enroll_encrypted.as_deref(),
        Some("enroll-ciphertext")
    );
    let later = rows[0].created_at + chrono::Duration::seconds(1);
    assert_eq!(
        r.list_auth_shots(a, Some(rows[0].created_at), 10)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(r.list_auth_shots(a, Some(later), 10).await.unwrap(), vec![]);

    // 新しい順・limit
    let mut second = auth_shot(yamada, "kiosk-2");
    second.enroll_encrypted = None;
    assert!(r
        .insert_auth_shot(a, &second, &[judgment(yamada, "error", "v2")])
        .await
        .unwrap());
    let listed = r.list_auth_shot_status(a, 1).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, second.id);
    assert!(!listed[0].has_enroll_snapshot);
    assert_eq!(
        listed[0]
            .judgment
            .as_ref()
            .unwrap()
            .judgment
            .error
            .as_deref(),
        Some("no_approved_record")
    );
    repo.close().await;
    db.shutdown();
}

/// 90 日より古い撮影だけを、テナントをまたいで消す。判定は CASCADE で消える。
#[tokio::test(flavor = "multi_thread")]
async fn purge_removes_shots_older_than_90_days_across_tenants() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let (a, b) = (
        tenant(&mut prep.inner, "Purge A").await,
        tenant(&mut prep.inner, "Purge B").await,
    );
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let sato = employee(&mut prep.inner, b, "佐藤").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let mut old = vec![];
    let mut fresh = vec![];
    for (tenant_id, employee_id) in [(a, yamada), (b, sato)] {
        for bucket in [&mut old, &mut fresh] {
            let s = auth_shot(employee_id, "kiosk-1");
            assert!(r
                .insert_auth_shot(tenant_id, &s, &[judgment(employee_id, "match", "v1")])
                .await
                .unwrap());
            bucket.push(s.id);
        }
    }
    // 何も古くなければ 0 件
    assert_eq!(r.purge_auth_shots().await.unwrap(), 0);
    repo.close().await;

    // 古い側の created_at を 91 日前に、新しい側は 89 日前にする
    let su = db.superuser().await;
    for (ids, days) in [(&old, 91), (&fresh, 89)] {
        let n = su
            .inner
            .execute(
                &format!("UPDATE alc_api.vein_auth_shots SET created_at = now() - interval '{days} days' WHERE id = ANY($1)"),
                &[ids],
            )
            .await
            .unwrap();
        assert_eq!(n, 2);
    }
    su.close().await;
    assert_eq!(judgment_count(&db).await, 4);

    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    assert_eq!(r.purge_auth_shots().await.unwrap(), 2);
    let left_a: Vec<Uuid> = r
        .list_auth_shots(a, None, 10)
        .await
        .unwrap()
        .iter()
        .map(|s| s.id)
        .collect();
    let left_b: Vec<Uuid> = r
        .list_auth_shots(b, None, 10)
        .await
        .unwrap()
        .iter()
        .map(|s| s.id)
        .collect();
    assert_eq!((left_a, left_b), (vec![fresh[0]], vec![fresh[1]]));
    repo.close().await;
    assert_eq!(judgment_count(&db).await, 2);
    db.shutdown();
}

/// 口を通して: 端末の鍵で撮影を送ると暗号化して書き、判定が付く。開発者の一覧に出る (撮影は出ない)。
#[tokio::test(flavor = "multi_thread")]
async fn auth_shot_route_stores_the_encrypted_shot_and_a_judgment() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let t = tenant(&mut prep.inner, "Auth Shot Route").await;
    let yamada = employee(&mut prep.inner, t, "山田").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let state = VeinState {
        templates: repo.inner.clone(),
        auth_shot_key: Some("route-test-key".to_string()),
        mailer: None,
        labels: None,
        enroll_trail: None,
    };
    let call = |method: &'static str,
                uri: &'static str,
                headers: Vec<(&'static str, &'static str)>,
                body: Value| {
        let app = tenant_router()
            .with_state(state.clone())
            .layer(Extension(TenantId(t)));
        async move {
            let mut req = Request::builder()
                .method(method)
                .uri(uri)
                .header("content-type", "application/json");
            for (k, v) in headers {
                req = req.header(k, v);
            }
            let res = app
                .oneshot(req.body(Body::from(body.to_string())).unwrap())
                .await
                .unwrap();
            let status = res.status();
            let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
                .await
                .unwrap();
            (
                status,
                serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null),
            )
        }
    };

    // 承認済みの記録が無い乗務員でも、撮影は残り、判定は error
    let shot = STANDARD.encode(synth::chara(7));
    let body = json!({
        "employee_id": yamada,
        "shot": shot,
        "module": { "result": "NOMATCH", "slot": null, "hit": "none", "score": null, "thresholds": [62, 79, 81], "via": "FP", "rule": "C", "fv_slot": 12, "fp_slot": 34, "fv_score": 41 },
        "firmware": null,
        "captured_at": "2026-11-04T01:02:03Z",
    });
    let (status, v) = call(
        "POST",
        "/vein/auth-shots",
        vec![("x-device-id", "kiosk-1")],
        body,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["judgment"]["result"], "error");
    assert_eq!(v["judgment"]["error"], "no_approved_record");

    let (status, v) = call(
        "GET",
        "/vein/auth-shots",
        vec![("x-user-developer", "1")],
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let item = &v["shots"][0];
    assert_eq!(
        (item["employee_id"].as_str(), item["shot_kind"].as_str()),
        (Some(yamada.to_string().as_str()), Some("chara"))
    );
    assert_eq!(item["module_thresholds"], json!([62, 79, 81]));
    assert_eq!(item["module_via"], "FP");
    assert_eq!(item["module_rule"], "C");
    assert_eq!(item["module_fv_slot"], 12);
    assert_eq!(item["module_fp_slot"], 34);
    assert_eq!(item["module_fv_score"], 41);
    assert_eq!(item["judgment"]["candidates"], json!([]));
    // 撮影 1 件に判定 2 行 (self と top10)
    assert_eq!(item["judgment_top10"]["method"], "top10");
    assert_eq!(item["judgment_top10"]["error"], "no_approved_record");
    assert!(item.get("shot_encrypted").is_none());
    let (status, _) = call("GET", "/vein/auth-shots", vec![], Value::Null).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // 保存したのは暗号文で、鍵で元に戻る
    let stored = repo.inner.list_auth_shots(t, None, 10).await.unwrap();
    assert_ne!(stored[0].shot_encrypted, shot);
    assert_eq!(
        alc_worker_crypto::secret::decrypt_secret(&stored[0].shot_encrypted, "route-test-key")
            .unwrap(),
        shot
    );

    // 判定し直し: 判定の行が増える
    let (status, v) = call(
        "POST",
        "/vein/auth-shots/rejudge",
        vec![("x-user-developer", "1")],
        json!({}),
    )
    .await;
    assert_eq!((status, &v["judged"]), (StatusCode::OK, &json!(1)));
    // 接続を閉じ切る前に、Arc の写しを持つ state を手放す
    drop(state);
    repo.close().await;
    assert_eq!(judgment_count(&db).await, 4);
    db.shutdown();
}

/// 乗務員の世代の `(番号, 状態, 承認の方法, 承認した運行管理者)`、番号の順。
async fn generation_columns(
    db: &mut PgClient,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> Vec<(i32, String, Option<String>, Option<Uuid>)> {
    db.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let rows = tx
                .query_typed(
                    "SELECT generation, status, approval_kind, approved_by_employee_id FROM vein_record_generations WHERE tenant_id = $1 AND employee_id = $2 ORDER BY generation",
                    &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
                )
                .await?;
            Ok(rows
                .iter()
                .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
                .collect::<Vec<_>>())
        })
    })
    .await
    .unwrap()
}

/// 端末ごとの承認 (Refs ippoan/alc-app-s3#352): 承認済みの世代が在る乗務員が別の端末で登録すると、新しい世代ができる。
/// 4 件以上合えば自動承認 (全端末に配る)、合わなければ承認待ち (一覧に端末つきで出て、登録した端末にだけ配り、
/// 運行管理者が端末を指して承認する)。世代は点検 (`generations_since`) で全部読め、登録の履歴も残る。
#[tokio::test(flavor = "multi_thread")]
async fn device_registration_auto_approves_or_waits_per_device() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Vein Device Approval Tenant").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let manager = employee(&mut prep.inner, a, "管理者").await;
    set_roles(&mut prep.inner, a, manager, &["manager"]).await;
    prep.close().await;

    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    // 山田 (種 7) と管理者を、乗務員の記録として登録して管理画面で承認する
    let base = template3(7);
    for (id, record) in [(yamada, base.clone()), (manager, template3(3))] {
        let uri = format!("/vein/templates/{id}/module");
        let (status, v) = send(r, a, "PUT", &uri, Some(json!({ "record": record }))).await;
        assert_eq!(status, StatusCode::OK, "{v}");
        assert_eq!(
            approve(r, a, id, &v["updated_at"]).await.0,
            StatusCode::NO_CONTENT
        );
    }
    let uri = format!("/vein/templates/{yamada}/module");

    // 同じ指の 6 件 → 自動承認 (世代 2)。全端末がその記録に切り替わる
    let same = matcher::enroll_template(&vec![synth::chara(7); 6]).unwrap();
    let (status, v) = send_with_device(r, a, "bp-1", &uri, json!({ "record": same })).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (
            v["device_record"].clone(),
            v["approved"].clone(),
            v["auto_approved"].clone(),
            v["generation"].clone()
        ),
        (json!(true), json!(true), json!(true), json!(2))
    );
    assert_eq!(v["matched"], 6);
    assert!(pending_modules(r, a).await.is_empty());
    // 点検の一覧: 世代はどの状態も作った時刻の順 (since より前・件数の上限 0・別テナントには出ない)
    let epoch = chrono::DateTime::<chrono::Utc>::UNIX_EPOCH;
    let all = r.generations_since(a, epoch, 10).await.unwrap();
    let summary = |g: &alc_vein::repo::GenerationRow| {
        (
            g.employee_id,
            g.generation,
            g.status.clone(),
            g.approval_kind.clone(),
        )
    };
    assert_eq!(
        all.iter().map(summary).collect::<Vec<_>>(),
        vec![
            (yamada, 1, "approved".to_owned(), Some("admin".to_owned())),
            (manager, 1, "approved".to_owned(), Some("admin".to_owned())),
            (yamada, 2, "approved".to_owned(), Some("auto".to_owned())),
        ]
    );
    let auto = &all[2];
    assert_eq!(
        (
            auto.registered_device_id.as_deref(),
            &auto.record,
            auto.origin.as_str()
        ),
        (Some("bp-1"), &same, "register")
    );
    assert_eq!(auto.approved_at, Some(auto.created_at));
    let later = auto.created_at + chrono::Duration::seconds(1);
    for (tenant, since, limit) in [(a, later, 10), (a, epoch, 0), (manager, epoch, 10)] {
        let rows = r.generations_since(tenant, since, limit).await.unwrap();
        assert_eq!(rows, vec![]);
    }

    // 3 件しか合わない → 承認待ちの世代 3 (登録した端末だけ)
    let other = matcher::enroll_template(&[7, 7, 7, 8, 9, 10].map(synth::chara)).unwrap();
    let (status, v) = send_with_device(r, a, "seat-1", &uri, json!({ "record": other })).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (
            v["approved"].clone(),
            v["matched"].clone(),
            v["auto_approve_blocked"].clone()
        ),
        (json!(false), json!(3), json!("too_few_matches"))
    );
    let waiting = pending_modules(r, a).await;
    assert_eq!(waiting.len(), 1, "{waiting:?}");
    assert_eq!(waiting[0]["employee_id"], yamada.to_string());
    assert_eq!(waiting[0]["device_id"], "seat-1");
    assert_eq!(waiting[0]["generation"], 3);
    // 承認待ちの世代も点検の一覧に出る (承認の時刻は無い。作った時刻の順で bp-1 の後)。件数の上限も効く
    let listed = r.generations_since(a, epoch, 10).await.unwrap();
    let states: Vec<_> = listed[2..]
        .iter()
        .map(|g| {
            (
                g.registered_device_id.as_deref().unwrap(),
                g.status.as_str(),
                g.approved_at.is_some(),
            )
        })
        .collect();
    assert_eq!(
        states,
        vec![("bp-1", "approved", true), ("seat-1", "pending", false)]
    );
    assert_eq!(listed[3].record, other);
    let seat_registered_at = listed[3].created_at;
    assert_eq!(r.generations_since(a, epoch, 1).await.unwrap(), listed[..1]);
    // since は作った時刻で絞る (承認待ちの世代もその時刻で拾える)
    let from_seat = r
        .generations_since(a, seat_registered_at, 10)
        .await
        .unwrap();
    assert_eq!(from_seat, listed[3..]);
    // seat-1 の承認待ちは、承認済み (世代 2) を全端末に配ったまま、`?generations=1` の seat-1 にだけ配る
    let served = |device: &'static str, query: &'static str| async move {
        let uri = format!("/vein/module-templates{query}");
        let (status, v) = send_from(r, a, device, "GET", &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{v}");
        v["templates"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["employee_id"] == yamada.to_string())
            .unwrap()
            .clone()
    };
    assert_eq!(served("seat-1", "").await["record"], json!(same));
    assert_eq!(
        served("bp-1", "?generations=1").await["record"],
        json!(same)
    );
    let own = served("seat-1", "?generations=1").await;
    assert_eq!(
        (&own["record"], &own["generation"], &own["generation_state"]),
        (&json!(other), &json!(3), &json!("pending_own"))
    );

    // 運行管理者がその端末を指して承認する (端末が違えば 409)
    let at = waiting[0]["updated_at"].clone();
    let approve_device = |device: &'static str| {
        let at = at.clone();
        async move {
            let uri = format!("/vein/templates/{yamada}/approve-by-employee");
            let body =
                json!({ "approver_employee_id": manager, "updated_at": at, "device_id": device });
            send(r, a, "POST", &uri, Some(body)).await.0
        }
    };
    assert_eq!(approve_device("bp-1").await, StatusCode::CONFLICT);
    assert_eq!(approve_device("seat-1").await, StatusCode::NO_CONTENT);
    assert!(pending_modules(r, a).await.is_empty());
    // 世代 3 が承認済みの一番新しい世代になり、全端末が切り替わる
    // (端末ごとに配るので、自分で登録した承認済みの世代を持たない端末がそれを配られる)
    assert_eq!(served("kiosk-77", "").await["record"], json!(other));
    assert_eq!(served("seat-1", "").await["generation_state"], "approved");
    // 運行管理者が承認した世代は manager。承認しても作った時刻は動かない (一覧の位置が変わらない)
    let listed = r.generations_since(a, epoch, 10).await.unwrap();
    assert_eq!(
        (
            listed[3].status.as_str(),
            listed[3].approval_kind.as_deref(),
            listed[3].created_at
        ),
        ("approved", Some("manager"), seat_registered_at)
    );
    assert!(listed[3].approved_at.is_some());

    // 管理者のログインでも端末を指して承認できる (席の運行管理者が承認できない人の分)。別の端末なら 409
    let third = matcher::enroll_template(&[7, 7, 7, 11, 12, 13].map(synth::chara)).unwrap();
    let (status, v) = send_with_device(r, a, "seat-2", &uri, json!({ "record": third })).await;
    assert_eq!(
        (status, v["approved"].clone()),
        (StatusCode::OK, json!(false)),
        "{v}"
    );
    let at2 = pending_modules(r, a).await[0]["updated_at"].clone();
    let admin_approve = |device: &'static str| {
        let at2 = at2.clone();
        async move {
            let uri = format!("/vein/templates/{yamada}/approve");
            let body = json!({ "updated_at": at2, "device_id": device });
            send_as(r, a, Some("admin"), "POST", &uri, Some(body))
                .await
                .0
        }
    };
    assert_eq!(admin_approve("seat-1").await, StatusCode::CONFLICT);
    assert_eq!(admin_approve("seat-2").await, StatusCode::NO_CONTENT);
    assert!(pending_modules(r, a).await.is_empty());
    repo.close().await;

    let mut prep = db.client(APP_ROLE).await;
    assert_eq!(
        generation_columns(&mut prep.inner, a, yamada).await,
        vec![
            (1, "approved".to_owned(), Some("admin".to_owned()), None),
            (2, "approved".to_owned(), Some("auto".to_owned()), None),
            (
                3,
                "approved".to_owned(),
                Some("manager".to_owned()),
                Some(manager)
            ),
            // 管理者が承認した世代は承認者の社員を残さない (admin)
            (4, "approved".to_owned(), Some("admin".to_owned()), None),
        ]
    );
    // 端末での登録も履歴に端末つきで残る (最初の登録 1 件 + 端末の登録 3 件)
    let events = enroll_events(&mut prep.inner, a).await;
    let devices: Vec<_> = events
        .iter()
        .filter(|(e, _, _)| *e == yamada)
        .map(|(_, d, _)| d.clone())
        .collect();
    assert_eq!(
        devices,
        vec![
            None,
            Some("bp-1".to_owned()),
            Some("seat-1".to_owned()),
            Some("seat-2".to_owned())
        ]
    );
    prep.close().await;
    db.shutdown();
}

// ---- 日報メール (report。Refs ippoan/alc-app-s3#352) ----

/// 日報の SQL: 宛先 (グループのメンバーのうち使える email だけ・重複なし・別のグループは入らない)、前日の窓に
/// 入る登録 (初回の記録と端末ごとの記録。承認待ちも)、見比べる相手 (承認済みだけ)、認証ログの件数と食い違い
/// (両方 0 でなく違う回だけ)、テナントの分離。宛先の無いテナントは記録を引かない。
#[tokio::test(flavor = "multi_thread")]
async fn report_facts_read_recipients_enrollments_and_layer_mismatches() {
    use alc_vein::report::{self, Enrolled, Owner};
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Report A").await;
    let no_group = tenant(&mut prep.inner, "Report No Group").await;
    let no_member = tenant(&mut prep.inner, "Report No Member").await;
    let quiet = tenant(&mut prep.inner, "Report Quiet").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let suzuki = employee(&mut prep.inner, a, "鈴木").await;
    let sato = employee(&mut prep.inner, a, "佐藤").await;
    let gone = employee(&mut prep.inner, a, "退職").await;
    soft_delete_employee(&mut prep.inner, a, gone).await;
    prep.close().await;

    let near = template3(7);
    let su = db.superuser().await;
    let c = &su.inner;
    // 窓は 2026-11-08 15:00Z〜11-09 15:00Z (日本時間の 11/9)。窓の中は 11-09 01:00Z
    let inside = "2026-11-09T01:00:00Z";
    let before = "2026-11-08T14:00:00Z";
    // (乗務員, 番号, 記録, 登録した端末, 状態, 作った時刻)。承認待ちも取り消しも入れる
    for (emp, number, tpl, device, status, at) in [
        (suzuki, 1, near.clone(), None, "approved", before),
        (yamada, 1, template3(5), None, "approved", before),
        // 前日に 2 世代目 (端末で登録。日報の文では「端末ごとの記録」)
        (yamada, 2, near.clone(), Some("kiosk-2"), "approved", inside),
        // 窓の外の古い世代は載せない
        (
            yamada,
            3,
            near.clone(),
            Some("kiosk-old"),
            "approved",
            before,
        ),
        // 前日に初回の登録 (承認待ち)
        (sato, 1, template3(5), None, "pending", inside),
        // 取り消した世代は見比べる相手にならない (前日の登録としては載る)
        (sato, 2, near.clone(), None, "revoked", inside),
        // 削除済みの乗務員は載せない
        (gone, 1, near.clone(), None, "pending", inside),
    ] {
        c.execute(
            &format!(
                "INSERT INTO alc_api.vein_record_generations (tenant_id, employee_id, generation, record, record_hash, entry_count, \
                 registered_device_id, status, origin, approval_kind, approved_at, revoked_at, created_at, content_version) \
                 VALUES ($1, $2, $3, $4, 'h', 6, $5, $6, 'register', \
                 CASE WHEN $6 = 'approved' THEN 'admin' END, CASE WHEN $6 = 'approved' THEN now() END, \
                 CASE WHEN $6 = 'revoked' THEN now() END, '{at}', '{at}')"
            ),
            &[&a, &emp, &number, &tpl, &device, &status],
        )
        .await
        .unwrap();
    }
    // 世代の印: 効いている印は配る記録 (抜いた後) として日報に載る (佐藤の初回は印で near の記録になる)。戻した印は使わない
    for (emp, number, record, reverted) in
        [(sato, 1, near.as_str(), false), (yamada, 2, "ZZZZ", true)]
    {
        c.execute(
            "INSERT INTO alc_api.vein_generation_trims (tenant_id, generation_id, employee_id, removed_indexes, trimmed_record, trimmed_hash, reverted_at) \
             SELECT tenant_id, id, employee_id, '{0}', $3, 'h', CASE WHEN $4 THEN now() END \
             FROM alc_api.vein_record_generations WHERE tenant_id = $1 AND employee_id = $2 AND generation = $5",
            &[&a, &emp, &record, &reverted, &number],
        )
        .await
        .unwrap();
    }
    // 認証ログ: 食い違い (12/34)・同じ枠・片方 0・片方 NULL・窓の外の食い違い
    for (fv, fp, at) in [
        (Some(12), Some(34), inside),
        (Some(12), Some(12), inside),
        (Some(12), Some(0), inside),
        (None, Some(5), inside),
        (Some(1), Some(2), before),
    ] {
        c.execute(
            &format!(
                "INSERT INTO alc_api.vein_auth_shots (tenant_id, employee_id, device_id, module_result, module_hit, shot_kind, \
                 shot_encrypted, captured_at, created_at, module_fv_slot, module_fp_slot, module_fv_score, module_via, module_rule, \
                 module_fv_employee_id, module_fp_employee_id) \
                 VALUES ($1, $2, 'kiosk-1', 'IDENTIFIED', 'other', 'chara', 'x', '{at}', '{at}', $3, $4, 41, 'FP', 'C', $2, $5)"
            ),
            &[&a, &yamada, &fv, &fp, &suzuki],
        )
        .await
        .unwrap();
    }
    // 宛先: 使える 2 通 (重複した email は 1 通) + 使えない 3 つ (無効・email 無し・空) + 別のグループ
    let mut recipients = vec![];
    for (name, email, enabled, line) in [
        ("m1", Some("a@example.com"), true, "lw1"),
        ("m2", Some("a@example.com"), true, "lw2"),
        ("m3", Some("b@example.com"), true, "lw3"),
        ("m4", Some("off@example.com"), false, "lw4"),
        ("m5", None, true, "lw5"),
        ("m6", Some("  "), true, "lw6"),
        ("m7", Some("other@example.com"), true, "lw7"),
    ] {
        let row = c
            .query_one(
                "INSERT INTO alc_api.notify_recipients (tenant_id, name, provider, lineworks_user_id, email, enabled) \
                 VALUES ($1, $2, 'lineworks', $3, $4, $5) RETURNING id",
                &[&a, &name, &line, &email, &enabled],
            )
            .await
            .unwrap();
        recipients.push(row.get::<_, Uuid>(0));
    }
    for (tenant_id, group, members) in [
        (a, report::REPORT_GROUP, &recipients[..6]),
        (a, "別のグループ", &recipients[6..]),
        (no_member, report::REPORT_GROUP, &recipients[..0]),
    ] {
        let g: Uuid = c
            .query_one(
                "INSERT INTO alc_api.notify_groups (tenant_id, name) VALUES ($1, $2) RETURNING id",
                &[&tenant_id, &group],
            )
            .await
            .unwrap()
            .get(0);
        for r in members {
            c.execute(
                "INSERT INTO alc_api.notify_recipient_groups (group_id, recipient_id) VALUES ($1, $2)",
                &[&g, r],
            )
            .await
            .unwrap();
        }
    }
    // 宛先のあるテナントがもう 1 つ (記録も認証ログも無い)
    let q: Uuid = c
        .query_one(
            "INSERT INTO alc_api.notify_recipients (tenant_id, name, provider, lineworks_user_id, email) \
             VALUES ($1, 'q', 'lineworks', 'lwq', 'q@example.com') RETURNING id",
            &[&quiet],
        )
        .await
        .unwrap()
        .get(0);
    let qg: Uuid = c
        .query_one(
            "INSERT INTO alc_api.notify_groups (tenant_id, name) VALUES ($1, $2) RETURNING id",
            &[&quiet, &report::REPORT_GROUP],
        )
        .await
        .unwrap()
        .get(0);
    c.execute(
        "INSERT INTO alc_api.notify_recipient_groups (group_id, recipient_id) VALUES ($1, $2)",
        &[&qg, &q],
    )
    .await
    .unwrap();
    su.close().await;

    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let (from, to, _) = report::yesterday("2026-11-09T22:00:00Z".parse().unwrap());
    assert_eq!(from.to_rfc3339(), "2026-11-08T15:00:00+00:00");

    // テナントの一覧は全テナント
    let tenants = r.report_tenants().await.unwrap();
    for t in [a, no_group, no_member, quiet] {
        assert!(tenants.contains(&t));
    }

    let facts = r.report_facts(a, from, to).await.unwrap();
    assert_eq!(facts.emails, vec!["a@example.com", "b@example.com"]);
    // 窓の中の登録: 佐藤の初回 (承認待ち) と 2 世代目 (取り消し)、山田の 2 世代目 (古い世代と削除済みは入らない)。作った時刻の順
    let got: Vec<(&str, bool, Option<&str>)> = facts
        .enrolled
        .iter()
        .map(|e: &Enrolled| (e.name.as_str(), e.per_device, e.device_id.as_deref()))
        .collect();
    assert_eq!(got.len(), 3, "{got:?}");
    assert!(got.contains(&("佐藤", false, None)) && got.contains(&("佐藤", true, None)));
    assert!(got.contains(&("山田", true, Some("kiosk-2"))));
    // 記録は配る記録: 佐藤の初回は印で抜いた後の記録、山田の 2 世代目は (印を戻したので) 元の記録
    let record_of = |name: &str, per_device: bool| {
        facts
            .enrolled
            .iter()
            .find(|e| e.name == name && e.per_device == per_device)
            .unwrap()
            .record
            .clone()
    };
    assert_eq!(record_of("佐藤", false), near);
    assert_eq!(record_of("山田", true), near);
    // 見比べる相手は承認済みの世代だけ (佐藤の承認待ち・取り消しと、削除済みは入らない。山田は 3 世代とも)
    let mut others: Vec<&str> = facts.others.iter().map(|o| o.name.as_str()).collect();
    others.sort();
    assert_eq!(others, vec!["山田", "山田", "山田", "鈴木"]);
    // 認証ログ: 窓の中の 4 件のうち、食い違いは 1 件
    assert_eq!(facts.shots, 4);
    // 端末ごとの欄用の認証ログ (時刻と端末。件数は shots と同じ)
    assert_eq!(facts.shot_log.len(), 4);
    assert!(facts.shot_log.iter().all(|s| s.device_id == "kiosk-1"));
    assert_eq!(facts.mismatches.len(), 1);
    let m = &facts.mismatches[0];
    assert_eq!((m.fv_slot, m.fp_slot, m.fv_score), (12, 34, Some(41)));
    assert_eq!((m.name.as_str(), m.hit.as_str()), ("山田", "other"));
    // 枠の持ち主: 静脈の層は本人、指紋互換の層は鈴木 (名前は employees から引く)
    assert_eq!(
        (&m.fv_owner, &m.fp_owner),
        (&Owner::Me, &Owner::Other("鈴木".into()))
    );
    assert_eq!(
        (m.via.as_deref(), m.rule.as_deref()),
        (Some("FP"), Some("C"))
    );
    // 同じ指の鈴木に、佐藤の初回と山田の端末ごとの記録が近い
    let analysis = report::analyze(&facts);
    assert_eq!(analysis.compared, 3);
    let pairs: Vec<(&str, &str)> = analysis
        .hits
        .iter()
        .map(|h| (h.name.as_str(), h.near_name.as_str()))
        .collect();
    assert!(pairs.contains(&("佐藤", "鈴木")), "{pairs:?}");
    assert!(pairs.contains(&("山田", "鈴木")), "{pairs:?}");
    assert!(!pairs.contains(&("山田", "山田")), "{pairs:?}");

    // 宛先が無いテナント (グループが無い・メンバーが 0・使える宛先が 0) は空の材料
    for t in [no_group, no_member] {
        assert_eq!(
            r.report_facts(t, from, to).await.unwrap(),
            report::Facts::default()
        );
    }
    // 宛先はあるが記録も認証ログも無い日: 宛先だけ
    let facts = r.report_facts(quiet, from, to).await.unwrap();
    assert_eq!(facts.emails, vec!["q@example.com"]);
    assert!(facts.enrolled.is_empty() && facts.others.is_empty() && facts.mismatches.is_empty());
    assert_eq!(facts.shots, 0);
    repo.close().await;
}

/// 同意の記録 (`biometric_consents`、alc-migrations 226): 生きている社員にだけ 1 行足し、テナントを越えない。
/// 登録の口は版の無い要求を 422 で断って何も残さず、版のある登録のたびに 1 行増える。
#[tokio::test(flavor = "multi_thread")]
async fn biometric_consents_are_recorded_per_registration() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let t = tenant(&mut prep.inner, "Consent A").await;
    let other = tenant(&mut prep.inner, "Consent B").await;
    let yamada = employee(&mut prep.inner, t, "山田").await;
    let gone = employee(&mut prep.inner, t, "退職").await;
    soft_delete_employee(&mut prep.inner, t, gone).await;
    let stranger = employee(&mut prep.inner, other, "別テナント").await;
    prep.close().await;

    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    // 社員でない (削除済み・別のテナント) には残さない
    for (tenant_id, who) in [(t, gone), (t, stranger), (other, yamada)] {
        assert!(!r
            .insert_biometric_consent(tenant_id, who, "v1", None)
            .await
            .unwrap());
    }
    assert!(r
        .insert_biometric_consent(t, yamada, "v1", Some("kiosk-1"))
        .await
        .unwrap());
    // 登録の書き込みも、生きている社員が居なければ何もしない (口は先に同意の記録で 404 を返すので、ここで直接確かめる)
    for who in [gone, stranger] {
        assert!(r
            .upsert(t, who, "AAECAw==", FORMAT_MODULE, None)
            .await
            .unwrap()
            .is_none());
    }
    // 版の無い登録は断る (記録も登録も残らない)
    let uri = format!("/vein/templates/{yamada}/module");
    let body = json!({ "record": "AAECAw==", "consent_version": null });
    let (status, v) = send_with_device(r, t, "kiosk-2", &uri, body).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{v}");
    assert_eq!(v["error"], "consent_required");
    // 版のある登録は 1 行足す
    let body = json!({ "record": "AAECAw==", "consent_version": "v2" });
    let (status, v) = send_with_device(r, t, "kiosk-2", &uri, body).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    // 一覧 (新しい順・その社員だけ・件数・テナントを越えない)。版の無かった登録は行が無い
    let list = r.list_biometric_consents(t, None, 10).await.unwrap();
    assert_eq!(
        list.iter()
            .map(|c| (
                c.consent_version.as_str(),
                c.name.as_str(),
                c.device_id.as_deref()
            ))
            .collect::<Vec<_>>(),
        vec![
            ("v2", "山田", Some("kiosk-2")),
            ("v1", "山田", Some("kiosk-1"))
        ]
    );
    assert!(list[0].agreed_at >= list[1].agreed_at);
    assert_eq!(
        r.list_biometric_consents(t, Some(yamada), 1)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(r
        .list_biometric_consents(t, Some(gone), 10)
        .await
        .unwrap()
        .is_empty());
    assert!(r
        .list_biometric_consents(other, None, 10)
        .await
        .unwrap()
        .is_empty());
    repo.close().await;

    let su = db.superuser().await;
    let rows: Vec<(String, Option<String>)> = su
        .inner
        .query(
            "SELECT consent_version, device_id FROM alc_api.biometric_consents \
             WHERE tenant_id = $1 AND employee_id = $2 ORDER BY agreed_at, consent_version",
            &[&t, &yamada],
        )
        .await
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(
        rows,
        vec![
            ("v1".to_string(), Some("kiosk-1".to_string())),
            ("v2".to_string(), Some("kiosk-2".to_string())),
        ]
    );

    let total: i64 = su
        .inner
        .query_one("SELECT count(*) FROM alc_api.biometric_consents", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(total, 2);
    su.close().await;
    db.shutdown();
}

/// 「同意がまだの人」から外した社員 (`biometric_consent_exclusions`、alc-migrations 228。Refs ippoan/alc-app#785):
/// 生きている社員にだけ付き、2 回目は何もしない (外した管理者・時刻は最初のまま)、戻せる、テナントを越えない。
#[tokio::test(flavor = "multi_thread")]
async fn biometric_consent_exclusions_add_list_and_restore() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let t = tenant(&mut prep.inner, "Exclude A").await;
    let other = tenant(&mut prep.inner, "Exclude B").await;
    let yamada = employee(&mut prep.inner, t, "山田").await;
    let suzuki = employee(&mut prep.inner, t, "鈴木").await;
    let gone = employee(&mut prep.inner, t, "退職").await;
    soft_delete_employee(&mut prep.inner, t, gone).await;
    let stranger = employee(&mut prep.inner, other, "別テナント").await;
    prep.close().await;

    let admin1 = Uuid::from_u128(0xA1);
    let admin2 = Uuid::from_u128(0xA2);
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    // 社員でない (削除済み・別のテナント) は外せない
    for (tenant_id, who) in [(t, gone), (t, stranger), (other, yamada)] {
        assert!(!r
            .insert_consent_exclusion(tenant_id, who, admin1)
            .await
            .unwrap());
    }
    assert!(r.insert_consent_exclusion(t, yamada, admin1).await.unwrap());
    assert!(r.insert_consent_exclusion(t, suzuki, admin1).await.unwrap());
    // 2 回目は何もしない (行は増えない・外した管理者は最初のまま)
    assert!(r.insert_consent_exclusion(t, yamada, admin2).await.unwrap());
    let list = r.list_consent_exclusions(t).await.unwrap();
    let mut ids: Vec<Uuid> = list.iter().map(|x| x.employee_id).collect();
    ids.sort();
    let mut want = vec![yamada, suzuki];
    want.sort();
    assert_eq!(ids, want);
    assert!(list[0].excluded_at >= list[1].excluded_at);
    assert!(r.list_consent_exclusions(other).await.unwrap().is_empty());
    // 戻す (別テナントからは戻せない・2 回目は false)
    assert!(!r.delete_consent_exclusion(other, suzuki).await.unwrap());
    assert!(r.delete_consent_exclusion(t, suzuki).await.unwrap());
    assert!(!r.delete_consent_exclusion(t, suzuki).await.unwrap());
    let list = r.list_consent_exclusions(t).await.unwrap();
    assert_eq!(
        list.iter().map(|x| x.employee_id).collect::<Vec<_>>(),
        vec![yamada]
    );
    repo.close().await;

    let su = db.superuser().await;
    let rows: Vec<(Uuid, Option<Uuid>)> = su
        .inner
        .query(
            "SELECT employee_id, excluded_by FROM alc_api.biometric_consent_exclusions ORDER BY employee_id",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(rows, vec![(yamada, Some(admin1))]);
    su.close().await;
    db.shutdown();
}

/// 重複の通知の印 (`vein_enroll_collision_notices`) と、端末ごとに一時的に外す印 (`vein_device_exclusions`、
/// alc-migrations 223。Refs ippoan/alc-app#745): 通知は 2 人が生きている社員で宛先があるときだけ印を付け、同じ組と端末は
/// 24 時間に 1 回。外す印は生きている社員にだけ付き、同じ (乗務員, 端末) は上書き、テナントを越えない。
#[tokio::test(flavor = "multi_thread")]
async fn collision_notices_and_device_exclusions() {
    use alc_vein::repo::CollisionNotice;
    use alc_vein::report::REPORT_GROUP;
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let t = tenant(&mut prep.inner, "Exclusion A").await;
    let other = tenant(&mut prep.inner, "Exclusion B").await;
    let yamada = employee(&mut prep.inner, t, "山田").await;
    let suzuki = employee(&mut prep.inner, t, "鈴木").await;
    let gone = employee(&mut prep.inner, t, "退職").await;
    soft_delete_employee(&mut prep.inner, t, gone).await;
    let stranger = employee(&mut prep.inner, other, "別テナント").await;
    prep.close().await;

    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    // 社員でない (削除済み・別のテナント) は印を付けない
    for (a, b) in [(yamada, gone), (stranger, suzuki)] {
        assert_eq!(
            r.claim_collision_notice(t, a, b, "kiosk-1", None)
                .await
                .unwrap(),
            CollisionNotice::UnknownEmployee
        );
    }
    // 宛先が無い: 印を付けない
    assert_eq!(
        r.claim_collision_notice(t, yamada, suzuki, "kiosk-1", None)
            .await
            .unwrap(),
        CollisionNotice::NoRecipients
    );
    repo.close().await;

    let su = db.superuser().await;
    let c = &su.inner;
    let rid: Uuid = c
        .query_one(
            "INSERT INTO alc_api.notify_recipients (tenant_id, name, provider, lineworks_user_id, email) \
             VALUES ($1, 'm', 'lineworks', 'lw', 'a@example.com') RETURNING id",
            &[&t],
        )
        .await
        .unwrap()
        .get(0);
    let gid: Uuid = c
        .query_one(
            "INSERT INTO alc_api.notify_groups (tenant_id, name) VALUES ($1, $2) RETURNING id",
            &[&t, &REPORT_GROUP],
        )
        .await
        .unwrap()
        .get(0);
    c.execute(
        "INSERT INTO alc_api.notify_recipient_groups (group_id, recipient_id) VALUES ($1, $2)",
        &[&gid, &rid],
    )
    .await
    .unwrap();
    let notices: i64 = c
        .query_one(
            "SELECT count(*) FROM alc_api.vein_enroll_collision_notices",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(notices, 0);
    su.close().await;

    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let send = CollisionNotice::Send {
        enrolling_name: "山田".into(),
        colliding_name: "鈴木".into(),
        emails: vec!["a@example.com".into()],
    };
    assert_eq!(
        r.claim_collision_notice(t, yamada, suzuki, "kiosk-1", None)
            .await
            .unwrap(),
        send
    );
    // 登録の結果のメールの材料: 生きている社員の氏名 (削除済み・別のテナントは引かない) と宛先
    let ctx = r
        .enroll_report_context(t, &[yamada, suzuki, gone, stranger])
        .await
        .unwrap();
    let mut names = ctx.names;
    names.sort();
    let mut want = vec![(yamada, "山田".to_owned()), (suzuki, "鈴木".to_owned())];
    want.sort();
    assert_eq!(names, want);
    assert_eq!(ctx.emails, vec!["a@example.com".to_owned()]);
    // 24 時間以内の同じ組と端末は送らない。端末か向きが違えば送る
    assert_eq!(
        r.claim_collision_notice(t, yamada, suzuki, "kiosk-1", None)
            .await
            .unwrap(),
        CollisionNotice::Throttled
    );
    assert!(matches!(
        r.claim_collision_notice(t, yamada, suzuki, "kiosk-2", None)
            .await
            .unwrap(),
        CollisionNotice::Send { .. }
    ));
    assert!(matches!(
        r.claim_collision_notice(t, suzuki, yamada, "kiosk-1", None)
            .await
            .unwrap(),
        CollisionNotice::Send { .. }
    ));

    // 外す印: 生きている社員だけ
    for missing in [gone, stranger] {
        assert_eq!(
            r.upsert_device_exclusion(t, missing, "kiosk-1", admin_id(), None)
                .await
                .unwrap(),
            None
        );
    }
    let (id, first_at) = r
        .upsert_device_exclusion(t, suzuki, "kiosk-1", admin_id(), Some("一致"))
        .await
        .unwrap()
        .unwrap();
    // 同じ (乗務員, 端末) は上書き (id は同じ)
    let (again, _) = r
        .upsert_device_exclusion(t, suzuki, "kiosk-1", admin_id(), None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(again, id);
    let (other_device, _) = r
        .upsert_device_exclusion(t, suzuki, "kiosk-2", admin_id(), None)
        .await
        .unwrap()
        .unwrap();
    let list = r.list_device_exclusions(t).await.unwrap();
    assert_eq!(list.len(), 2, "{list:?}");
    let row = list.iter().find(|x| x.id == id).unwrap();
    assert_eq!(
        (
            row.employee_id,
            row.name.as_str(),
            row.device_id.as_str(),
            row.excluded_by_user_id,
            row.reason.as_deref()
        ),
        (suzuki, "鈴木", "kiosk-1", Some(admin_id()), None)
    );
    assert!(row.excluded_at >= first_at);
    assert_eq!(
        r.excluded_on_device(t, "kiosk-1").await.unwrap(),
        vec![suzuki]
    );
    assert!(r.excluded_on_device(t, "kiosk-9").await.unwrap().is_empty());
    // 別のテナントからは見えず、消せない
    assert!(r.list_device_exclusions(other).await.unwrap().is_empty());
    assert!(!r.delete_device_exclusion(other, id).await.unwrap());
    // 登録し直しで消す (その端末の分だけ)
    r.clear_device_exclusion(t, suzuki, "kiosk-2")
        .await
        .unwrap();
    assert!(r.excluded_on_device(t, "kiosk-2").await.unwrap().is_empty());
    assert!(!r.delete_device_exclusion(t, other_device).await.unwrap());
    // 取り消し
    assert!(r.delete_device_exclusion(t, id).await.unwrap());
    assert!(r.list_device_exclusions(t).await.unwrap().is_empty());

    // 端末で外している人の一覧 (古い順)
    for who in [yamada, suzuki] {
        r.upsert_device_exclusion(t, who, "kiosk-5", admin_id(), None)
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(
        r.excluded_on_device(t, "kiosk-5").await.unwrap(),
        vec![yamada, suzuki]
    );
    repo.close().await;

    // 24 時間が過ぎたら、同じ組と端末にもまた送る
    let su = db.superuser().await;
    su.inner
        .execute(
            "UPDATE alc_api.vein_enroll_collision_notices SET notified_at = now() - interval '25 hours'",
            &[],
        )
        .await
        .unwrap();
    su.close().await;
    let repo = db.repo(APP_ROLE).await;
    assert!(matches!(
        repo.inner
            .claim_collision_notice(t, yamada, suzuki, "kiosk-1", None)
            .await
            .unwrap(),
        CollisionNotice::Send { .. }
    ));
    repo.close().await;

    // 印の後に削除された人は、外している人の一覧に出さない
    let mut prep = db.client(APP_ROLE).await;
    soft_delete_employee(&mut prep.inner, t, yamada).await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    assert_eq!(
        repo.inner.excluded_on_device(t, "kiosk-5").await.unwrap(),
        vec![suzuki]
    );
    repo.close().await;
}

/// 重複の直後に撮った 1 本 (`vein_enroll_collision_notices.enrolling_capture`、alc-migrations 224。Refs ippoan/alc-app#745):
/// 撮った 1 本は通知の行があるときに入り、間引きの回も差し替え、その端末の行を先に読む。テナントを越えない。
#[tokio::test(flavor = "multi_thread")]
async fn enrolling_captures_are_kept_per_notice() {
    use alc_vein::repo::CollisionNotice;
    use alc_vein::report::REPORT_GROUP;
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let t = tenant(&mut prep.inner, "Trim A").await;
    let other = tenant(&mut prep.inner, "Trim B").await;
    let yamada = employee(&mut prep.inner, t, "山田").await;
    let suzuki = employee(&mut prep.inner, t, "鈴木").await;
    prep.close().await;

    // 宛先が無い: 通知の行を作らないので、撮った 1 本も残らない
    let repo = db.repo(APP_ROLE).await;
    assert_eq!(
        repo.inner
            .claim_collision_notice(t, yamada, suzuki, "kiosk-1", Some("AAEB"))
            .await
            .unwrap(),
        CollisionNotice::NoRecipients
    );
    assert_eq!(
        repo.inner
            .enrolling_capture(t, yamada, suzuki, "kiosk-1")
            .await
            .unwrap(),
        None
    );
    repo.close().await;

    let su = db.superuser().await;
    let c = &su.inner;
    let rid: Uuid = c
        .query_one(
            "INSERT INTO alc_api.notify_recipients (tenant_id, name, provider, lineworks_user_id, email) \
             VALUES ($1, 'm', 'lineworks', 'lw', 'a@example.com') RETURNING id",
            &[&t],
        )
        .await
        .unwrap()
        .get(0);
    let gid: Uuid = c
        .query_one(
            "INSERT INTO alc_api.notify_groups (tenant_id, name) VALUES ($1, $2) RETURNING id",
            &[&t, &REPORT_GROUP],
        )
        .await
        .unwrap()
        .get(0);
    c.execute(
        "INSERT INTO alc_api.notify_recipient_groups (group_id, recipient_id) VALUES ($1, $2)",
        &[&gid, &rid],
    )
    .await
    .unwrap();
    su.close().await;

    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let capture = |device: &'static str| r.enrolling_capture(t, yamada, suzuki, device);
    // 送る回に入り、間引きの回は差し替え、1 本の無い回は前のを残す
    assert!(matches!(
        r.claim_collision_notice(t, yamada, suzuki, "kiosk-1", Some("AAEC"))
            .await
            .unwrap(),
        CollisionNotice::Send { .. }
    ));
    assert_eq!(capture("kiosk-1").await.unwrap().as_deref(), Some("AAEC"));
    for (sent, expected) in [(Some("AAED"), "AAED"), (None, "AAED")] {
        assert_eq!(
            r.claim_collision_notice(t, yamada, suzuki, "kiosk-1", sent)
                .await
                .unwrap(),
            CollisionNotice::Throttled
        );
        assert_eq!(capture("kiosk-1").await.unwrap().as_deref(), Some(expected));
    }
    // その端末の行を先に、無ければ新しい通知の行
    assert!(matches!(
        r.claim_collision_notice(t, yamada, suzuki, "kiosk-2", Some("AAEE"))
            .await
            .unwrap(),
        CollisionNotice::Send { .. }
    ));
    assert_eq!(capture("kiosk-1").await.unwrap().as_deref(), Some("AAED"));
    assert_eq!(capture("kiosk-2").await.unwrap().as_deref(), Some("AAEE"));
    assert_eq!(capture("kiosk-9").await.unwrap().as_deref(), Some("AAEE"));
    // 向きが違う・別のテナントからは無い
    assert_eq!(
        r.enrolling_capture(t, suzuki, yamada, "kiosk-1")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        r.enrolling_capture(other, yamada, suzuki, "kiosk-1")
            .await
            .unwrap(),
        None
    );

    repo.close().await;
}

/// 世代に印を付ける (Refs ippoan/alc-app#745): 世代の元の記録は書き換えず、配る記録だけが抜いた後の記録になり、世代の版が
/// 進む。抜き直しは元の記録から組み直し、戻すと元の記録に戻る。印は世代に付くので、登録し直した新しい世代には引き継がない。
/// 古い口 (`.../base-trim`・`/vein/record-trims`) も同じ世代の印に向かう。他のテナントからは触れず、端末 ID はコロン形に直る。
#[tokio::test(flavor = "multi_thread")]
async fn generation_trims_keep_the_original_and_old_routes_follow() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Base Trim A").await;
    let b = tenant(&mut prep.inner, "Base Trim B").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let record_of = |seeds: &[u64]| {
        let charas: Vec<_> = seeds.iter().map(|s| synth::chara(*s)).collect();
        matcher::enroll_template(&charas).unwrap()
    };
    let original = record_of(&[7, 7, 7, 7, 8, 8]);
    let uri = format!("/vein/templates/{yamada}/module");
    let (status, put) = send(r, a, "PUT", &uri, Some(json!({ "record": original }))).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    assert_eq!(
        approve(r, a, yamada, &put["updated_at"]).await.0,
        StatusCode::NO_CONTENT
    );
    let gen1 = put["generation_id"].as_str().unwrap().to_owned();
    let served = || async {
        let (_, v) = send(r, a, "GET", "/vein/module-templates", None).await;
        v["templates"][0].clone()
    };
    let trim_uri = format!("/vein/templates/{yamada}/base-trim");
    let admin_post = |uri: String, body: Option<Value>| async move {
        send_as(r, a, Some("admin"), "POST", &uri, body).await
    };

    // 抜く (古い口): 配る記録が 4 本の記録になり、updated_at が進む。世代の元の記録は変わらない
    let before = served().await;
    assert_eq!(before["record"], json!(original));
    assert!(before.get("record_kind").is_none());
    let (status, v) =
        admin_post(trim_uri.clone(), Some(json!({ "removed_indexes": [5, 4] }))).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["removed_indexes"], json!([4, 5]));
    assert_eq!(v["generation"], 1);
    let after = served().await;
    assert_eq!(after["record"], json!(record_of(&[7, 7, 7, 7])));
    assert_eq!(after["record_kind"], "trimmed");
    assert_ne!(after["updated_at"], before["updated_at"]);
    assert_eq!(after["updated_at"], v["updated_at"]);
    let rows = r.generations_of_employee(a, yamada).await.unwrap();
    assert_eq!(rows[0].record, original);
    assert_eq!(rows[0].served_record(), record_of(&[7, 7, 7, 7]));
    // 他のテナントからは触れない
    let (status, _) = send_as(
        r,
        b,
        Some("admin"),
        "POST",
        &trim_uri,
        Some(json!({ "removed_indexes": [0] })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    // 承認済みの一覧と候補に跡が出る (候補は世代の元の 6 本)
    let list = approved(r, a).await;
    assert_eq!(list[0]["base_trim"]["removed_indexes"], json!([4, 5]));
    assert_eq!(
        list[0]["base_trim"]["trimmed_by_user_id"],
        json!(admin_id())
    );
    let (_, c) = send_as(r, a, Some("admin"), "GET", &trim_uri, None).await;
    assert_eq!(c["templates"].as_array().unwrap().len(), 6);
    assert_eq!(c["base_trim"]["removed_indexes"], json!([4, 5]));
    assert_eq!(c["generation"], 1);

    // 抜き直す: 元の 6 本から組み直す (4 本からの位置ではない)
    let (status, v) = admin_post(trim_uri.clone(), Some(json!({ "removed_indexes": [0] }))).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(served().await["record"], json!(record_of(&[7, 7, 7, 8, 8])));
    // 6 本から 3 本は上限超え
    let (status, v) = admin_post(
        trim_uri.clone(),
        Some(json!({ "removed_indexes": [0, 1, 2] })),
    )
    .await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::UNPROCESSABLE_ENTITY, &json!("too_many_removed"))
    );

    // 元に戻す: 元の記録・跡の消去・updated_at が進む。もう一度は 404
    let (status, _) = admin_post(format!("{trim_uri}/revert"), None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let reverted = served().await;
    assert_eq!(reverted["record"], json!(original));
    assert_ne!(reverted["updated_at"], after["updated_at"]);
    assert!(approved(r, a).await[0].get("base_trim").is_none());
    let (status, v) = admin_post(format!("{trim_uri}/revert"), None).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::NOT_FOUND, &json!("base_trim_not_found"))
    );

    // 新しい口: 世代 id に付ける・戻す。取り消した世代・知らない世代は 404、管理者以外は 403
    let gen_trim = format!("/vein/generations/{gen1}/trim");
    let body = Some(json!({ "removed_indexes": [4] }));
    assert_eq!(
        send(r, a, "POST", &gen_trim, body.clone()).await.0,
        StatusCode::FORBIDDEN
    );
    let (status, v) = admin_post(gen_trim.clone(), body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["trim"]["removed_indexes"], json!([4]));
    assert_eq!(served().await["record"], json!(record_of(&[7, 7, 7, 7, 8])));
    let unknown = format!("/vein/generations/{}/trim", Uuid::new_v4());
    assert_eq!(
        admin_post(unknown, body.clone()).await.0,
        StatusCode::NOT_FOUND
    );

    // 登録し直す (承認待ちの世代 2): 配る世代 1 とその印は動かない。承認すると新しい世代の記録 (印なし) に切り替わる
    let fresh = record_of(&[9, 9, 9, 9, 9, 9]);
    let (status, put2) = send(r, a, "PUT", &uri, Some(json!({ "record": fresh }))).await;
    assert_eq!(status, StatusCode::OK, "{put2}");
    assert_eq!(served().await["record"], json!(record_of(&[7, 7, 7, 7, 8])));
    assert_eq!(
        approve(r, a, yamada, &put2["updated_at"]).await.0,
        StatusCode::NO_CONTENT
    );
    let now = served().await;
    assert_eq!(now["record"], json!(fresh));
    assert!(now.get("record_kind").is_none());
    assert_eq!(now["generation"], 2);
    // 古い世代 1 の印は残る (履歴)。効いている印の一覧にも世代つきで出る
    let (_, v) = send_as(r, a, Some("admin"), "GET", "/vein/record-trims", None).await;
    assert_eq!(v["trims"][0]["generation"], 1);
    assert_eq!(v["trims"][0]["removed_indexes"], json!([4]));

    // 古い口 (/vein/record-trims): 端末 ID のハイフン形 (alarm-<16 進>) はコロン形で受ける。印は配っている世代 2 に付く
    let body =
        json!({ "employee_id": yamada, "device_id": "alarm-0123abcd", "remove_indexes": [0] });
    let (status, v) = send_as(
        r,
        a,
        Some("admin"),
        "POST",
        "/vein/record-trims",
        Some(body.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["device_id"], "alarm:0123abcd");
    assert_eq!(v["generation"], 2);
    let trim_id = v["id"].as_str().unwrap().to_owned();
    assert_eq!(served().await["record"], json!(record_of(&[9, 9, 9, 9, 9])));
    let cand = "/vein/record-trims/candidates?device_id=alarm-0123abcd";
    let uri_c = format!("{cand}&employee_id={yamada}");
    let (status, c) = send_as(r, a, Some("admin"), "GET", &uri_c, None).await;
    assert_eq!(status, StatusCode::OK, "{c}");
    assert_eq!(c["generation"], 2);
    assert_eq!(c["active_trim"]["removed_indexes"], json!([0]));
    // 印を戻す (id)。もう一度は 404
    let revert = format!("/vein/record-trims/{trim_id}/revert");
    assert_eq!(
        admin_post(revert.clone(), None).await.0,
        StatusCode::NO_CONTENT
    );
    let (status, v) = admin_post(revert, None).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::NOT_FOUND, &json!("record_trim_not_found"))
    );
    assert_eq!(served().await["record"], json!(fresh));
    repo.close().await;
    db.shutdown();
}

/// 端末ごとの認証の一覧 (`GET /vein/auth-log`。Refs ippoan/alc-app#953): 照合の記録 (`captured_at`) と登録の結果
/// (alc-migrations 248。口で保存し `created_at`) が 1 本に時刻順で混ざり、端末で絞れ、1:N の不一致は乗務員なし、
/// 上限 + 1 件で `more`、ほかのテナントの行は出ない。
#[tokio::test(flavor = "multi_thread")]
async fn auth_log_merges_match_events_and_enroll_reports() {
    use alc_vein::auth_log::AUTH_LOG_MAX;
    use alc_vein::repo::NewMatchEvent;
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Log A").await;
    let b = tenant(&mut prep.inner, "Log B").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let sato = employee(&mut prep.inner, a, "佐藤").await;
    let gone = employee(&mut prep.inner, a, "退職").await;
    soft_delete_employee(&mut prep.inner, a, gone).await;
    prep.close().await;
    // 過去の日 (日本時間の 2026-11-09) に上限 + 1 件の照合の記録
    let su = db.superuser().await;
    su.inner
        .execute(
            "INSERT INTO alc_api.vein_match_events (tenant_id, device_id, mode, result, captured_at) \
             SELECT $1, 'kiosk-9', 'identify', 'NOMATCH', '2026-11-09T01:00:00Z'::timestamptz + make_interval(secs => g) \
             FROM generate_series(1, $2::int) g",
            &[&a, &(AUTH_LOG_MAX as i32 + 1)],
        )
        .await
        .unwrap();
    su.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;

    let now = chrono::Utc::now();
    let event = |device: &str, mode: &str, result: &str, minutes: i64| NewMatchEvent {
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
        captured_at: now + chrono::Duration::minutes(minutes),
        page_url: None,
        screen: None,
        photo_url: None,
    };
    // 1:1 を FV で通した回 (本人 = 山田)
    r.insert_match_event(
        a,
        &NewMatchEvent {
            expected_employee_id: Some(yamada),
            slot_employee_id: Some(yamada),
            via: Some("FV".into()),
            page_url: Some("/tenko/start?step=2".into()),
            screen: Some("tenko-start".into()),
            photo_url: Some("https://photos.example/vein/1.jpg".into()),
            ..event("kiosk-1", "verify", "IDENTIFIED", -30)
        },
    )
    .await
    .unwrap();
    // 1:N を指紋互換の層 (FP) で通した回 (撮影の無い回も照合の記録には載る。本人 = 当たった人 = 佐藤)
    r.insert_match_event(
        a,
        &NewMatchEvent {
            slot_employee_id: Some(sato),
            via: Some("FP".into()),
            ..event("alarm:0a1b", "identify", "IDENTIFIED", -20)
        },
    )
    .await
    .unwrap();
    // 1:N の不一致 (乗務員なし)
    r.insert_match_event(a, &event("kiosk-1", "identify", "NOMATCH", -10))
        .await
        .unwrap();
    // 削除済みの人 (名前は引かない)
    r.insert_match_event(
        a,
        &NewMatchEvent {
            expected_employee_id: Some(gone),
            ..event("kiosk-1", "verify", "NOMATCH", 10)
        },
    )
    .await
    .unwrap();
    // 別のテナント・窓の外
    r.insert_match_event(b, &event("kiosk-1", "identify", "NOMATCH", 0))
        .await
        .unwrap();
    r.insert_match_event(a, &event("kiosk-1", "identify", "NOMATCH", -24 * 60))
        .await
        .unwrap();

    // 登録の結果は口で保存する (端末つき・端末なし。保存時刻は今 = 照合の記録の -10 分と +10 分の間)
    let report = json!({ "result": "failure", "employee_id": yamada, "reason": "not_enough", "shots": 10, "kept": 4 });
    let (status, _) = send_post(r, a, Some("kiosk-1"), "/vein/enroll-reports", report).await;
    assert_eq!(status, StatusCode::OK);
    let report = json!({ "result": "success", "employee_id": sato, "shots": 7, "kept": 6, "line": "A", "outcome": "auto_approved", "others_skipped": 1 });
    let (status, _) = send_post(r, a, None, "/vein/enroll-reports", report).await;
    assert_eq!(status, StatusCode::OK);

    let (from, to) = (
        now - chrono::Duration::hours(1),
        now + chrono::Duration::hours(1),
    );
    let log = r.list_auth_log(a, from, to, None, 100).await.unwrap();
    type Shape<'a> = (
        &'a str,
        Option<&'a str>,
        Option<Uuid>,
        Option<&'a str>,
        &'a str,
    );
    let shape: Vec<Shape> = log
        .iter()
        .map(|e| {
            (
                e.kind.as_str(),
                e.device_id.as_deref(),
                e.employee_id,
                e.employee_name.as_deref(),
                e.module_result.as_str(),
            )
        })
        .collect();
    assert_eq!(
        shape,
        [
            (
                "auth",
                Some("kiosk-1"),
                Some(yamada),
                Some("山田"),
                "IDENTIFIED"
            ),
            (
                "auth",
                Some("alarm:0a1b"),
                Some(sato),
                Some("佐藤"),
                "IDENTIFIED"
            ),
            ("auth", Some("kiosk-1"), None, None, "NOMATCH"),
            (
                "enroll",
                Some("kiosk-1"),
                Some(yamada),
                Some("山田"),
                "failure"
            ),
            ("enroll", None, Some(sato), Some("佐藤"), "success"),
            ("auth", Some("kiosk-1"), Some(gone), None, "NOMATCH"),
        ]
    );
    // 照合の欄 (at は captured_at)
    assert_eq!(
        log[0].at.timestamp_micros(),
        (now - chrono::Duration::minutes(30)).timestamp_micros()
    );
    assert_eq!(
        (
            log[0].mode.as_deref(),
            log[0].via.as_deref(),
            log[0].hit_employee_id,
            log[0].hit_employee_name.as_deref()
        ),
        (Some("verify"), Some("FV"), Some(yamada), Some("山田"))
    );
    assert_eq!(
        (
            log[1].mode.as_deref(),
            log[1].via.as_deref(),
            log[1].hit_employee_id,
            log[1].hit_employee_name.as_deref()
        ),
        (Some("identify"), Some("FP"), Some(sato), Some("佐藤"))
    );
    assert_eq!(
        (log[2].hit_employee_id, log[2].via.as_deref()),
        (None, None)
    );
    assert!(log[..3]
        .iter()
        .all(|e| e.reason.is_none() && e.shots.is_none()));
    // 照合した画面 (alc-migrations 249)。送らなかった回と登録の結果は NULL
    assert_eq!(
        (log[0].page_url.as_deref(), log[0].screen.as_deref()),
        (Some("/tenko/start?step=2"), Some("tenko-start"))
    );
    assert!(log[1..]
        .iter()
        .all(|e| e.page_url.is_none() && e.screen.is_none()));
    // 照合のときに撮った顔写真 (alc-migrations 263)。撮らなかった回と登録の結果は NULL
    assert_eq!(
        log[0].photo_url.as_deref(),
        Some("https://photos.example/vein/1.jpg")
    );
    assert!(log[1..].iter().all(|e| e.photo_url.is_none()));
    // 行の id は各表の id (指静脈の照合・登録の結果とも重ならない)
    let ids: std::collections::HashSet<Uuid> = log.iter().map(|e| e.id).collect();
    assert_eq!(ids.len(), log.len());
    assert!(!ids.contains(&Uuid::nil()));
    // 登録の結果の欄
    assert_eq!(
        (
            log[3].reason.as_deref(),
            log[3].outcome.as_deref(),
            log[3].shots,
            log[3].kept,
            log[3].mode.as_deref()
        ),
        (Some("not_enough"), None, Some(10), Some(4), None)
    );
    assert_eq!(
        (
            log[4].reason.as_deref(),
            log[4].outcome.as_deref(),
            log[4].shots,
            log[4].kept
        ),
        (None, Some("auto_approved"), Some(7), Some(6))
    );
    assert!(log.iter().all(|e| e.device_name.is_empty()));

    // 端末で絞る (端末の無い登録の結果は出ない)
    let kiosk = r
        .list_auth_log(a, from, to, Some("kiosk-1".into()), 100)
        .await
        .unwrap();
    assert_eq!(kiosk.len(), 4);
    assert!(kiosk
        .iter()
        .all(|e| e.device_id.as_deref() == Some("kiosk-1")));
    let alarm = r
        .list_auth_log(a, from, to, Some("alarm:0a1b".into()), 100)
        .await
        .unwrap();
    assert_eq!(alarm, vec![log[1].clone()]);
    // 上限 (口は AUTH_LOG_MAX + 1 件を引いて more を決める): 古い順に先頭から
    let head = r.list_auth_log(a, from, to, None, 4).await.unwrap();
    assert_eq!(head, log[..4].to_vec());
    // 口: 管理者でなければ 403。日付 (準備で上限 + 1 件を入れた過去の日) で引くと上限まで + more
    let (status, _) = send(r, a, "GET", "/vein/auth-log", None).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, v) = send_as(
        r,
        a,
        Some("admin"),
        "GET",
        "/vein/auth-log?day=2026-11-09",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let entries = v["entries"].as_array().unwrap();
    assert_eq!(
        (entries.len(), v["more"].as_bool()),
        (AUTH_LOG_MAX, Some(true))
    );
    assert_eq!(entries[0]["device_id"], "kiosk-9");
    assert_eq!(entries[0]["kind"], "auth");
    assert_eq!(entries[0]["employee_id"], Value::Null);
    let (_, v) = send_as(
        r,
        a,
        Some("admin"),
        "GET",
        "/vein/auth-log?day=2026-11-09&device_id=kiosk-1",
        None,
    )
    .await;
    assert_eq!(
        (v["entries"].clone(), v["more"].as_bool()),
        (json!([]), Some(false))
    );

    // ほかのテナントからは、そのテナントの 1 件だけ
    assert_eq!(
        r.list_auth_log(b, from, to, None, 100).await.unwrap().len(),
        1
    );
}

/// 照合 1 回ごとの記録と覚えの確かめの記録 (alc-migrations 239、Refs ippoan/alc-app#813): 口で足した行が日報の材料に
/// 乗務員の名前つき (削除済みでも) で出て、窓の外・ほかのテナントの行は出ず、90 日より古い行だけが定時の掃除で消える。
#[tokio::test(flavor = "multi_thread")]
async fn match_events_feed_the_report_and_are_purged_after_90_days() {
    use alc_vein::repo::{NewMatchEvent, NewStudyCheckEvent};
    use alc_vein::report;
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Events A").await;
    let b = tenant(&mut prep.inner, "Events B").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let gone = employee(&mut prep.inner, a, "退職").await;
    soft_delete_employee(&mut prep.inner, a, gone).await;
    prep.close().await;
    // 日報の宛先 (グループのメンバーが 1 人)
    let su = db.superuser().await;
    for tenant_id in [a, b] {
        let recipient: Uuid = su
            .inner
            .query_one(
                "INSERT INTO alc_api.notify_recipients (tenant_id, name, provider, lineworks_user_id, email) \
                 VALUES ($1, 'r', 'lineworks', 'lw', 'r@example.com') RETURNING id",
                &[&tenant_id],
            )
            .await
            .unwrap()
            .get(0);
        let group: Uuid = su
            .inner
            .query_one(
                "INSERT INTO alc_api.notify_groups (tenant_id, name) VALUES ($1, $2) RETURNING id",
                &[&tenant_id, &report::REPORT_GROUP],
            )
            .await
            .unwrap()
            .get(0);
        su.inner
            .execute(
                "INSERT INTO alc_api.notify_recipient_groups (group_id, recipient_id) VALUES ($1, $2)",
                &[&group, &recipient],
            )
            .await
            .unwrap();
    }
    su.close().await;

    let event = |at: &str, mode: &str, result: &str| NewMatchEvent {
        device_id: "kiosk-1".into(),
        firmware: Some("v1".into()),
        mode: mode.into(),
        expected_employee_id: (mode == "verify").then_some(yamada),
        result: result.into(),
        slot: (result == "IDENTIFIED").then_some(10),
        slot_employee_id: (result == "IDENTIFIED").then_some(yamada),
        via: Some("FV".into()),
        rule: Some("A".into()),
        score: Some(66),
        threshold: Some(68),
        thresholds: Some(vec![55, 55, 75]),
        fv_slot: Some(if result == "NOMATCH" { 0 } else { 10 }),
        fp_slot: Some(0),
        fv_score: None,
        learned_slot: Some(10),
        gray: Some(58),
        ir: Some(20),
        frames: Some(4),
        xg: Some(876),
        ident_ms: Some(1800),
        error: None,
        bh: None,
        bl: None,
        captured_at: at.parse().unwrap(),
        page_url: None,
        screen: None,
        photo_url: None,
    };
    let study = |employee_id: Uuid| NewStudyCheckEvent {
        device_id: "kiosk-1".into(),
        slot: Some(10),
        employee_id,
        keep: true,
        learned: 5,
        passed: 2,
        owner_failed: 1,
        others_matched: 2,
        kept: Some(3),
    };
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    // 窓は 2026-11-08 15:00Z〜11-09 15:00Z。窓の中 2 件 (1:1 の成功・1:N の不一致)・窓の外 1 件・別のテナント 1 件
    r.insert_match_event(a, &event("2026-11-09T01:00:00Z", "verify", "IDENTIFIED"))
        .await
        .unwrap();
    r.insert_match_event(a, &event("2026-11-09T02:00:00Z", "identify", "NOMATCH"))
        .await
        .unwrap();
    r.insert_match_event(a, &event("2026-11-08T14:00:00Z", "identify", "NOMATCH"))
        .await
        .unwrap();
    r.insert_match_event(b, &event("2026-11-09T01:00:00Z", "identify", "NOMATCH"))
        .await
        .unwrap();
    // 乗務員は確かめない (外部キー無し): 削除済みも、名簿に無い id も入る
    r.insert_match_event(
        a,
        &NewMatchEvent {
            slot_employee_id: Some(gone),
            expected_employee_id: Some(Uuid::new_v4()),
            ..event("2026-11-09T03:00:00Z", "verify", "IDENTIFIED")
        },
    )
    .await
    .unwrap();
    r.insert_study_check_event(a, &study(yamada)).await.unwrap();
    r.insert_study_check_event(a, &study(gone)).await.unwrap();
    r.insert_study_check_event(b, &study(yamada)).await.unwrap();

    // 日報の窓 (日本時間の 11/9) で引く。照合は captured_at で選ぶ。覚えの確かめは created_at (今) なので窓の外
    let (from, to, _) = report::yesterday("2026-11-09T22:00:00Z".parse().unwrap());
    let facts = r.report_facts(a, from, to).await.unwrap();
    assert_eq!(facts.study_events.len(), 0);
    let names: Vec<(Option<&str>, Option<&str>)> = facts
        .match_events
        .iter()
        .map(|e| (e.expected_name.as_deref(), e.slot_name.as_deref()))
        .collect();
    // 1:1 の成功 (本人は山田)・1:N の不一致・削除済みの退職さんの枠 (名前は引く)・名簿に無い本人 (名前 NULL)
    assert_eq!(
        names,
        vec![
            (Some("山田"), Some("山田")),
            (None, None),
            (None, Some("退職")),
        ]
    );
    let first = &facts.match_events[0];
    assert_eq!(
        (
            first.device_id.as_str(),
            first.mode.as_str(),
            first.result.as_str()
        ),
        ("kiosk-1", "verify", "IDENTIFIED")
    );
    assert_eq!(
        (
            first.slot,
            first.via.as_deref(),
            first.rule.as_deref(),
            first.score,
            first.threshold
        ),
        (Some(10), Some("FV"), Some("A"), Some(66), Some(68))
    );
    assert_eq!(
        (
            first.gray,
            first.xg,
            first.frames,
            first.ident_ms,
            first.learned_slot
        ),
        (Some(58), Some(876), Some(4), Some(1800), Some(10))
    );
    assert_eq!(facts.match_events[1].fv_slot, Some(0));
    repo.close().await;

    // 覚えの確かめの行は created_at が今なので、今を含む窓で引く (テナントごと・名前つき)
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let now = chrono::Utc::now();
    let facts = r
        .report_facts(
            a,
            now - chrono::Duration::hours(1),
            now + chrono::Duration::hours(1),
        )
        .await
        .unwrap();
    let studied: Vec<(Option<&str>, Option<i32>, bool, i32, i32, Option<i32>)> = facts
        .study_events
        .iter()
        .map(|e| {
            (
                e.name.as_deref(),
                e.slot,
                e.keep,
                e.owner_failed,
                e.others_matched,
                e.kept,
            )
        })
        .collect();
    assert_eq!(
        studied,
        vec![
            (Some("山田"), Some(10), true, 1, 2, Some(3)),
            (Some("退職"), Some(10), true, 1, 2, Some(3)),
        ]
    );
    // 掃除: 何も古くなければ 0。a の 1 件と b の study を 91 日前にすると、その 2 件だけが消える
    assert_eq!(r.purge_match_events().await.unwrap(), 0);
    repo.close().await;
    let su = db.superuser().await;
    let n = su
        .inner
        .execute(
            "UPDATE alc_api.vein_match_events SET created_at = now() - interval '91 days' \
             WHERE tenant_id = $1 AND captured_at = '2026-11-08T14:00:00Z'",
            &[&a],
        )
        .await
        .unwrap();
    assert_eq!(n, 1);
    let n = su
        .inner
        .execute(
            "UPDATE alc_api.vein_study_check_events SET created_at = now() - interval '91 days' WHERE tenant_id = $1",
            &[&b],
        )
        .await
        .unwrap();
    assert_eq!(n, 1);
    su.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    assert_eq!(r.purge_match_events().await.unwrap(), 2);
    assert_eq!(r.purge_match_events().await.unwrap(), 0);
    repo.close().await;
    let su = db.superuser().await;
    let left: (i64, i64) = {
        let m = su
            .inner
            .query_one("SELECT count(*) FROM alc_api.vein_match_events", &[])
            .await
            .unwrap();
        let s = su
            .inner
            .query_one("SELECT count(*) FROM alc_api.vein_study_check_events", &[])
            .await
            .unwrap();
        (m.get(0), s.get(0))
    };
    assert_eq!(left, (4, 2));
    su.close().await;
}

/// 日報の宛先 (グループ `REPORT_GROUP` のメンバー 1 人) をテナントに足す
async fn add_report_recipient(su: &tokio_postgres::Client, tenant_id: Uuid) {
    let recipient: Uuid = su
        .query_one(
            "INSERT INTO alc_api.notify_recipients (tenant_id, name, provider, lineworks_user_id, email) \
             VALUES ($1, 'r', 'lineworks', 'lw', 'r@example.com') RETURNING id",
            &[&tenant_id],
        )
        .await
        .unwrap()
        .get(0);
    let group: Uuid = su
        .query_one(
            "INSERT INTO alc_api.notify_groups (tenant_id, name) VALUES ($1, $2) RETURNING id",
            &[&tenant_id, &alc_vein::report::REPORT_GROUP],
        )
        .await
        .unwrap()
        .get(0);
    su.execute(
        "INSERT INTO alc_api.notify_recipient_groups (group_id, recipient_id) VALUES ($1, $2)",
        &[&group, &recipient],
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn mismatch_decision_counts_the_same_source_on_the_same_device_within_ten_minutes() {
    use alc_vein::mismatch_alert::{Decision, Hit, Source};
    use alc_vein::repo::NewMatchEvent;
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Mismatch A").await;
    let b = tenant(&mut prep.inner, "Mismatch B").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    prep.close().await;
    let su = db.superuser().await;
    // 宛先があるのは A だけ
    add_report_recipient(&su.inner, a).await;
    // kiosk-4 は 2 日前に照合の記録を送ったきり (接続は 1 本だけなので、repo を開く前に入れる)
    su.inner
        .execute(
            "INSERT INTO alc_api.vein_match_events (tenant_id, device_id, mode, result, captured_at, created_at) \
             VALUES ($1, 'kiosk-4', 'identify', 'NOMATCH', now(), now() - interval '2 days')",
            &[&a],
        )
        .await
        .unwrap();
    su.close().await;

    let t0: chrono::DateTime<chrono::Utc> = "2026-11-09T01:00:00Z".parse().unwrap();
    let min = chrono::Duration::minutes;
    let event = |device: &str, at, expected| NewMatchEvent {
        device_id: device.into(),
        firmware: None,
        mode: if expected { "verify" } else { "identify" }.into(),
        expected_employee_id: expected.then_some(yamada),
        result: "NOMATCH".into(),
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
        captured_at: at,
        page_url: None,
        screen: None,
        photo_url: None,
    };
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let now = chrono::Utc::now();
    let decide = |tenant, source, device: &'static str, anchor| {
        let r = &r;
        async move {
            r.mismatch_decision(tenant, source, device, anchor, now)
                .await
                .unwrap()
        }
    };
    let quiet = Decision::Quiet;

    // 照合の記録: 1 回目は送らない
    r.insert_match_event(a, &event("kiosk-1", t0, true))
        .await
        .unwrap();
    assert_eq!(decide(a, Source::MatchEvents, "kiosk-1", t0).await, quiet);
    // 別の端末・別のテナントの不一致は数えない
    r.insert_match_event(a, &event("kiosk-2", t0 + min(5), false))
        .await
        .unwrap();
    r.insert_match_event(b, &event("kiosk-1", t0 + min(5), false))
        .await
        .unwrap();
    assert_eq!(
        decide(a, Source::MatchEvents, "kiosk-1", t0 + min(5)).await,
        quiet
    );
    // 10 分以内の 2 回目 (1:N) で送る。古い順、本人が分かる回は氏名・分からない回は None
    r.insert_match_event(a, &event("kiosk-1", t0 + min(5), false))
        .await
        .unwrap();
    let sent = Decision::Send {
        hits: vec![
            Hit {
                at: t0,
                name: Some("山田".into()),
                reason: None,
                similarity: None,
            },
            Hit {
                at: t0 + min(5),
                name: None,
                reason: None,
                similarity: None,
            },
        ],
        emails: vec!["r@example.com".into()],
    };
    assert_eq!(
        decide(a, Source::MatchEvents, "kiosk-1", t0 + min(5)).await,
        sent
    );
    // 起点より後の不一致は数えない (起点 = t0 なら窓に 1 件)
    assert_eq!(decide(a, Source::MatchEvents, "kiosk-1", t0).await, quiet);
    // ちょうど 10 分は窓の中、10 分を超えた古い記録は入らない
    assert!(matches!(
        decide(a, Source::MatchEvents, "kiosk-1", t0 + min(10)).await,
        Decision::Send { hits, .. } if hits.len() == 2
    ));
    assert_eq!(
        decide(a, Source::MatchEvents, "kiosk-1", t0 + min(11)).await,
        quiet
    );
    // 11 分空いた不一致は、前の記録が窓に入らず送らない
    r.insert_match_event(a, &event("kiosk-1", t0 + min(16), false))
        .await
        .unwrap();
    assert_eq!(
        decide(a, Source::MatchEvents, "kiosk-1", t0 + min(16)).await,
        quiet
    );
    // 宛先が無いテナントは送らない
    r.insert_match_event(b, &event("kiosk-1", t0 + min(6), false))
        .await
        .unwrap();
    assert_eq!(
        decide(b, Source::MatchEvents, "kiosk-1", t0 + min(6)).await,
        quiet
    );

    // 認証ログ: 照合の記録を送らない端末 (kiosk-3) は認証ログの不一致で数える。照合の記録は数えない
    let shot = |device: &str, at| NewAuthShot {
        module_result: "NOMATCH".into(),
        module_slot: None,
        module_hit: "none".into(),
        captured_at: at,
        ..auth_shot(yamada, device)
    };
    r.insert_auth_shot(a, &shot("kiosk-3", t0), &[])
        .await
        .unwrap();
    assert_eq!(decide(a, Source::AuthShots, "kiosk-3", t0).await, quiet);
    r.insert_auth_shot(a, &shot("kiosk-3", t0 + min(3)), &[])
        .await
        .unwrap();
    assert_eq!(
        decide(a, Source::AuthShots, "kiosk-3", t0 + min(3)).await,
        Decision::Send {
            hits: vec![
                Hit {
                    at: t0,
                    name: Some("山田".into()),
                    reason: None,
                    similarity: None,
                },
                Hit {
                    at: t0 + min(3),
                    name: Some("山田".into()),
                    reason: None,
                    similarity: None,
                },
            ],
            emails: vec!["r@example.com".into()]
        }
    );
    // 照合の記録の不一致は認証ログの数に入らない (kiosk-1 は認証ログが 0 件)
    assert_eq!(
        decide(a, Source::AuthShots, "kiosk-1", t0 + min(5)).await,
        quiet
    );
    // 直近 24 時間に照合の記録が 1 件でも届いた端末の認証ログでは送らない
    r.insert_match_event(a, &event("kiosk-3", t0 + min(4), true))
        .await
        .unwrap();
    assert_eq!(
        decide(a, Source::AuthShots, "kiosk-3", t0 + min(3)).await,
        quiet
    );
    // 24 時間より前に届いた照合の記録だけなら、古い版の画面として認証ログで数える
    r.insert_auth_shot(a, &shot("kiosk-4", t0), &[])
        .await
        .unwrap();
    r.insert_auth_shot(a, &shot("kiosk-4", t0 + min(1)), &[])
        .await
        .unwrap();
    assert!(matches!(
        decide(a, Source::AuthShots, "kiosk-4", t0 + min(1)).await,
        Decision::Send { .. }
    ));
}

/// 端末が記録を書き直した報告 (`vein_device_sync_reports`、alc-migrations 241。Refs ippoan/alc-app#745): 生きている社員にだけ入り、
/// (端末, 乗務員) ごとに 1 行を上書きし、乗務員ごとに端末の昇順で読め、テナントを越えない。社員を消す (外部キー) と一緒に消える。
#[tokio::test(flavor = "multi_thread")]
async fn sync_reports_are_kept_per_device_and_employee() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let t = tenant(&mut prep.inner, "Sync A").await;
    let other = tenant(&mut prep.inner, "Sync B").await;
    let yamada = employee(&mut prep.inner, t, "山田").await;
    let suzuki = employee(&mut prep.inner, t, "鈴木").await;
    let gone = employee(&mut prep.inner, t, "退職").await;
    soft_delete_employee(&mut prep.inner, t, gone).await;
    prep.close().await;

    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let at = |n: i64| chrono::DateTime::from_timestamp(1_700_000_000 + n, 0).unwrap();
    let report = |employee_id: Uuid, device: &str, hash: &str, n: i64| NewSyncReport {
        device_id: device.to_owned(),
        employee_id,
        slot: 12,
        record_hash: hash.to_owned(),
        record_updated_at: at(n),
        written_at: at(n + 1),
    };
    // 生きている社員にだけ入る (消した人・居ない人は 0 行)
    assert!(r
        .upsert_sync_report(t, &report(yamada, "kiosk-2", "aaaa", 1))
        .await
        .unwrap());
    assert!(!r
        .upsert_sync_report(t, &report(gone, "kiosk-2", "aaaa", 1))
        .await
        .unwrap());
    assert!(!r
        .upsert_sync_report(t, &report(Uuid::new_v4(), "kiosk-2", "aaaa", 1))
        .await
        .unwrap());
    // 別のテナントの社員には入らない
    assert!(!r
        .upsert_sync_report(other, &report(yamada, "kiosk-2", "aaaa", 1))
        .await
        .unwrap());
    assert!(r
        .upsert_sync_report(t, &report(yamada, "kiosk-1", "bbbb", 2))
        .await
        .unwrap());
    assert!(r
        .upsert_sync_report(t, &report(suzuki, "kiosk-1", "cccc", 3))
        .await
        .unwrap());
    // 同じ (端末, 乗務員) は上書き (枠も変わる)
    let mut again = report(yamada, "kiosk-2", "dddd", 10);
    again.slot = 40;
    assert!(r.upsert_sync_report(t, &again).await.unwrap());

    let rows = r.sync_reports_of_employee(t, yamada).await.unwrap();
    assert_eq!(
        rows.iter()
            .map(|x| (
                x.device_id.as_str(),
                x.slot,
                x.record_hash.as_str(),
                x.record_updated_at,
                x.written_at
            ))
            .collect::<Vec<_>>(),
        vec![
            ("kiosk-1", 12, "bbbb", at(2), at(3)),
            ("kiosk-2", 40, "dddd", at(10), at(11)),
        ]
    );
    assert!(rows
        .iter()
        .all(|x| x.reported_at >= x.written_at - chrono::Duration::days(3650)));
    assert_eq!(
        r.sync_reports_of_employee(t, suzuki).await.unwrap().len(),
        1
    );
    // 別のテナントからは見えない
    assert!(r
        .sync_reports_of_employee(other, yamada)
        .await
        .unwrap()
        .is_empty());

    repo.close().await;

    // 社員を消すと報告も消える (外部キーの CASCADE)
    let su = db.superuser().await;
    su.inner
        .execute("DELETE FROM alc_api.employees WHERE id = $1", &[&yamada])
        .await
        .unwrap();
    su.close().await;
    let repo = db.repo(APP_ROLE).await;
    assert!(repo
        .inner
        .sync_reports_of_employee(t, yamada)
        .await
        .unwrap()
        .is_empty());
    repo.close().await;
}

// ---- 世代 (vein_record_generations / vein_generation_trims / vein_generation_notes、alc-migrations 243) ----

/// 登録の世代 (承認待ち)。
fn registered(employee_id: Uuid, device: Option<&str>, record: &str) -> NewGeneration {
    made(
        employee_id,
        device,
        record,
        ORIGIN_REGISTER,
        GenApproval::Pending,
    )
}

fn made(
    employee_id: Uuid,
    device: Option<&str>,
    record: &str,
    origin: &'static str,
    approval: GenApproval,
) -> NewGeneration {
    NewGeneration {
        employee_id,
        device_id: device.map(str::to_owned),
        record: record.to_owned(),
        origin,
        approval,
    }
}

/// 世代を作る (作れなければ落とす)。`(id, 番号)` を返す。
async fn mk(repo: &Arc<PgVeinTemplates>, tenant_id: Uuid, new: NewGeneration) -> (Uuid, i32) {
    let made = repo
        .create_generation(tenant_id, &new)
        .await
        .unwrap()
        .expect("生きている乗務員の世代");
    (made.id, made.generation)
}

/// 世代の id で読む (取り消しも)。
async fn gen_row(repo: &Arc<PgVeinTemplates>, tenant_id: Uuid, id: Uuid) -> GenerationRow {
    repo.generation_by_id(tenant_id, id)
        .await
        .unwrap()
        .expect("世代")
}

/// 乗務員ごとの世代の番号 (`servable_generations` などの結果から)。
fn numbers(rows: &[GenerationRow]) -> BTreeMap<Uuid, Vec<i32>> {
    let mut out: BTreeMap<Uuid, Vec<i32>> = BTreeMap::new();
    for g in rows {
        out.entry(g.employee_id).or_default().push(g.generation);
    }
    out
}

/// 世代 `generation_id` の `(approved_by_user_id, approved_by_employee_id)`。
async fn approved_by(
    db: &mut PgClient,
    tenant_id: Uuid,
    generation_id: Uuid,
) -> (Option<Uuid>, Option<Uuid>) {
    db.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let row = tx
                .query_typed_one(
                    "SELECT approved_by_user_id, approved_by_employee_id FROM vein_record_generations WHERE tenant_id = $1 AND id = $2",
                    &[(&tenant_id, Type::UUID), (&generation_id, Type::UUID)],
                )
                .await?;
            Ok((row.get(0), row.get(1)))
        })
    })
    .await
    .unwrap()
}

/// 配る世代の選び方 (`servable_generations`)・承認済みの全部・1 人分・id・`generations_since`。承認済みで番号が最大の世代と、
/// それより新しい承認待ちだけを引き (古い承認待ち・取り消しは出ない)、削除済みの乗務員とほかのテナントは出ない。
#[tokio::test(flavor = "multi_thread")]
async fn generation_reads_serve_the_latest_approved_and_newer_pending() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Gen Read A").await;
    let b = tenant(&mut prep.inner, "Gen Read B").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let suzuki = employee(&mut prep.inner, a, "鈴木").await;
    let sato = employee(&mut prep.inner, a, "佐藤").await;
    let gone = employee(&mut prep.inner, a, "退職").await;
    let foreign = employee(&mut prep.inner, b, "別テナント").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let (r1, r2, r3) = (template3(1), template3(2), template3(3));
    let approved = GenApproval::Approved(APPROVAL_AUTO);
    let strict = GenApproval::Approved(APPROVAL_STRICT_LINE);

    // 山田: 1 承認済み / 2 承認済み (一番新しい) / 3 承認待ち / 4 承認待ち → 取り消す
    let (y1, _) = mk(
        r,
        a,
        made(yamada, Some("kiosk-1"), &r1, ORIGIN_REGISTER, approved),
    )
    .await;
    let (y2, _) = mk(
        r,
        a,
        made(yamada, Some("kiosk-2"), &r2, ORIGIN_ADD_FINGER, strict),
    )
    .await;
    let (y3, _) = mk(r, a, registered(yamada, Some("kiosk-3"), &r3)).await;
    let (y4, _) = mk(r, a, registered(yamada, Some("kiosk-4"), &r3)).await;
    // 鈴木: 承認済みが無く、承認待ちが 2 つ
    mk(r, a, registered(suzuki, Some("kiosk-1"), &r1)).await;
    mk(r, a, registered(suzuki, Some("kiosk-2"), &r2)).await;
    // 佐藤: 古い承認待ち (1) より新しい承認済み (2) があるので、古い承認待ちは配らない
    mk(r, a, registered(sato, Some("kiosk-1"), &r1)).await;
    let (s2, _) = mk(
        r,
        a,
        made(sato, Some("kiosk-2"), &r2, ORIGIN_ADD_FINGER, strict),
    )
    .await;
    mk(r, a, made(gone, None, &r1, ORIGIN_REGISTER, approved)).await;
    mk(r, b, made(foreign, None, &r1, ORIGIN_REGISTER, approved)).await;
    assert_eq!(
        r.revoke_generation(a, y4, admin_id(), "manual", false)
            .await
            .unwrap(),
        RevokeOutcome::Revoked
    );
    // 山田の 2 に印を付ける (配る記録は抜いた後の記録)
    let trim = r
        .set_generation_trim(a, y2, &[0], "AAEC", admin_id())
        .await
        .unwrap()
        .unwrap();
    repo.close().await;
    let mut prep = db.client(APP_ROLE).await;
    soft_delete_employee(&mut prep.inner, a, gone).await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;

    // 配る世代の材料 (端末を指さない = 全部の端末の分): 山田は 1 (kiosk-1 で登録した承認済みの最新)・2 (承認済みの最新)・3 (それより新しい承認待ち。取り消しの 4 は出ない)、鈴木は承認待ち 2 つ、佐藤は 2 だけ
    let served = r.servable_generations(a, None, None).await.unwrap();
    let want = BTreeMap::from([
        (yamada, vec![1, 2, 3]),
        (suzuki, vec![1, 2]),
        (sato, vec![2]),
    ]);
    assert_eq!(numbers(&served), want);
    // 端末を指すと、その端末で登録した承認済みの最新の分だけ (kiosk-1 は世代 1 を持つ。kiosk-2 の最新は全体の最新と同じ 2。
    // 端末を持たない世代・ほかの端末の世代は出ない)。承認待ちは登録した端末の「今の世代」より新しいものだけ
    for (device, want) in [
        ("kiosk-1", vec![1, 2, 3]),
        ("kiosk-2", vec![2, 3]),
        ("kiosk-9", vec![2, 3]),
    ] {
        let got = r
            .servable_generations(a, Some(yamada), Some(device))
            .await
            .unwrap();
        assert_eq!(numbers(&got)[&yamada], want, "{device}");
    }
    let ids: Vec<Uuid> = served.iter().map(|g| g.id).collect();
    assert!(ids.contains(&y2) && ids.contains(&y3) && ids.contains(&s2));
    assert!(ids.contains(&y1) && !ids.contains(&y4));
    // 行の中身: 承認済みの世代 (印つき) と承認待ちの世代
    let row2 = served.iter().find(|g| g.id == y2).unwrap();
    assert_eq!(
        (
            row2.employee_id,
            row2.generation,
            row2.record.as_str(),
            row2.entry_count,
            row2.registered_device_id.as_deref(),
            row2.status.as_str(),
            row2.origin.as_str(),
            row2.approval_kind.as_deref(),
            row2.revoked_at,
            row2.revoke_reason.as_deref(),
        ),
        (
            yamada,
            2,
            r2.as_str(),
            3,
            Some("kiosk-2"),
            "approved",
            "add_finger",
            Some("strict_line"),
            None,
            None
        )
    );
    assert!(row2.is_approved() && row2.approved_at.is_some());
    assert_eq!(row2.trim.as_ref(), Some(&trim));
    assert_eq!(row2.served_record(), "AAEC");
    let row3 = served.iter().find(|g| g.id == y3).unwrap();
    assert_eq!(
        (row3.status.as_str(), row3.trim.as_ref()),
        ("pending", None)
    );
    assert_eq!(row3.served_record(), r3);
    assert!(!row3.is_approved() && row3.approved_at.is_none() && row3.approval_kind.is_none());
    // 乗務員で絞る (居ない人・別のテナントの乗務員は空)
    for (who, want) in [
        (suzuki, vec![1, 2]),
        (sato, vec![2]),
        (gone, vec![]),
        (foreign, vec![]),
    ] {
        let got = r.servable_generations(a, Some(who), None).await.unwrap();
        let got: Vec<i32> = got.iter().map(|g| g.generation).collect();
        assert_eq!(got, want);
    }
    assert!(r
        .servable_generations(a, Some(Uuid::new_v4()), None)
        .await
        .unwrap()
        .is_empty());
    // ほかのテナントからは見えない
    assert_eq!(
        numbers(&r.servable_generations(b, None, None).await.unwrap()),
        BTreeMap::from([(foreign, vec![1])])
    );
    assert!(r
        .servable_generations(b, Some(yamada), None)
        .await
        .unwrap()
        .is_empty());

    // 承認済みの全部 (見比べる相手): 取り消し・承認待ち・削除済みの乗務員は入らず、古い承認済みは入る
    let approved_rows = r.approved_generations(a).await.unwrap();
    assert_eq!(
        numbers(&approved_rows),
        BTreeMap::from([(yamada, vec![1, 2]), (sato, vec![2])])
    );
    assert_eq!(
        approved_rows.iter().find(|g| g.id == y2).unwrap().trim,
        Some(trim.clone())
    );
    assert_eq!(
        numbers(&r.approved_generations(b).await.unwrap()),
        BTreeMap::from([(foreign, vec![1])])
    );

    // 乗務員 1 人の世代の全部 (取り消しも。新しい順)
    let all = r.generations_of_employee(a, yamada).await.unwrap();
    assert_eq!(
        all.iter()
            .map(|g| (g.generation, g.status.as_str()))
            .collect::<Vec<_>>(),
        vec![
            (4, "revoked"),
            (3, "pending"),
            (2, "approved"),
            (1, "approved")
        ]
    );
    assert_eq!(
        (all[0].revoke_reason.as_deref(), all[0].revoked_at.is_some()),
        (Some("manual"), true)
    );
    assert!(r.generations_of_employee(a, gone).await.unwrap().is_empty());
    assert!(r
        .generations_of_employee(b, yamada)
        .await
        .unwrap()
        .is_empty());

    // id で 1 つ (取り消しも読める。削除済みの乗務員・知らない id・ほかのテナントは None)
    assert_eq!(gen_row(r, a, y4).await.status, "revoked");
    assert_eq!(gen_row(r, a, y2).await.trim, Some(trim));
    assert_eq!(r.generation_by_id(a, Uuid::new_v4()).await.unwrap(), None);
    assert_eq!(r.generation_by_id(b, y1).await.unwrap(), None);
    let gone_rows = {
        repo.close().await;
        let su = db.superuser().await;
        let id: Uuid = su
            .inner
            .query_one(
                "SELECT id FROM alc_api.vein_record_generations WHERE employee_id = $1",
                &[&gone],
            )
            .await
            .unwrap()
            .get(0);
        su.close().await;
        id
    };
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    assert_eq!(r.generation_by_id(a, gone_rows).await.unwrap(), None);

    // `since` 以降に作った世代 (どの状態も。削除済みの乗務員は除く。作った時刻の古い順、件数の上限つき)
    let epoch = chrono::DateTime::<chrono::Utc>::UNIX_EPOCH;
    let since = r.generations_since(a, epoch, 100).await.unwrap();
    assert_eq!(since.len(), 8);
    assert!(since.windows(2).all(|w| w[0].created_at <= w[1].created_at));
    assert_eq!(since[0].id, y1);
    assert_eq!(since.iter().filter(|g| g.status == "revoked").count(), 1);
    assert_eq!(r.generations_since(a, epoch, 3).await.unwrap(), since[..3]);
    let from_third = r
        .generations_since(a, since[2].created_at, 100)
        .await
        .unwrap();
    assert_eq!(from_third.len(), 6);
    let future = since[7].created_at + chrono::Duration::seconds(1);
    assert!(r
        .generations_since(a, future, 100)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(r.generations_since(b, epoch, 100).await.unwrap().len(), 1);
    repo.close().await;
    db.shutdown();
}

/// 世代を作る: 番号は人ごとに 1 から増え (取り消しがあっても最大の次)、登録なら同じ端末の承認待ちを取り消し (置き換わった)、
/// 登録の履歴に 1 行足す。指を足す・育てる (登録でない) 世代は置き換えず履歴も足さない。承認済みで作ると承認の方法と時刻が入る。
/// 居ない乗務員 (別テナント・削除済み・存在しない) には作らない。
#[tokio::test(flavor = "multi_thread")]
async fn create_generation_numbers_replaces_pending_and_writes_events() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Gen Create A").await;
    let b = tenant(&mut prep.inner, "Gen Create B").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let suzuki = employee(&mut prep.inner, a, "鈴木").await;
    let gone = employee(&mut prep.inner, a, "退職").await;
    let foreign = employee(&mut prep.inner, b, "別テナント").await;
    soft_delete_employee(&mut prep.inner, a, gone).await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let rec = template3(1);

    // 1: 承認待ち。件数は記録の件数 (読めない記録は 0)
    let first = r
        .create_generation(a, &registered(yamada, Some("d1"), &rec))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.generation, 1);
    let g1 = gen_row(r, a, first.id).await;
    assert_eq!(
        (
            g1.status.as_str(),
            g1.origin.as_str(),
            g1.entry_count,
            g1.registered_device_id.as_deref(),
            g1.approval_kind.clone(),
            g1.approved_at,
        ),
        ("pending", "register", 3, Some("d1"), None, None)
    );
    assert_eq!(
        (g1.content_version, g1.created_at),
        (first.content_version, first.content_version)
    );
    // 2: 同じ端末の承認待ちを取り消して置き換える (件数は読めないので 0)
    let (id2, n2) = mk(r, a, registered(yamada, Some("d1"), "AAEC")).await;
    assert_eq!(n2, 2);
    let g1 = gen_row(r, a, first.id).await;
    assert_eq!(
        (
            g1.status.as_str(),
            g1.revoke_reason.as_deref(),
            g1.revoked_at.is_some()
        ),
        ("revoked", Some("replaced"), true)
    );
    assert_eq!(gen_row(r, a, id2).await.entry_count, 0);
    // 3: 別の端末の承認待ち、4: 端末の無い承認待ちは、ほかの承認待ちを取り消さない
    let (id3, _) = mk(r, a, registered(yamada, Some("d2"), &rec)).await;
    let (id4, n4) = mk(r, a, registered(yamada, None, &rec)).await;
    assert_eq!(n4, 4);
    for id in [id2, id3, id4] {
        assert_eq!(gen_row(r, a, id).await.status, "pending");
    }
    // 5: 承認済みで作る (自動承認)。承認の方法と時刻が入り、同じ端末の承認待ち (2) を取り消す。承認済みの世代は取り消さない
    let (id5, n5) = mk(
        r,
        a,
        made(
            yamada,
            Some("d1"),
            &rec,
            ORIGIN_REGISTER,
            GenApproval::Approved(APPROVAL_AUTO),
        ),
    )
    .await;
    assert_eq!(n5, 5);
    let g5 = gen_row(r, a, id5).await;
    assert_eq!(
        (
            g5.status.as_str(),
            g5.approval_kind.as_deref(),
            g5.approved_at.is_some()
        ),
        ("approved", Some("auto"), true)
    );
    assert_eq!(
        gen_row(r, a, id2).await.revoke_reason.as_deref(),
        Some("replaced")
    );
    // 6・7: 指を足す・育てる (登録でない世代) は、同じ端末の承認待ち (3) を取り消さない
    let (id6, _) = mk(
        r,
        a,
        made(
            yamada,
            Some("d2"),
            &rec,
            ORIGIN_ADD_FINGER,
            GenApproval::Pending,
        ),
    )
    .await;
    let (id7, n7) = mk(
        r,
        a,
        made(
            yamada,
            Some("d2"),
            &rec,
            ORIGIN_GROW,
            GenApproval::Approved(APPROVAL_STRICT_LINE),
        ),
    )
    .await;
    assert_eq!(n7, 7);
    assert_eq!(gen_row(r, a, id3).await.status, "pending");
    assert_eq!(gen_row(r, a, id6).await.status, "pending");
    let g7 = gen_row(r, a, id7).await;
    assert_eq!(
        (g7.origin.as_str(), g7.approval_kind.as_deref()),
        ("grow", Some("strict_line"))
    );
    // 番号は取り消した世代があっても最大の次
    assert_eq!(
        r.revoke_generation(a, id7, admin_id(), "rollback", false)
            .await
            .unwrap(),
        RevokeOutcome::Revoked
    );
    let (_, n8) = mk(r, a, registered(yamada, Some("d3"), &rec)).await;
    assert_eq!(n8, 8);
    // 別の乗務員は 1 から (端末 d1 の承認待ちは乗務員ごと)
    let (_, n) = mk(r, a, registered(suzuki, Some("d1"), &rec)).await;
    assert_eq!(n, 1);
    // 居ない乗務員 (別テナントの乗務員・削除済み・存在しない) には作らない
    for (t, who) in [(a, foreign), (a, gone), (a, Uuid::new_v4()), (b, yamada)] {
        for new in [
            registered(who, Some("d9"), &rec),
            made(
                who,
                Some("d9"),
                &rec,
                ORIGIN_ADD_FINGER,
                GenApproval::Approved(APPROVAL_STRICT_LINE),
            ),
        ] {
            assert_eq!(r.create_generation(t, &new).await.unwrap(), None);
        }
    }
    assert!(r
        .generations_of_employee(b, foreign)
        .await
        .unwrap()
        .is_empty());
    repo.close().await;

    // 登録の履歴は登録 (origin = register) のたびに 1 行。指を足す・育てる・作れなかった世代は足さない
    let mut prep = db.client(APP_ROLE).await;
    assert_eq!(
        enroll_events(&mut prep.inner, a).await,
        vec![
            (yamada, Some("d1".to_owned()), false),
            (yamada, Some("d1".to_owned()), false),
            (yamada, Some("d2".to_owned()), false),
            (yamada, None, false),
            (yamada, Some("d1".to_owned()), false),
            (yamada, Some("d3".to_owned()), false),
            (suzuki, Some("d1".to_owned()), false),
        ]
    );
    assert_eq!(enroll_events(&mut prep.inner, b).await, vec![]);
    prep.close().await;
    db.shutdown();
}

/// 世代の承認: id で承認待ち・取り消しを承認し直し (取り消しの跡は消える)、人と版では承認待ちだけを承認する (端末も合わせる)。
/// 運行管理者の承認は、承認者の検査 (生きている社員・manager か admin・自分の承認済みの世代) を同じ transaction で行う。
/// 存在しない・承認済み・別テナントは Conflict。承認待ちの一覧は古い順で、削除済みの乗務員は載せない。
#[tokio::test(flavor = "multi_thread")]
async fn approve_generation_by_id_or_version_and_checks_the_approver() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Gen Approve A").await;
    let b = tenant(&mut prep.inner, "Gen Approve B").await;
    let target = employee(&mut prep.inner, a, "山田").await;
    let manager = employee(&mut prep.inner, a, "運行管理者").await;
    let admin = employee(&mut prep.inner, a, "管理者").await;
    let driver = employee(&mut prep.inner, a, "運行者").await;
    let waiting = employee(&mut prep.inner, a, "待ち").await;
    let gone = employee(&mut prep.inner, a, "削除済み").await;
    let foreign = employee(&mut prep.inner, b, "別テナント").await;
    set_roles(&mut prep.inner, a, manager, &["manager"]).await;
    set_roles(&mut prep.inner, a, admin, &["driver", "admin"]).await;
    set_roles(&mut prep.inner, a, waiting, &["manager"]).await;
    set_roles(&mut prep.inner, a, gone, &["manager"]).await;
    set_roles(&mut prep.inner, b, foreign, &["manager"]).await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let rec = template3(1);
    let strict = GenApproval::Approved(APPROVAL_STRICT_LINE);
    // 承認者になれる側は承認済みの世代を持つ。待ちは承認待ちだけ
    for (t, who) in [
        (a, manager),
        (a, admin),
        (a, driver),
        (a, gone),
        (b, foreign),
    ] {
        mk(r, t, made(who, None, &rec, ORIGIN_ADD_FINGER, strict)).await;
    }
    mk(r, a, registered(waiting, None, &rec)).await;
    repo.close().await;
    let mut prep = db.client(APP_ROLE).await;
    soft_delete_employee(&mut prep.inner, a, gone).await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let user = Approver::User(admin_id());

    // id で承認する: 承認待ち → 承認済み (admin)。もう承認済み・知らない id・別テナントは Conflict
    let (t1, _) = mk(r, a, registered(target, Some("d1"), &rec)).await;
    let by_id = GenSelector::Id(t1);
    assert_eq!(
        r.approve_generation(b, &by_id, user).await.unwrap(),
        ApproveByEmployee::Conflict
    );
    assert_eq!(
        r.approve_generation(a, &by_id, user).await.unwrap(),
        ApproveByEmployee::Approved
    );
    let g = gen_row(r, a, t1).await;
    assert_eq!(
        (
            g.status.as_str(),
            g.approval_kind.as_deref(),
            g.approved_at.is_some()
        ),
        ("approved", Some("admin"), true)
    );
    assert_eq!(
        r.approve_generation(a, &by_id, user).await.unwrap(),
        ApproveByEmployee::Conflict
    );
    assert_eq!(
        r.approve_generation(a, &GenSelector::Id(Uuid::new_v4()), user)
            .await
            .unwrap(),
        ApproveByEmployee::Conflict
    );
    // 取り消した世代も id なら承認し直せる。取り消しの跡 (時刻・理由) は消える
    assert_eq!(
        r.revoke_generation(a, t1, admin_id(), "rollback", true)
            .await
            .unwrap(),
        RevokeOutcome::Revoked
    );
    assert_eq!(
        gen_row(r, a, t1).await.revoke_reason.as_deref(),
        Some("rollback")
    );
    assert_eq!(
        r.approve_generation(a, &by_id, user).await.unwrap(),
        ApproveByEmployee::Approved
    );
    let g = gen_row(r, a, t1).await;
    assert_eq!(
        (g.status.as_str(), g.revoked_at, g.revoke_reason),
        ("approved", None, None)
    );

    // 人と版で承認する (承認待ちだけ)。版が違う・端末が違うと Conflict、端末が無ければ端末は見ない
    let (t2, _) = mk(r, a, registered(target, Some("d2"), &rec)).await;
    let (t3, _) = mk(r, a, registered(target, Some("d3"), &rec)).await;
    let version = |id: Uuid, device: Option<&str>, at: chrono::DateTime<chrono::Utc>| {
        let _ = id;
        GenSelector::Version {
            employee_id: target,
            version: at,
            device_id: device.map(str::to_owned),
        }
    };
    let (v2, v3) = (
        gen_row(r, a, t2).await.content_version,
        gen_row(r, a, t3).await.content_version,
    );
    let manager_approver = Approver::Employee(manager);
    for bad in [
        version(t2, Some("d2"), v3),
        version(t2, Some("d3"), v2),
        version(t2, Some("d2"), chrono::DateTime::<chrono::Utc>::UNIX_EPOCH),
    ] {
        assert_eq!(
            r.approve_generation(a, &bad, manager_approver)
                .await
                .unwrap(),
            ApproveByEmployee::Conflict
        );
    }
    assert_eq!(gen_row(r, a, t2).await.status, "pending");
    assert_eq!(
        r.approve_generation(a, &version(t2, Some("d2"), v2), manager_approver)
            .await
            .unwrap(),
        ApproveByEmployee::Approved
    );
    let g2 = gen_row(r, a, t2).await;
    assert_eq!(g2.approval_kind.as_deref(), Some("manager"));
    // 承認済みは人と版では承認し直せない。管理者の役割 (admin) でも承認者になれる
    assert_eq!(
        r.approve_generation(a, &version(t2, None, v2), manager_approver)
            .await
            .unwrap(),
        ApproveByEmployee::Conflict
    );
    assert_eq!(
        r.approve_generation(a, &version(t3, None, v3), Approver::Employee(admin))
            .await
            .unwrap(),
        ApproveByEmployee::Approved
    );

    // 承認者の検査: 運行者・居ない人・削除済み・別テナントの管理者は NotManager。待ち (承認済みの世代が無い) は NotEnrolled。
    // どれも何も書かない
    let (t4, _) = mk(r, a, registered(target, Some("d4"), &rec)).await;
    for who in [driver, Uuid::new_v4(), gone, foreign] {
        assert_eq!(
            r.approve_generation(a, &GenSelector::Id(t4), Approver::Employee(who))
                .await
                .unwrap(),
            ApproveByEmployee::ApproverNotManager
        );
    }
    assert_eq!(
        r.approve_generation(a, &GenSelector::Id(t4), Approver::Employee(waiting))
            .await
            .unwrap(),
        ApproveByEmployee::ApproverNotEnrolled
    );
    assert_eq!(gen_row(r, a, t4).await.status, "pending");

    // 取り消した世代は人と版では承認しない
    let v4 = gen_row(r, a, t4).await.content_version;
    assert_eq!(
        r.revoke_generation(a, t4, admin_id(), "manual", false)
            .await
            .unwrap(),
        RevokeOutcome::Revoked
    );
    assert_eq!(
        r.approve_generation(a, &version(t4, None, v4), user)
            .await
            .unwrap(),
        ApproveByEmployee::Conflict
    );

    // 承認待ちの一覧: 古い順・登録した端末つき。削除済みの乗務員は載せない。別テナントは出ない
    let (t5, _) = mk(r, a, registered(target, None, &rec)).await;
    let listed = r.list_pending_modules(a).await.unwrap();
    assert_eq!(
        listed
            .iter()
            .map(|p| (
                p.employee_id,
                p.generation,
                p.registered_device_id.clone(),
                p.device_id.clone()
            ))
            .collect::<Vec<_>>(),
        vec![(waiting, 1, None, None), (target, 5, None, None),]
    );
    assert_eq!(listed[0].name, "待ち");
    assert_eq!(listed[1].generation_id, t5);
    assert!(listed[0].updated_at <= listed[1].updated_at);
    assert!(r.list_pending_modules(b).await.unwrap().is_empty());
    repo.close().await;
    let mut prep = db.client(APP_ROLE).await;
    soft_delete_employee(&mut prep.inner, a, waiting).await;
    assert_eq!(
        approved_by(&mut prep.inner, a, t1).await,
        (Some(admin_id()), None)
    );
    assert_eq!(
        approved_by(&mut prep.inner, a, t2).await,
        (None, Some(manager))
    );
    assert_eq!(
        approved_by(&mut prep.inner, a, t3).await,
        (None, Some(admin))
    );
    assert_eq!(approved_by(&mut prep.inner, a, t4).await, (None, None));
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let listed = repo.inner.list_pending_modules(a).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].employee_id, target);
    repo.close().await;
    db.shutdown();
}

/// 世代の取り消し: 承認待ち・承認済みを取り消せる (理由 manual / rollback)。承認済みの最後の 1 つは `allow_empty` でなければ
/// WouldEmpty。もう取り消してある・知らない・別テナントは NotFound。最新の承認済みを取り消すと 1 つ前が配られる。
#[tokio::test(flavor = "multi_thread")]
async fn revoke_generation_keeps_the_last_approved_unless_allowed() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Gen Revoke A").await;
    let b = tenant(&mut prep.inner, "Gen Revoke B").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let suzuki = employee(&mut prep.inner, a, "鈴木").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let rec = template3(1);
    let strict = GenApproval::Approved(APPROVAL_STRICT_LINE);
    let (g1, _) = mk(r, a, made(yamada, None, &rec, ORIGIN_ADD_FINGER, strict)).await;
    let (g2, _) = mk(r, a, made(yamada, None, &rec, ORIGIN_ADD_FINGER, strict)).await;
    let (g3, _) = mk(r, a, registered(yamada, Some("d1"), &rec)).await;
    let serving = |t: Uuid| async move {
        let rows = r.servable_generations(t, Some(yamada), None).await.unwrap();
        rows.iter()
            .filter(|g| g.is_approved())
            .map(|g| g.generation)
            .collect::<Vec<_>>()
    };
    assert_eq!(serving(a).await, vec![2]);

    // 承認待ちを取り消す (manual)。もう一度・知らない世代・別テナントは NotFound
    assert_eq!(
        r.revoke_generation(b, g3, admin_id(), "manual", false)
            .await
            .unwrap(),
        RevokeOutcome::NotFound
    );
    assert_eq!(
        r.revoke_generation(a, g3, admin_id(), "manual", false)
            .await
            .unwrap(),
        RevokeOutcome::Revoked
    );
    let row = gen_row(r, a, g3).await;
    assert_eq!(
        (
            row.status.as_str(),
            row.revoke_reason.as_deref(),
            row.revoked_at.is_some()
        ),
        ("revoked", Some("manual"), true)
    );
    for id in [g3, Uuid::new_v4()] {
        assert_eq!(
            r.revoke_generation(a, id, admin_id(), "manual", true)
                .await
                .unwrap(),
            RevokeOutcome::NotFound
        );
    }
    // 最新の承認済み (2) を取り消す (rollback) と、1 つ前 (1) が配られる
    assert_eq!(
        r.revoke_generation(a, g2, admin_id(), "rollback", false)
            .await
            .unwrap(),
        RevokeOutcome::Revoked
    );
    assert_eq!(
        gen_row(r, a, g2).await.revoke_reason.as_deref(),
        Some("rollback")
    );
    assert_eq!(serving(a).await, vec![1]);
    // 承認済みの最後の 1 つ (1) は、allow_empty でなければ取り消さない
    assert_eq!(
        r.revoke_generation(a, g1, admin_id(), "manual", false)
            .await
            .unwrap(),
        RevokeOutcome::WouldEmpty
    );
    assert_eq!(gen_row(r, a, g1).await.status, "approved");
    assert_eq!(
        r.revoke_generation(a, g1, admin_id(), "manual", true)
            .await
            .unwrap(),
        RevokeOutcome::Revoked
    );
    assert!(serving(a).await.is_empty());
    // 承認待ちだけの乗務員の承認待ちは、承認済みが無くても取り消せる
    let (p1, _) = mk(r, a, registered(suzuki, Some("d1"), &rec)).await;
    assert_eq!(
        r.revoke_generation(a, p1, admin_id(), "manual", false)
            .await
            .unwrap(),
        RevokeOutcome::Revoked
    );
    repo.close().await;
    db.shutdown();
}

/// 世代の印: 付けると世代の版 (`content_version`) が進み、元の記録は変わらず配る記録が抜いた後の記録になる。効いている印が
/// あれば戻してから付け直す (効いているのは 1 つ)。取り消した世代・削除済みの乗務員・知らない世代・別テナントには付けない。
/// 戻すと版が進み、2 回目は false。一覧は新しい順で、取り消した世代と削除済みの乗務員は出ない。
#[tokio::test(flavor = "multi_thread")]
async fn generation_trims_set_revert_and_list() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Gen Trim A").await;
    let b = tenant(&mut prep.inner, "Gen Trim B").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let suzuki = employee(&mut prep.inner, a, "鈴木").await;
    let gone = employee(&mut prep.inner, a, "退職").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let rec = template3(1);
    let strict = GenApproval::Approved(APPROVAL_STRICT_LINE);
    let (y1, _) = mk(r, a, made(yamada, None, &rec, ORIGIN_ADD_FINGER, strict)).await;
    let (y2, _) = mk(r, a, registered(yamada, Some("d1"), &rec)).await;
    let (y3, _) = mk(r, a, made(yamada, None, &rec, ORIGIN_ADD_FINGER, strict)).await;
    let (s1, _) = mk(r, a, made(suzuki, None, &rec, ORIGIN_ADD_FINGER, strict)).await;
    let (g1, _) = mk(r, a, made(gone, None, &rec, ORIGIN_ADD_FINGER, strict)).await;
    let before = gen_row(r, a, y1).await;

    // 付ける: 元の記録は変わらず、版が進む。承認待ちの世代にも付けられる
    let first = r
        .set_generation_trim(a, y1, &[1, 2], "AAEC", admin_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            first.removed_indexes.clone(),
            first.trimmed_record.as_str(),
            first.created_by_user_id
        ),
        (vec![1, 2], "AAEC", Some(admin_id()))
    );
    let after = gen_row(r, a, y1).await;
    assert_eq!(
        (after.record.as_str(), after.served_record()),
        (rec.as_str(), "AAEC")
    );
    assert!(after.content_version > before.content_version);
    assert_eq!(after.trim, Some(first.clone()));
    assert_eq!(after.created_at, before.created_at);
    // 付け直す: 前の印は戻り (効いているのは 1 つ)、版がまた進む
    let second = r
        .set_generation_trim(a, y1, &[0], "AAED", admin_id())
        .await
        .unwrap()
        .unwrap();
    assert_ne!(second.id, first.id);
    let again = gen_row(r, a, y1).await;
    assert_eq!(again.trim, Some(second.clone()));
    assert!(again.content_version > after.content_version);
    assert!(!r
        .revert_generation_trim(a, first.id, admin_id())
        .await
        .unwrap());
    let pending_trim = r
        .set_generation_trim(a, y2, &[3], "AAEE", admin_id())
        .await
        .unwrap()
        .unwrap();
    let suzuki_trim = r
        .set_generation_trim(a, s1, &[4], "AAEF", admin_id())
        .await
        .unwrap()
        .unwrap();
    let gone_trim = r
        .set_generation_trim(a, g1, &[5], "AAEG", admin_id())
        .await
        .unwrap()
        .unwrap();

    // 付けられない: 取り消した世代・知らない世代・別テナント
    assert_eq!(
        r.revoke_generation(a, y3, admin_id(), "manual", false)
            .await
            .unwrap(),
        RevokeOutcome::Revoked
    );
    for (t, id) in [(a, y3), (a, Uuid::new_v4()), (b, y1)] {
        assert_eq!(
            r.set_generation_trim(t, id, &[0], "AAEC", admin_id())
                .await
                .unwrap(),
            None
        );
    }

    // 一覧: 効いている印だけ、新しい順。別テナントは空。取り消した世代の印は出ない
    let listed = r.list_generation_trims(a).await.unwrap();
    assert_eq!(
        listed.iter().map(|t| t.id).collect::<Vec<_>>(),
        vec![gone_trim.id, suzuki_trim.id, pending_trim.id, second.id]
    );
    let item = listed.iter().find(|t| t.id == second.id).unwrap();
    assert_eq!(
        (
            item.employee_id,
            item.name.as_str(),
            item.generation_id,
            item.generation,
            item.device_id.clone(),
            item.removed_indexes.clone(),
            item.created_at,
            item.created_by_user_id,
        ),
        (
            yamada,
            "山田",
            y1,
            1,
            None,
            vec![0],
            second.created_at,
            Some(admin_id())
        )
    );
    let pending_item = listed.iter().find(|t| t.id == pending_trim.id).unwrap();
    assert_eq!(pending_item.device_id.as_deref(), Some("d1"));
    assert!(r.list_generation_trims(b).await.unwrap().is_empty());
    assert_eq!(
        r.set_generation_trim(a, y3, &[0], "AAEC", admin_id())
            .await
            .unwrap(),
        None
    );

    // 戻す: 版が進み、配る記録は元の記録に戻る。2 回目・知らない印・別テナントは false
    let v = gen_row(r, a, y1).await.content_version;
    assert!(!r
        .revert_generation_trim(b, second.id, admin_id())
        .await
        .unwrap());
    assert!(r
        .revert_generation_trim(a, second.id, admin_id())
        .await
        .unwrap());
    let reverted = gen_row(r, a, y1).await;
    assert!(reverted.content_version > v);
    assert_eq!(reverted.served_record(), rec);
    assert_eq!(reverted.trim, None);
    assert!(!r
        .revert_generation_trim(a, second.id, admin_id())
        .await
        .unwrap());
    assert!(!r
        .revert_generation_trim(a, Uuid::new_v4(), admin_id())
        .await
        .unwrap());
    // 戻したあとにまた付けられる (戻した跡は履歴)
    assert!(r
        .set_generation_trim(a, y1, &[2], "AAEH", admin_id())
        .await
        .unwrap()
        .is_some());

    // 削除済みの乗務員の世代には付けられず、一覧にも出ない
    repo.close().await;
    let mut prep = db.client(APP_ROLE).await;
    soft_delete_employee(&mut prep.inner, a, gone).await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    assert_eq!(
        r.set_generation_trim(a, g1, &[0], "AAEC", admin_id())
            .await
            .unwrap(),
        None
    );
    assert!(r
        .list_generation_trims(a)
        .await
        .unwrap()
        .iter()
        .all(|t| t.employee_id != gone));
    repo.close().await;
    db.shutdown();
}

/// 備考の検索 (取り下げを除く) の結果の id (新しい順)。
async fn note_ids(
    repo: &Arc<PgVeinTemplates>,
    tenant_id: Uuid,
    query: Option<&str>,
    tag: Option<&str>,
    employee_id: Option<Uuid>,
    limit: i64,
) -> Vec<Uuid> {
    let spec = NoteSearch {
        query: query.map(str::to_owned),
        tag: tag.map(str::to_owned),
        employee_id,
        limit,
    };
    let rows = repo
        .search_generation_notes(tenant_id, &spec)
        .await
        .unwrap();
    rows.iter().map(|n| n.id).collect()
}

/// 備考: 世代ごとに足せて (タグつき)、検索は本文の部分一致 (`%` `_` `\` は文字どおり)・タグ・乗務員・件数で絞り、取り下げは
/// 検索から外れて一覧には残る。DB のトリガーが本文の書き換えと DELETE を拒む (`alc_api_app` は DELETE の権限も無い)。
#[tokio::test(flavor = "multi_thread")]
async fn generation_notes_are_append_only_and_searchable() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Gen Note A").await;
    let b = tenant(&mut prep.inner, "Gen Note B").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let suzuki = employee(&mut prep.inner, a, "鈴木").await;
    let gone = employee(&mut prep.inner, a, "退職").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let rec = template3(1);
    let strict = GenApproval::Approved(APPROVAL_STRICT_LINE);
    let (y1, _) = mk(r, a, made(yamada, None, &rec, ORIGIN_ADD_FINGER, strict)).await;
    let (y2, _) = mk(r, a, registered(yamada, Some("d1"), &rec)).await;
    let (s1, _) = mk(r, a, made(suzuki, None, &rec, ORIGIN_ADD_FINGER, strict)).await;
    let (g1, _) = mk(r, a, made(gone, None, &rec, ORIGIN_ADD_FINGER, strict)).await;
    let tags = |t: &[&str]| t.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
    let author = Uuid::from_u128(0xA1);
    let add = |g: Uuid, body: &'static str, t: Vec<String>| async move {
        r.add_generation_note(a, g, body, &t, author).await.unwrap()
    };

    // 足す: 世代の番号と乗務員が付き、取り下げは空
    let n1 = add(
        y1,
        "中指は写らないので薬指で登録",
        tags(&["finger", "note"]),
    )
    .await
    .unwrap();
    assert_eq!(
        (
            n1.generation_id,
            n1.employee_id,
            n1.generation,
            n1.body.as_str(),
            n1.tags.clone(),
            n1.author_user_id
        ),
        (
            y1,
            yamada,
            1,
            "中指は写らないので薬指で登録",
            tags(&["finger", "note"]),
            author
        )
    );
    assert_eq!((n1.retracted_at, n1.retracted_by_user_id), (None, None));
    let n2 = add(y1, "光が通りにくい 100% の日", tags(&["light"]))
        .await
        .unwrap();
    let n3 = add(y2, "a_b", vec![]).await.unwrap();
    let n4 = add(y2, "axb", vec![]).await.unwrap();
    let n5 = add(y2, "back\\slash", tags(&["finger"])).await.unwrap();
    let n6 = add(s1, "Upper CASE", tags(&["finger"])).await.unwrap();
    add(g1, "退職者の備考", vec![]).await.unwrap();
    // 世代が無い (知らない id・別テナント) と足せない。削除済みの乗務員の世代も
    assert!(add(Uuid::new_v4(), "x", vec![]).await.is_none());
    assert!(r
        .add_generation_note(b, y1, "x", &[], author)
        .await
        .unwrap()
        .is_none());

    // 乗務員を削除する (その人の備考は検索に出ない)
    repo.close().await;
    let mut prep = db.client(APP_ROLE).await;
    soft_delete_employee(&mut prep.inner, a, gone).await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;

    // 世代の備考: 取り下げも含め、古い順
    let listed = r.generation_notes(a, y1).await.unwrap();
    assert_eq!(listed, vec![n1.clone(), n2.clone()]);
    assert!(r.generation_notes(b, y1).await.unwrap().is_empty());
    assert!(r
        .generation_notes(a, Uuid::new_v4())
        .await
        .unwrap()
        .is_empty());

    // 検索: 本文の部分一致 (大文字小文字を区別しない)。`%` `_` `\` は文字どおりに探す
    let search = |query: Option<&'static str>,
                  tag: Option<&'static str>,
                  who: Option<Uuid>,
                  limit: i64| { note_ids(r, a, query, tag, who, limit) };
    assert_eq!(search(Some("写らない"), None, None, 10).await, vec![n1.id]);
    assert_eq!(
        search(Some("upper case"), None, None, 10).await,
        vec![n6.id]
    );
    assert_eq!(search(Some("%"), None, None, 10).await, vec![n2.id]);
    assert_eq!(search(Some("_"), None, None, 10).await, vec![n3.id]);
    assert_eq!(search(Some("a_b"), None, None, 10).await, vec![n3.id]);
    assert_eq!(search(Some("\\"), None, None, 10).await, vec![n5.id]);
    // 語が無ければ全部 (新しい順。削除済みの乗務員の備考は出ない)
    assert_eq!(
        search(None, None, None, 10).await,
        vec![n6.id, n5.id, n4.id, n3.id, n2.id, n1.id]
    );
    // タグ・乗務員・件数
    assert_eq!(
        search(None, Some("finger"), None, 10).await,
        vec![n6.id, n5.id, n1.id]
    );
    assert_eq!(
        search(None, Some("finger"), Some(yamada), 10).await,
        vec![n5.id, n1.id]
    );
    assert_eq!(
        search(Some("写"), Some("finger"), Some(yamada), 10).await,
        vec![n1.id]
    );
    assert_eq!(search(None, None, Some(suzuki), 10).await, vec![n6.id]);
    assert_eq!(search(None, None, None, 2).await, vec![n6.id, n5.id]);
    assert!(search(None, Some("none"), None, 10).await.is_empty());
    assert!(r
        .search_generation_notes(
            b,
            &NoteSearch {
                limit: 10,
                ..NoteSearch::default()
            }
        )
        .await
        .unwrap()
        .is_empty());

    // 件数 (取り下げを除く)・取り下げ (もう一度・知らない・別テナントは false)
    let count_of = |rows: &[alc_vein::repo::NoteCount], g: Uuid| {
        rows.iter().find(|c| c.generation_id == g).map(|c| c.count)
    };
    let counts = r.generation_note_counts(a, yamada).await.unwrap();
    assert_eq!(
        (count_of(&counts, y1), count_of(&counts, y2)),
        (Some(2), Some(3))
    );
    assert!(!r
        .retract_generation_note(b, n2.id, admin_id())
        .await
        .unwrap());
    assert!(r
        .retract_generation_note(a, n2.id, admin_id())
        .await
        .unwrap());
    assert!(!r
        .retract_generation_note(a, n2.id, admin_id())
        .await
        .unwrap());
    assert!(!r
        .retract_generation_note(a, Uuid::new_v4(), admin_id())
        .await
        .unwrap());
    let counts = r.generation_note_counts(a, yamada).await.unwrap();
    assert_eq!(count_of(&counts, y1), Some(1));
    assert!(r
        .generation_note_counts(a, Uuid::new_v4())
        .await
        .unwrap()
        .is_empty());
    assert!(r
        .generation_note_counts(b, yamada)
        .await
        .unwrap()
        .is_empty());
    // 取り下げた備考は検索から外れ、一覧には取り下げた人と時刻つきで残る
    assert!(search(Some("%"), None, None, 10).await.is_empty());
    let listed = r.generation_notes(a, y1).await.unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[1].id, n2.id);
    assert_eq!(
        (
            listed[1].retracted_by_user_id,
            listed[1].retracted_at.is_some(),
            listed[1].body.as_str()
        ),
        (Some(admin_id()), true, "光が通りにくい 100% の日")
    );
    repo.close().await;

    // 追記だけ: 本文・タグの書き換え、取り下げの取り消し、再度の取り下げは DB のトリガーが拒む (表の所有者の側 (superuser) でも、
    // アプリのロールでも)。アプリのロールは DELETE の権限も無い。
    // (直の DELETE をトリガーで拒む分は確かめない: 関数に SET search_path が付いていると pg_trigger_depth() が 1 多く出て、
    //  直の DELETE も「CASCADE の中」と見なされる。報告に書く)
    let su = db.superuser().await;
    let c = &su.inner;
    let blocked = |e: tokio_postgres::Error| {
        e.as_db_error()
            .map(|d| (d.code().code().to_owned(), d.message().to_owned()))
            .unwrap()
    };
    for sql in [
        "UPDATE alc_api.vein_generation_notes SET body = 'x'",
        "UPDATE alc_api.vein_generation_notes SET tags = '{x}'",
        "UPDATE alc_api.vein_generation_notes SET retracted_at = NULL WHERE retracted_at IS NOT NULL",
        "UPDATE alc_api.vein_generation_notes SET retracted_at = now() WHERE retracted_at IS NOT NULL",
    ] {
        let (code, message) = blocked(c.execute(sql, &[]).await.unwrap_err());
        assert_eq!(code, "P0001", "{sql}");
        assert!(message.contains("can only be retracted once"), "{message}");
    }
    su.close().await;
    let mut app = db.client(APP_ROLE).await;
    for sql in [
        "UPDATE vein_generation_notes SET body = 'x' WHERE tenant_id = $1",
        "UPDATE vein_generation_notes SET retracted_at = NULL WHERE tenant_id = $1",
    ] {
        let err = app
            .inner
            .tenant_tx(a, move |tx| {
                Box::pin(async move { tx.execute_typed(sql, &[(&a, Type::UUID)]).await })
            })
            .await
            .unwrap_err();
        assert_eq!(blocked(err).0, "P0001", "{sql}");
    }
    // DELETE の権限が無い (42501)
    let err = app
        .inner
        .tenant_tx(a, move |tx| {
            Box::pin(async move {
                tx.execute_typed(
                    "DELETE FROM vein_generation_notes WHERE tenant_id = $1",
                    &[(&a, Type::UUID)],
                )
                .await
            })
        })
        .await
        .unwrap_err();
    assert_eq!(blocked(err).0, "42501");
    app.close().await;

    // 世代を消す (乗務員の登録の削除) と、世代の備考・印も一緒に消える (CASCADE は所有者の権限で動くので通る)
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    assert!(r
        .set_generation_trim(a, y1, &[0], "AAEC", admin_id())
        .await
        .unwrap()
        .is_some());
    assert!(r.delete(a, yamada).await.unwrap());
    assert!(r.generation_notes(a, y1).await.unwrap().is_empty());
    assert!(r.list_generation_trims(a).await.unwrap().is_empty());
    assert!(r
        .generations_of_employee(a, yamada)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        note_ids(r, a, None, None, None, 10).await,
        vec![n6.id],
        "ほかの乗務員の備考は残る"
    );
    assert!(!r.delete(a, yamada).await.unwrap());
    repo.close().await;
    db.shutdown();
}

/// 一覧と人数: 承認待ち・承認済みの一覧は chara の行と module の世代の両方を出し (世代は承認済みなら人ごとに配る 1 つ、
/// 承認待ちは世代ごと。取り消しだけの人・削除済みの乗務員は出ない)、`approve` は chara の行だけを承認する。
/// 人数は chara と module で別に数える (旧い module 形式の行は数えない)。
#[tokio::test(flavor = "multi_thread")]
async fn approval_lists_and_counts_cover_chara_rows_and_generations() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Gen List A").await;
    let b = tenant(&mut prep.inner, "Gen List B").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let suzuki = employee(&mut prep.inner, a, "鈴木").await;
    let sato = employee(&mut prep.inner, a, "佐藤").await;
    let tanaka = employee(&mut prep.inner, a, "田中").await;
    let kimura = employee(&mut prep.inner, a, "木村").await;
    let gone = employee(&mut prep.inner, a, "退職").await;
    let old = employee(&mut prep.inner, a, "旧形式").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let rec = template3(1);
    let strict = GenApproval::Approved(APPROVAL_STRICT_LINE);

    // chara: 山田は承認済み、鈴木は承認待ち。旧い module 形式の行 (旧) はどちらの一覧にも人数にも出ない
    let y_at = r
        .upsert(a, yamada, "tpl", FORMAT_CHARA, None)
        .await
        .unwrap()
        .unwrap();
    let s_at = r
        .upsert(a, suzuki, "tpl", FORMAT_CHARA, None)
        .await
        .unwrap()
        .unwrap();
    r.upsert(a, old, rec.as_str(), FORMAT_MODULE, Some("kiosk-1"))
        .await
        .unwrap()
        .unwrap();
    // 承認 (chara だけ): 版が違う・別テナント・世代しか持たない乗務員・承認済みの再承認は false
    let early = y_at - chrono::Duration::seconds(1);
    assert!(!r.approve(a, yamada, admin_id(), early).await.unwrap());
    assert!(!r.approve(b, yamada, admin_id(), y_at).await.unwrap());
    assert!(r.approve(a, yamada, admin_id(), y_at).await.unwrap());
    assert!(!r.approve(a, yamada, admin_id(), y_at).await.unwrap());
    assert!(!r.approve(a, old, admin_id(), y_at).await.unwrap());

    // module: 佐藤は 承認済み 2 つ (2 に印) と承認待ち 1 つ、田中は取り消しだけ、木村は承認待ちだけ、退職は承認済み
    mk(r, a, made(sato, None, &rec, ORIGIN_ADD_FINGER, strict)).await;
    let (s2, _) = mk(r, a, made(sato, None, &rec, ORIGIN_ADD_FINGER, strict)).await;
    let (s3, _) = mk(r, a, registered(sato, Some("d1"), &rec)).await;
    let (t1, _) = mk(r, a, made(tanaka, None, &rec, ORIGIN_ADD_FINGER, strict)).await;
    let (k1, _) = mk(r, a, registered(kimura, Some("d2"), &rec)).await;
    mk(r, a, made(gone, None, &rec, ORIGIN_ADD_FINGER, strict)).await;
    r.revoke_generation(a, t1, admin_id(), "manual", true)
        .await
        .unwrap();
    let trim = r
        .set_generation_trim(a, s2, &[0], "AAEC", admin_id())
        .await
        .unwrap()
        .unwrap();
    repo.close().await;
    let mut prep = db.client(APP_ROLE).await;
    soft_delete_employee(&mut prep.inner, a, gone).await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let s2_row = gen_row(r, a, s2).await;
    let s3_row = gen_row(r, a, s3).await;
    let k1_row = gen_row(r, a, k1).await;

    // 承認済みの一覧: chara の山田と、佐藤の配る世代 (2。印つき。版は印で進んだ content_version)
    let done = r.list_by_approval(a, true).await.unwrap();
    assert_eq!(
        done.iter()
            .map(|i| i.employee_id)
            .collect::<std::collections::BTreeSet<_>>(),
        [yamada, sato].into_iter().collect()
    );
    let item = done.iter().find(|i| i.employee_id == sato).unwrap();
    assert_eq!(item.updated_at, s2_row.content_version);
    let base_trim = item.base_trim.as_ref().unwrap();
    assert_eq!(
        (
            base_trim.removed_indexes.clone(),
            base_trim.trimmed_at,
            base_trim.trimmed_by_user_id
        ),
        (vec![0], trim.created_at, Some(admin_id()))
    );
    let item = done.iter().find(|i| i.employee_id == yamada).unwrap();
    assert_eq!(
        (item.base_trim.as_ref(), item.updated_at.timestamp() > 0),
        (None, true)
    );
    assert!(done.windows(2).all(|w| w[0].updated_at <= w[1].updated_at));
    // 承認待ちの一覧: chara の鈴木と、世代ごと (佐藤の 3・木村の 1)。承認待ちの世代の版は content_version
    let waiting = r.list_by_approval(a, false).await.unwrap();
    let ids: std::collections::BTreeSet<Uuid> = waiting.iter().map(|i| i.employee_id).collect();
    assert_eq!(ids, [suzuki, sato, kimura].into_iter().collect());
    assert_eq!(
        waiting
            .iter()
            .find(|i| i.employee_id == sato)
            .unwrap()
            .updated_at,
        s3_row.content_version
    );
    assert_eq!(
        waiting
            .iter()
            .find(|i| i.employee_id == kimura)
            .unwrap()
            .updated_at,
        k1_row.content_version
    );
    assert_eq!(
        waiting
            .iter()
            .find(|i| i.employee_id == suzuki)
            .unwrap()
            .updated_at,
        s_at
    );
    assert!(waiting.iter().all(|i| i.base_trim.is_none()));
    assert!(r.list_by_approval(b, true).await.unwrap().is_empty());
    assert!(r.list_by_approval(b, false).await.unwrap().is_empty());

    // 人数: chara は山田・鈴木 (旧形式は数えない)。module は世代を持つ乗務員 (取り消しだけの田中・削除済みは数えない)
    assert_eq!(r.registration_count(a, yamada).await.unwrap(), (2, true));
    assert_eq!(r.registration_count(a, sato).await.unwrap(), (2, false));
    assert_eq!(r.registration_count(b, yamada).await.unwrap(), (0, false));
    assert_eq!(
        r.module_registration_count(a, sato).await.unwrap(),
        (2, true)
    );
    assert_eq!(
        r.module_registration_count(a, kimura).await.unwrap(),
        (2, true)
    );
    for who in [tanaka, yamada, gone] {
        assert_eq!(
            r.module_registration_count(a, who).await.unwrap(),
            (2, false)
        );
    }
    assert_eq!(
        r.module_registration_count(b, sato).await.unwrap(),
        (0, false)
    );
    repo.close().await;
    db.shutdown();
}

/// 登録の削除: 世代があれば世代も印も備考も消えて true (登録が世代だけでも)、chara の行だけ・旧い module 形式の行だけでも true、
/// 何も無ければ false。ほかのテナントの乗務員・ほかの乗務員の世代は消えない。
#[tokio::test(flavor = "multi_thread")]
async fn delete_removes_generations_with_their_trims_and_notes() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Gen Delete A").await;
    let b = tenant(&mut prep.inner, "Gen Delete B").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let suzuki = employee(&mut prep.inner, a, "鈴木").await;
    let sato = employee(&mut prep.inner, a, "佐藤").await;
    let old = employee(&mut prep.inner, a, "旧形式").await;
    let nothing = employee(&mut prep.inner, a, "未登録").await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let rec = template3(1);
    let strict = GenApproval::Approved(APPROVAL_STRICT_LINE);
    let (y1, _) = mk(r, a, made(yamada, None, &rec, ORIGIN_ADD_FINGER, strict)).await;
    mk(r, a, registered(yamada, Some("d1"), &rec)).await;
    let (s1, _) = mk(r, a, made(suzuki, None, &rec, ORIGIN_ADD_FINGER, strict)).await;
    r.set_generation_trim(a, y1, &[0], "AAEC", admin_id())
        .await
        .unwrap()
        .unwrap();
    r.add_generation_note(a, y1, "メモ", &[], admin_id())
        .await
        .unwrap()
        .unwrap();
    r.add_generation_note(a, s1, "別の人のメモ", &[], admin_id())
        .await
        .unwrap()
        .unwrap();
    r.upsert(a, sato, "tpl", FORMAT_CHARA, None)
        .await
        .unwrap()
        .unwrap();
    r.upsert(a, old, &rec, FORMAT_MODULE, Some("kiosk-1"))
        .await
        .unwrap()
        .unwrap();
    // 別のテナントからは消せない
    assert!(!r.delete(b, yamada).await.unwrap());
    assert!(r.delete(a, yamada).await.unwrap());
    assert!(!r.delete(a, yamada).await.unwrap());
    assert!(r.delete(a, sato).await.unwrap());
    assert!(r.delete(a, old).await.unwrap());
    assert!(!r.delete(a, nothing).await.unwrap());
    repo.close().await;
    // 山田の世代・印・備考は消え、鈴木のは残る
    let su = db.superuser().await;
    let counts = |table: &'static str, who: Uuid| {
        let c = &su.inner;
        async move {
            let sql = format!("SELECT count(*) FROM alc_api.{table} WHERE employee_id = $1");
            c.query_one(&sql, &[&who]).await.unwrap().get::<_, i64>(0)
        }
    };
    for table in [
        "vein_record_generations",
        "vein_generation_trims",
        "vein_generation_notes",
    ] {
        assert_eq!(counts(table, yamada).await, 0, "{table}");
    }
    assert_eq!(counts("vein_record_generations", suzuki).await, 1);
    assert_eq!(counts("vein_generation_notes", suzuki).await, 1);
    assert_eq!(
        counts("vein_templates", sato).await + counts("vein_templates", old).await,
        0
    );
    su.close().await;
    db.shutdown();
}

/// 世代の口 (`/vein/generations/...`) を通しで: 登録 (承認待ち) → 管理者の承認 → 世代の一覧 → 2 世代目 → 取り消し (最後の 1 つは
/// 拒み、allow_empty で通す) → 承認し直し → 1 つ前に戻す → 運行管理者の承認 → 備考 (書く・一覧・検索・取り下げ) と、管理者でない
/// 呼び出し・存在しない世代の断り方。
#[tokio::test(flavor = "multi_thread")]
async fn generation_routes_run_from_registration_to_notes() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Gen Routes A").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let manager = employee(&mut prep.inner, a, "運行管理者").await;
    set_roles(&mut prep.inner, a, manager, &["manager"]).await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let admin = |method: &'static str, uri: String, body: Option<Value>| async move {
        send_as(r, a, Some("admin"), method, &uri, body).await
    };
    let rec = template3(1);
    let reg = |employee_id: Uuid, device: &'static str| {
        let record = rec.clone();
        async move {
            let uri = format!("/vein/templates/{employee_id}/module");
            let (status, v) =
                send_with_device(r, a, device, &uri, json!({ "record": record })).await;
            assert_eq!(status, StatusCode::OK, "{v}");
            v
        }
    };
    let served = || async {
        let (_, v) = send(r, a, "GET", "/vein/module-templates", None).await;
        v["templates"].as_array().unwrap().clone()
    };

    // 管理者の乗務員の記録を先に 1 つ承認済みにする
    let m = reg(manager, "kiosk-1").await;
    let m_id = m["generation_id"].as_str().unwrap().to_owned();
    assert_eq!(
        admin("POST", format!("/vein/generations/{m_id}/approve"), None)
            .await
            .0,
        StatusCode::NO_CONTENT
    );

    // 1 世代目 (初めての登録は承認待ち)。管理者でないと世代の一覧も承認も 403
    let g1 = reg(yamada, "kiosk-1").await;
    let g1_id = g1["generation_id"].as_str().unwrap().to_owned();
    assert_eq!(
        (&g1["generation"], &g1["approved"]),
        (&json!(1), &json!(false))
    );
    assert!(served()
        .await
        .iter()
        .all(|t| t["employee_id"] != yamada.to_string()));
    let list_uri = format!("/vein/templates/{yamada}/generations");
    assert_eq!(
        send(r, a, "GET", &list_uri, None).await.0,
        StatusCode::FORBIDDEN
    );
    let approve_uri = format!("/vein/generations/{g1_id}/approve");
    assert_eq!(
        send(r, a, "POST", &approve_uri, None).await.0,
        StatusCode::FORBIDDEN
    );
    let (status, v) = admin("GET", list_uri.clone(), None).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["generations"][0]["status"], "pending");
    assert_eq!(v["generations"][0]["serving"], false);
    // 承認 (204)。もう一度・知らない世代は 409
    assert_eq!(
        admin("POST", approve_uri.clone(), None).await.0,
        StatusCode::NO_CONTENT
    );
    let (status, v) = admin("POST", approve_uri.clone(), None).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::CONFLICT, &json!("approve_conflict"))
    );
    let unknown = format!("/vein/generations/{}/approve", Uuid::new_v4());
    assert_eq!(admin("POST", unknown, None).await.0, StatusCode::CONFLICT);

    // 2 世代目 (別の端末で登録。合わないので承認待ち)。配る世代は 1 のまま。一覧で serving が付くのは 1
    let g2 = reg(yamada, "kiosk-2").await;
    let g2_id = g2["generation_id"].as_str().unwrap().to_owned();
    assert_eq!(g2["approved"], false);
    let (_, v) = admin("GET", list_uri.clone(), None).await;
    let rows = v["generations"].as_array().unwrap();
    assert_eq!(
        rows.iter()
            .map(|g| (g["generation"].clone(), g["serving"].clone()))
            .collect::<Vec<_>>(),
        vec![(json!(2), json!(false)), (json!(1), json!(true))]
    );

    // 取り消し: 承認待ちを取り消す (204、もう一度は 404)。承認済みの最後の 1 つは 409、allow_empty で 204 (全端末で空になる)
    // (本文は {} を送る。Content-Type が JSON で本文が空だと 400 になる)
    let revoke = |id: &str| format!("/vein/generations/{id}/revoke");
    let none = || Some(json!({}));
    assert_eq!(
        admin("POST", revoke(&g2_id), none()).await.0,
        StatusCode::NO_CONTENT
    );
    let (status, v) = admin("POST", revoke(&g2_id), none()).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::NOT_FOUND, &json!("generation_not_found"))
    );
    assert_eq!(
        send(r, a, "POST", &revoke(&g1_id), none()).await.0,
        StatusCode::FORBIDDEN
    );
    let (status, v) = admin("POST", revoke(&g1_id), none()).await;
    assert_eq!(
        (status, &v["error"]),
        (
            StatusCode::CONFLICT,
            &json!("would_leave_no_approved_generation")
        )
    );
    let body = Some(json!({ "allow_empty": true }));
    assert_eq!(
        admin("POST", revoke(&g1_id), body).await.0,
        StatusCode::NO_CONTENT
    );
    assert!(served()
        .await
        .iter()
        .all(|t| t["employee_id"] != yamada.to_string()));
    // 取り消した世代は承認し直せる (戻したことを取り消す)
    assert_eq!(
        admin("POST", approve_uri.clone(), None).await.0,
        StatusCode::NO_CONTENT
    );
    assert!(served()
        .await
        .iter()
        .any(|t| t["employee_id"] == yamada.to_string()));

    // 戻す (rollback): 1 つ前の承認済みが無いと 409。指を足して 3 世代目を作ると、戻せて、配る世代が 1 に戻る
    let rollback = format!("/vein/templates/{yamada}/rollback");
    let (status, v) = admin("POST", rollback.clone(), None).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::CONFLICT, &json!("no_previous_generation"))
    );
    assert_eq!(
        send(r, a, "POST", &rollback, None).await.0,
        StatusCode::FORBIDDEN
    );
    let uri = format!("/vein/templates/{yamada}/module/devices");
    let (status, v) = send_with_device(r, a, "kiosk-3", &uri, json!({ "record": rec })).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["generation"], 3);
    let (status, v) = admin("POST", rollback.clone(), None).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (&v["revoked_generation"], &v["serving_generation"]),
        (&json!(3), &json!(1))
    );
    let mine = served().await;
    let mine = mine
        .iter()
        .find(|t| t["employee_id"] == yamada.to_string())
        .unwrap();
    assert_eq!(mine["generation"], 1);

    // 運行管理者の承認 (世代の id): 自己承認は 403、知らない世代は 404、運行管理者でなければ 403、承認できる
    let g4 = reg(yamada, "kiosk-4").await;
    let g4_id = g4["generation_id"].as_str().unwrap().to_owned();
    let by_employee = |id: &str| format!("/vein/generations/{id}/approve-by-employee");
    let post = |uri: String, body: Value| async move { send(r, a, "POST", &uri, Some(body)).await };
    let (status, v) = post(
        by_employee(&g4_id),
        json!({ "approver_employee_id": yamada }),
    )
    .await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::FORBIDDEN, &json!("self_approval"))
    );
    let (status, v) = post(
        by_employee(&Uuid::new_v4().to_string()),
        json!({ "approver_employee_id": manager }),
    )
    .await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::NOT_FOUND, &json!("generation_not_found"))
    );
    let (status, v) = post(
        by_employee(&g4_id),
        json!({ "approver_employee_id": Uuid::new_v4() }),
    )
    .await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::FORBIDDEN, &json!("approver_not_manager"))
    );
    let (status, _) = post(
        by_employee(&g4_id),
        json!({ "approver_employee_id": manager }),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let mine = served().await;
    let mine = mine
        .iter()
        .find(|t| t["employee_id"] == yamada.to_string())
        .unwrap();
    assert_eq!(mine["generation"], 4);

    // 備考: 管理者だけが書ける。本文は 1〜1000 文字、世代が無ければ 404
    let notes = format!("/vein/generations/{g4_id}/notes");
    let body = json!({ "body": " 中指は写らないので薬指で登録 ", "tags": ["finger"] });
    assert_eq!(
        send(r, a, "POST", &notes, Some(body.clone())).await.0,
        StatusCode::FORBIDDEN
    );
    let (status, note) = admin("POST", notes.clone(), Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{note}");
    assert_eq!(
        (
            &note["body"],
            &note["generation"],
            &note["tags"],
            &note["author_user_id"]
        ),
        (
            &json!("中指は写らないので薬指で登録"),
            &json!(4),
            &json!(["finger"]),
            &json!(admin_id())
        )
    );
    let (status, v) = admin("POST", notes.clone(), Some(json!({ "body": "  " }))).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::UNPROCESSABLE_ENTITY, &json!("invalid_note"))
    );
    let unknown_notes = format!("/vein/generations/{}/notes", Uuid::new_v4());
    let (status, v) = admin("POST", unknown_notes, Some(json!({ "body": "x" }))).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::NOT_FOUND, &json!("generation_not_found"))
    );
    let (_, v) = admin("GET", notes.clone(), None).await;
    assert_eq!(v["notes"].as_array().unwrap().len(), 1);
    let search = format!("/vein/generation-notes?query=%E5%86%99%E3%82%89%E3%81%AA%E3%81%84&tag=finger&employee_id={yamada}");
    let (_, v) = admin("GET", search.clone(), None).await;
    assert_eq!(v["notes"].as_array().unwrap().len(), 1);
    assert_eq!(
        send(r, a, "GET", &search, None).await.0,
        StatusCode::FORBIDDEN
    );
    // 世代の一覧に備考の件数が出る。取り下げると検索から外れ、もう一度は 404
    let (_, v) = admin("GET", list_uri.clone(), None).await;
    let counts: Vec<_> = v["generations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|g| (g["generation"].clone(), g["note_count"].clone()))
        .collect();
    assert_eq!(counts[0], (json!(4), json!(1)));
    let retract = format!(
        "/vein/generation-notes/{}/retract",
        note["id"].as_str().unwrap()
    );
    assert_eq!(
        admin("POST", retract.clone(), None).await.0,
        StatusCode::NO_CONTENT
    );
    let (status, v) = admin("POST", retract, None).await;
    assert_eq!(
        (status, &v["error"]),
        (StatusCode::NOT_FOUND, &json!("note_not_found"))
    );
    let (_, v) = admin("GET", search, None).await;
    assert_eq!(v["notes"], json!([]));
    let (_, v) = admin("GET", notes, None).await;
    assert_eq!(v["notes"].as_array().unwrap().len(), 1);
    repo.close().await;
    db.shutdown();
}

/// 移行 (alc-migrations 244、`alc_api.migrate_vein_record_generations()`): 旧い表 (基・端末の記録・基の印) に行を入れてから流すと、
/// 世代と印ができ、もう一度流しても増えない。chara の行・削除済みの乗務員は移さない。
#[tokio::test(flavor = "multi_thread")]
async fn migration_244_moves_old_rows_into_generations_once() {
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Gen Migrate A").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let suzuki = employee(&mut prep.inner, a, "鈴木").await;
    let gone = employee(&mut prep.inner, a, "退職").await;
    soft_delete_employee(&mut prep.inner, a, gone).await;
    prep.close().await;
    let (full, trimmed) = (template3(1), template3(2));
    let su = db.superuser().await;
    let c = &su.inner;
    // 山田: 基 (承認済み、印あり = original_record を持つ) と、別の端末の記録 (承認済み、あとから)。鈴木: chara。退職: 基
    c.execute(
        "INSERT INTO alc_api.vein_templates (tenant_id, employee_id, template, template_format, registered_device_id, approved_at, \
         original_record, base_trimmed_indexes, base_trimmed_at, updated_at) \
         VALUES ($1, $2, $3, 'module', 'kiosk-1', now(), $4, '{5}', '2026-11-01T00:00:00Z', '2026-11-01T00:00:00Z')",
        &[&a, &yamada, &trimmed, &full],
    )
    .await
    .unwrap();
    c.execute(
        "INSERT INTO alc_api.vein_device_records (tenant_id, employee_id, device_id, record, approved_at, updated_at) \
         VALUES ($1, $2, 'kiosk-2', $3, now(), '2026-11-02T00:00:00Z')",
        &[&a, &yamada, &full],
    )
    .await
    .unwrap();
    for (who, format) in [(suzuki, "chara"), (gone, "module")] {
        c.execute(
            "INSERT INTO alc_api.vein_templates (tenant_id, employee_id, template, template_format, approved_at) \
             VALUES ($1, $2, $3, $4, now())",
            &[&a, &who, &full, &format],
        )
        .await
        .unwrap();
    }
    let moved: i32 = c
        .query_one("SELECT alc_api.migrate_vein_record_generations()", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(moved, 2);
    let rows = c
        .query(
            "SELECT employee_id, generation, status, origin, registered_device_id, record, source_kind \
             FROM alc_api.vein_record_generations ORDER BY employee_id, generation",
            &[],
        )
        .await
        .unwrap();
    let got: Vec<(Uuid, i32, String, String, Option<String>, String, String)> = rows
        .iter()
        .map(|r| {
            (
                r.get(0),
                r.get(1),
                r.get(2),
                r.get(3),
                r.get(4),
                r.get(5),
                r.get(6),
            )
        })
        .collect();
    // 基の印は配る世代から外れないよう、印のある基を一番新しい承認済みにする (世代 2)。端末の記録が世代 1。
    // 基の record は印で抜く前。chara と削除済みの乗務員は移さない
    assert_eq!(
        got,
        vec![
            (
                yamada,
                1,
                "approved".into(),
                "migrated".into(),
                Some("kiosk-2".into()),
                full.clone(),
                "device".into()
            ),
            (
                yamada,
                2,
                "approved".into(),
                "migrated".into(),
                Some("kiosk-1".into()),
                full.clone(),
                "base".into()
            ),
        ]
    );
    // 基の印は基の世代の印になる (抜いた後の記録は今の template)
    let trims = c
        .query(
            "SELECT g.generation, t.removed_indexes, t.trimmed_record FROM alc_api.vein_generation_trims t \
             JOIN alc_api.vein_record_generations g ON g.id = t.generation_id",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(trims.len(), 1);
    assert_eq!(
        (
            trims[0].get::<_, i32>(0),
            trims[0].get::<_, Vec<i32>>(1),
            trims[0].get::<_, String>(2)
        ),
        (2, vec![5], trimmed.clone())
    );
    // もう一度流しても増えない
    let again: i32 = c
        .query_one("SELECT alc_api.migrate_vein_record_generations()", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(again, 0);
    su.close().await;
    // 移した世代は repo が読める (配る世代は印のある世代)
    let repo = db.repo(APP_ROLE).await;
    let served = repo
        .inner
        .servable_generations(a, None, None)
        .await
        .unwrap();
    // 基 (印つき) と端末の記録は、登録した端末が違うので、どちらも端末ごとの材料に出る
    assert_eq!(served.len(), 2);
    assert!(served.iter().any(|g| g.served_record() == trimmed));
    repo.close().await;
    db.shutdown();
}

/// 撮影の印 bH / bL (Refs ippoan/alc-app-s3#352): 列に保存され、印の入った記録を受けるたびに送る判定になる
/// (同じ端末・同じ日の 2 件目以降も送る)。宛先が無いテナントは送らない。
#[tokio::test(flavor = "multi_thread")]
async fn capture_mark_decision_sends_for_every_marked_event() {
    use alc_vein::capture_mark_alert::Decision;
    use alc_vein::repo::NewMatchEvent;
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Mark A").await;
    let b = tenant(&mut prep.inner, "Mark B").await;
    prep.close().await;
    let su = db.superuser().await;
    // 宛先があるのは A だけ
    add_report_recipient(&su.inner, a).await;
    su.close().await;

    let event = |device: &str, at: &str, bh, bl| NewMatchEvent {
        device_id: device.into(),
        firmware: None,
        mode: "identify".into(),
        expected_employee_id: None,
        result: "IDENTIFIED".into(),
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
        bh,
        bl,
        captured_at: at.parse().unwrap(),
        page_url: None,
        screen: None,
        photo_url: None,
    };
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let send = Decision::Send {
        emails: vec!["r@example.com".into()],
    };
    // 同じ端末・同じ JST の日に印が 2 件あっても、どちらの後も送る判定
    for (at, bh, bl) in [
        ("2026-11-09T01:00:00Z", None, Some(3)),
        ("2026-11-09T14:59:00Z", Some(0), None),
    ] {
        r.insert_match_event(a, &event("kiosk-1", at, bh, bl))
            .await
            .unwrap();
        assert_eq!(r.capture_mark_decision(a).await.unwrap(), send);
    }
    // 宛先が無いテナントは送らない
    r.insert_match_event(b, &event("kiosk-1", "2026-11-09T01:00:00Z", Some(1), None))
        .await
        .unwrap();
    assert_eq!(r.capture_mark_decision(b).await.unwrap(), Decision::Quiet);
    repo.close().await;
    db.shutdown();
}

/// 顔認証 (alc-migrations 253、Refs ippoan/alc-app#975): 足した行が、不一致が続いたときの判定 (同じ端末・照合の不一致だけ。
/// 理由と一致度つき)・認証の一覧 (method = face と写真の URL)・日報の材料に出て、ほかのテナントの社員の ID は口が 422 で止め、
/// 90 日より古い行は定時の掃除で消える。
#[tokio::test(flavor = "multi_thread")]
async fn face_events_feed_the_alert_the_log_and_the_report_and_are_purged() {
    use alc_vein::mismatch_alert::{Decision, Hit, Source};
    use alc_vein::repo::NewFaceEvent;
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let a = tenant(&mut prep.inner, "Face A").await;
    let b = tenant(&mut prep.inner, "Face B").await;
    let yamada = employee(&mut prep.inner, a, "山田").await;
    let stranger = employee(&mut prep.inner, b, "他社").await;
    prep.close().await;
    let su = db.superuser().await;
    add_report_recipient(&su.inner, a).await;
    su.close().await;

    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    let t0: chrono::DateTime<chrono::Utc> = "2026-12-12T01:00:00Z".parse().unwrap();
    let min = chrono::Duration::minutes;
    let face = |device: Option<&str>,
                employee: Option<Uuid>,
                kind: &str,
                result: &str,
                reason: Option<&str>,
                similarity: Option<f32>,
                at| NewFaceEvent {
        device_id: device.map(Into::into),
        employee_id: employee,
        kind: kind.into(),
        result: result.into(),
        reason: reason.map(Into::into),
        best_similarity: similarity,
        photo_url: Some("https://photos.example/face/1.jpg".into()),
        screen: Some("kiosk".into()),
        page_url: Some("/tenko".into()),
        captured_at: at,
    };
    let first = r
        .insert_face_event(
            a,
            &face(
                Some("kiosk-1"),
                Some(yamada),
                "auth",
                "nomatch",
                Some("low_similarity"),
                Some(0.412),
                t0,
            ),
        )
        .await
        .unwrap();
    // 通った回・別の端末・別のテナントの不一致は数えない
    for (t, device, result, at) in [
        (a, "kiosk-1", "match", 2),
        (a, "kiosk-2", "nomatch", 3),
        (b, "kiosk-1", "nomatch", 2),
    ] {
        r.insert_face_event(
            t,
            &face(Some(device), None, "auth", result, None, None, t0 + min(at)),
        )
        .await
        .unwrap();
    }
    let decide = |anchor| async move {
        r.mismatch_decision(a, Source::Face, "kiosk-1", anchor, chrono::Utc::now())
            .await
            .unwrap()
    };
    assert_eq!(decide(t0 + min(2)).await, Decision::Quiet);
    r.insert_face_event(
        a,
        &face(
            Some("kiosk-1"),
            None,
            "auth",
            "nomatch",
            Some("cancelled"),
            None,
            t0 + min(5),
        ),
    )
    .await
    .unwrap();
    r.insert_face_event(
        a,
        &face(
            None,
            Some(yamada),
            "enroll",
            "failure",
            Some("no_face"),
            None,
            t0 + min(6),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        decide(t0 + min(5)).await,
        Decision::Send {
            hits: vec![
                Hit {
                    at: t0,
                    name: Some("山田".into()),
                    reason: Some("low_similarity".into()),
                    similarity: Some(41),
                },
                Hit {
                    at: t0 + min(5),
                    name: None,
                    reason: Some("cancelled".into()),
                    similarity: None,
                },
            ],
            emails: vec!["r@example.com".into()],
        }
    );

    // 認証の一覧: 顔の行は method = face、一致度と写真の URL つき (端末で絞れる)
    let (from, to) = (t0 - min(60), t0 + min(60));
    let log = r.list_auth_log(a, from, to, None, 100).await.unwrap();
    assert_eq!(log.len(), 5);
    assert!(log.iter().all(|e| e.method == "face"));
    let e = &log[0];
    // 行の id は face_auth_events.id (写真を引く口の鍵)
    assert_eq!(e.id, first);
    assert_eq!(
        (
            e.kind.as_str(),
            e.module_result.as_str(),
            e.employee_name.as_deref(),
            e.reason.as_deref(),
            e.best_similarity,
            e.photo_url.as_deref(),
            e.screen.as_deref(),
            e.page_url.as_deref()
        ),
        (
            "auth",
            "nomatch",
            Some("山田"),
            Some("low_similarity"),
            Some(0.412),
            Some("https://photos.example/face/1.jpg"),
            Some("kiosk"),
            Some("/tenko")
        )
    );
    let enroll = log.iter().find(|e| e.kind == "enroll").unwrap();
    assert_eq!(
        (enroll.device_id.as_deref(), enroll.module_result.as_str()),
        (None, "failure")
    );
    assert_eq!(
        r.list_auth_log(a, from, to, Some("kiosk-2".into()), 100)
            .await
            .unwrap()
            .len(),
        1
    );

    // 日報の材料: 前日の顔認証 (古い順。一致度は百分率)
    let facts = r.report_facts(a, from, to).await.unwrap();
    let got: Vec<(&str, &str, Option<&str>, Option<i32>, Option<&str>)> = facts
        .face_events
        .iter()
        .map(|f| {
            (
                f.kind.as_str(),
                f.result.as_str(),
                f.reason.as_deref(),
                f.similarity,
                f.name.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        got,
        vec![
            (
                "auth",
                "nomatch",
                Some("low_similarity"),
                Some(41),
                Some("山田")
            ),
            ("auth", "match", None, None, None),
            ("auth", "nomatch", None, None, None),
            ("auth", "nomatch", Some("cancelled"), None, None),
            ("enroll", "failure", Some("no_face"), None, Some("山田")),
        ]
    );
    assert_eq!(facts.face_events[0].device_id.as_deref(), Some("kiosk-1"));
    assert_eq!(facts.face_events[0].employee_id, Some(yamada));

    // 口: ほかのテナントの社員の ID は 422、そのテナントの社員なら 201
    let body = |employee: Uuid| json!({ "kind": "auth", "result": "nomatch", "employee_id": employee, "captured_at": t0 });
    let (status, v) = send_post(r, a, Some("kiosk-1"), "/vein/face-events", body(stranger)).await;
    assert_eq!(
        (status, &v["error"]),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            &json!("employee_not_found")
        )
    );
    let (status, v) = send_post(r, a, Some("kiosk-1"), "/vein/face-events", body(yamada)).await;
    assert_eq!(status, StatusCode::CREATED, "{v}");

    // 掃除: 何も古くなければ 0。1 行を 91 日前にすると、その行だけが消える
    assert_eq!(r.purge_match_events().await.unwrap(), 0);
    repo.close().await;
    let su = db.superuser().await;
    let n = su
        .inner
        .execute(
            "UPDATE alc_api.face_auth_events SET created_at = now() - interval '91 days' WHERE id = $1",
            &[&first],
        )
        .await
        .unwrap();
    assert_eq!(n, 1);
    su.close().await;
    let repo = db.repo(APP_ROLE).await;
    assert_eq!(repo.inner.purge_match_events().await.unwrap(), 1);
    repo.close().await;
}
