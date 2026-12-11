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

use std::sync::Arc;

use alc_core_wasm::{AuthUser, DbError, TenantId};
use alc_vein::auth_shots::{Candidate, Judgment, NewAuthShot};
use alc_vein::matcher::{self, synth};
use alc_vein::pg::PgVeinTemplates;
use alc_vein::repo::{NewSyncReport, VeinTemplatesRepository, FORMAT_CHARA, FORMAT_MODULE};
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
    let counted = r.registration_count(a, yamada, FORMAT_CHARA).await;
    assert_eq!(counted.unwrap(), (1, true));
    let counted = r.registration_count(a, tanaka, FORMAT_CHARA).await;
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
    assert_eq!(
        r.registration_count(a, yamada, FORMAT_CHARA).await.unwrap(),
        (1, true)
    );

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
        r.registration_count(a, suzuki, FORMAT_MODULE)
            .await
            .unwrap(),
        (1, true)
    );
    assert_eq!(
        r.registration_count(a, yamada, FORMAT_MODULE)
            .await
            .unwrap(),
        (1, false)
    );
    assert_eq!(
        r.registration_count(a, suzuki, FORMAT_CHARA).await.unwrap(),
        (1, false)
    );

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

    // module の山田への登録し直しは module に変わり、承認待ちに戻って chara の一覧から外れる
    let (status, _) = put_module(yamada, rec).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list(r, a).await["templates"], json!([]));
    assert_eq!(identify(r, a, 71).await, json!({ "employee_id": null }));
    // ヘッダ無しの登録し直しは端末を NULL に戻す。承認済みの記録が在る乗務員が端末で登録し直しても、乗務員の記録は
    // 上書きせず承認済みのまま (その端末の記録として預かる。migration 210)
    let (status, put) = put_module(suzuki, rec).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    assert_eq!(
        approve(r, a, suzuki, &put["updated_at"]).await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        module_list().await["templates"][0]["registered_device_id"],
        Value::Null
    );
    let (status, put) = send_with_device(r, a, "kiosk-2", &uri, json!({ "record": rec })).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    assert_eq!(put["device_record"], true, "{put}");
    assert_eq!(
        module_list().await["templates"][0]["registered_device_id"],
        Value::Null
    );
    // chara で登録し直すと chara に戻る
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

/// テナントの `vein_device_records` の行数 (乗務員 `employee_id` の分)。
async fn device_record_count(db: &mut PgClient, tenant_id: Uuid, employee_id: Uuid) -> i64 {
    db.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let row = tx
                .query_typed_one(
                    "SELECT count(*) FROM vein_device_records WHERE tenant_id = $1 AND employee_id = $2",
                    &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
                )
                .await?;
            Ok(row.get::<_, i64>(0))
        })
    })
    .await
    .unwrap()
}

/// 端末ごとの記録 (`vein_device_records`、alc-migrations 196): 承認済みの module の行が在る乗務員にだけ足せて
/// (同じ端末は差し替え)、`X-Device-Id` つきの一覧がその端末向けに (混ぜずに) 選ばれ、テナントを越えず、消すと一緒に消える。
#[tokio::test(flavor = "multi_thread")]
async fn device_records_are_served_per_device_without_mixing_and_follow_the_base_row() {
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
    let list_from = |device: Option<&'static str>| async move {
        let (status, v) = match device {
            Some(d) => send_from(r, a, d, "GET", "/vein/module-templates", None).await,
            None => send(r, a, "GET", "/vein/module-templates", None).await,
        };
        assert_eq!(status, StatusCode::OK, "{v}");
        v["templates"].as_array().unwrap().clone()
    };

    // 山田: kiosk-1 で登録した module (承認済み)。鈴木: 承認待ちの module。佐藤: chara (承認済み)
    let uri = format!("/vein/templates/{yamada}/module");
    let (status, put) = send_with_device(r, a, "kiosk-1", &uri, json!({ "record": base })).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    assert_eq!(
        approve(r, a, yamada, &put["updated_at"]).await.0,
        StatusCode::NO_CONTENT
    );
    let uri = format!("/vein/templates/{suzuki}/module");
    let (status, _) = send_with_device(r, a, "kiosk-1", &uri, json!({ "record": base })).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(put_approved(r, a, sato, 7).await.0, StatusCode::OK);

    // 承認済みの module の行が無い乗務員 (承認待ち・chara・居ない人・別テナント) には足せない
    for id in [suzuki, sato, Uuid::new_v4()] {
        let (status, v) = put_device("kiosk-2", id, rec2.clone()).await;
        assert_eq!(status, StatusCode::CONFLICT, "{v}");
        assert_eq!(v["error"], "no_approved_module_record");
    }
    let uri = format!("/vein/templates/{yamada}/module/devices");
    let body = Some(json!({ "record": rec2 }));
    let (status, v) = send_from(r, b, "kiosk-2", "PUT", &uri, body).await;
    assert_eq!(status, StatusCode::CONFLICT, "{v}");

    // 端末ごとの記録が無い間は元の行のまま (composed = false)
    let before = list_from(Some("kiosk-1")).await;
    assert_eq!(before.len(), 1);
    assert_eq!(before[0]["composed"], false);
    assert_eq!(before[0]["record"], base);

    // 足す。承認には触らない。同じ端末は差し替え (updated_at が進む)
    let (status, first) = put_device("kiosk-2", yamada, rec2.clone()).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["employee_id"], yamada.to_string());
    let (status, second) = put_device("kiosk-2", yamada, rec2b.clone()).await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_ne!(first["updated_at"], second["updated_at"]);
    assert_eq!(
        r.list_device_records(a).await.unwrap().len(),
        1,
        "同じ端末は 1 行"
    );
    assert_eq!(approved(r, a).await.as_array().unwrap().len(), 2);

    // ヘッダ無し (管理者) は元の行のまま。kiosk-1 は元の行 (自分の記録)、kiosk-2 は自分の端末ごとの記録。混ぜない
    let plain = list_from(None).await;
    assert_eq!(plain[0]["composed"], false);
    assert_eq!(plain[0]["record"], base);
    let from1 = list_from(Some("kiosk-1")).await;
    assert_eq!(from1[0]["composed"], false);
    assert_eq!(from1[0]["source"], "own");
    assert_eq!(from1[0]["record"], base);
    assert_eq!(from1[0]["registered_device_id"], "kiosk-1");
    let from2 = list_from(Some("kiosk-2")).await;
    assert_eq!(from2[0]["composed"], false);
    assert_eq!(from2[0]["source"], "own");
    assert_eq!(from2[0]["record"], rec2b);
    assert_eq!(from2[0]["updated_at"], second["updated_at"]);
    // 自分の記録が無い端末には、基より新しい他の端末の記録 (引き継ぎ)
    let from9 = list_from(Some("kiosk-9")).await;
    assert_eq!(from9[0]["source"], "other");
    assert_eq!(from9[0]["source_device_id"], "kiosk-2");
    assert_eq!(from9[0]["record"], rec2b);
    // 古いアプリの pick は読んで捨てる
    let (status, with_pick) = send_from(
        r,
        a,
        "kiosk-9",
        "GET",
        "/vein/module-templates?pick=own",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{with_pick}");
    assert_eq!(with_pick["templates"][0], from9[0]);

    // 3 台目を足すと、自分の記録が無い端末の引き継ぎ元は最新の kiosk-3 になる。自分の記録がある端末は変わらない
    assert_eq!(
        put_device("kiosk-3", yamada, rec3.clone()).await.0,
        StatusCode::OK
    );
    assert_eq!(list_from(Some("kiosk-1")).await[0]["record"], base);
    assert_eq!(list_from(Some("kiosk-2")).await[0]["record"], rec2b);
    let from9 = list_from(Some("kiosk-9")).await;
    assert_eq!(from9[0]["record"], rec3);
    assert_eq!(from9[0]["source_device_id"], "kiosk-3");

    // 入れ替え (rotate): 承認済みの module の行が無い乗務員・別テナントには入れ替えず、履歴も足さない
    for (t, id) in [(a, suzuki), (a, sato), (b, yamada)] {
        assert_eq!(
            r.replace_device_record(t, id, "kiosk-3", &rec3, &rec2)
                .await
                .unwrap(),
            None
        );
    }
    // 入れ替えると、入れ替える前に配っていた記録を履歴 (previous) に 1 行残す
    let replaced = r
        .replace_device_record(a, yamada, "kiosk-3", &rec3, &rec2)
        .await
        .unwrap()
        .unwrap();
    let kiosk3 = r.list_device_records(a).await.unwrap();
    let kiosk3 = kiosk3.iter().find(|d| d.device_id == "kiosk-3").unwrap();
    assert_eq!((&kiosk3.record, kiosk3.updated_at), (&rec2, replaced));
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
    assert_eq!(r.list_device_records(b).await.unwrap(), vec![]);
    // 元の行が承認待ちに戻る (端末の鍵の無い登録し直し) と一覧から外れる (端末ごとの記録は残る)
    let uri = format!("/vein/templates/{yamada}/module");
    let (status, put) = send(r, a, "PUT", &uri, Some(json!({ "record": base }))).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    assert_eq!(list_from(Some("kiosk-1")).await, Vec::<Value>::new());
    assert_eq!(r.list_device_records(a).await.unwrap(), vec![]);
    assert_eq!(
        approve(r, a, yamada, &put["updated_at"]).await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(r.list_device_records(a).await.unwrap().len(), 2);

    // 削除は端末ごとの記録も一緒に消す
    repo.close().await;
    let mut chk = db.client(APP_ROLE).await;
    assert_eq!(device_record_count(&mut chk.inner, a, yamada).await, 2);
    chk.close().await;
    let repo = db.repo(APP_ROLE).await;
    assert_eq!(
        delete_as_admin(&repo.inner, a, yamada).await.0,
        StatusCode::NO_CONTENT
    );
    repo.close().await;
    let mut chk = db.client(APP_ROLE).await;
    assert_eq!(device_record_count(&mut chk.inner, a, yamada).await, 0);
    // 入れ替えの履歴は削除しても残る (追記だけ。alc-migrations 230)。別テナントからは見えない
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
        row("previous", &rec3),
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

/// module の記録を端末の鍵で登録する (承認待ちのまま)。`updated_at` を返す。
async fn put_module_record(repo: &Arc<PgVeinTemplates>, tenant_id: Uuid, id: Uuid) -> Value {
    let uri = format!("/vein/templates/{id}/module");
    let body = json!({ "record": "AAECAw==" });
    let (status, v) = send(repo, tenant_id, "PUT", &uri, Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    v["updated_at"].clone()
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

/// 行の `(approved_by, approved_by_employee_id)`。
async fn approver_columns(
    db: &mut PgClient,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> (Option<Uuid>, Option<Uuid>) {
    db.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let row = tx
                .query_typed_one(
                    "SELECT approved_by, approved_by_employee_id FROM vein_templates WHERE tenant_id = $1 AND employee_id = $2",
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
/// `approved_by` が NULL で `approved_by_employee_id` に承認者が入ること・登録し直しで承認待ちに戻ること。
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
        let at = put_module_record(r, t, id).await;
        assert_eq!(approve(r, t, id, &at).await.0, StatusCode::NO_CONTENT);
    }
    let waiting_at = put_module_record(r, a, waiting).await;
    let target_at = put_module_record(r, a, target).await;
    // chara の承認待ちは module の一覧に載らない
    assert_eq!(put_template(r, a, chara, 5).await.0, StatusCode::OK);

    // 承認待ちの一覧は module だけ・古い順・記録の中身は無い・別テナントは出ない
    assert_eq!(
        pending_modules(r, a).await,
        vec![
            json!({ "employee_id": waiting, "name": "待ち", "updated_at": waiting_at, "registered_device_id": null }),
            json!({ "employee_id": target, "name": "山田", "updated_at": target_at, "registered_device_id": null }),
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

    // approved_by は NULL・approved_by_employee_id は承認者。削除済みの乗務員は承認待ちの一覧から外れる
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

    // 登録し直すと承認待ちに戻り、approved_by_employee_id も NULL に戻る
    put_module_record(r, a, target).await;
    assert_eq!(pending_modules(r, a).await.len(), 1);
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
    assert!(r.approve(t, yamada, admin_id(), at, None).await.unwrap());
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
    assert!(denied(
        r.registration_count(t, yamada, FORMAT_CHARA)
            .await
            .unwrap_err()
    ));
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
    let denied_approve = r
        .approve(t, yamada, admin_id(), chrono::Utc::now(), None)
        .await;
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
        repo.registration_count(t, t, FORMAT_CHARA).await,
        Err(DbError::Other(_))
    ));
    assert!(matches!(
        repo.update_learned(t, t, "x", chrono::Utc::now()).await,
        Err(DbError::Other(_))
    ));
    assert!(matches!(repo.delete(t, t).await, Err(DbError::Other(_))));
    let by_approval = repo.list_by_approval(t, true).await;
    assert!(matches!(by_approval, Err(DbError::Other(_))));
    let approved = repo.approve(t, t, t, chrono::Utc::now(), None).await;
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

/// `vein_device_records` の承認の列 `(承認済みか, auto_approved, approved_by_employee_id)` (migration 210)。
async fn device_approval_columns(
    db: &mut PgClient,
    tenant_id: Uuid,
    employee_id: Uuid,
    device: &str,
) -> (bool, bool, Option<Uuid>) {
    let device = device.to_owned();
    db.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let row = tx
                .query_typed_one(
                    "SELECT approved_at IS NOT NULL, auto_approved, approved_by_employee_id FROM vein_device_records WHERE tenant_id = $1 AND employee_id = $2 AND device_id = $3",
                    &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID), (&device, Type::TEXT)],
                )
                .await?;
            Ok((row.get(0), row.get(1), row.get(2)))
        })
    })
    .await
    .unwrap()
}

/// 端末ごとの承認 (Refs ippoan/alc-app-s3#352、migration 210): 承認済みの記録が在る乗務員が別の端末で登録すると、
/// 乗務員の記録は承認済みのまま、その端末の記録として預かる。4 件以上合えば自動承認、合わなければその端末だけ
/// 承認待ち (一覧に端末つきで出て、その端末へは承認済みの記録を配り、運行管理者が端末を指して承認する)。履歴も残る。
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

    // 同じ指の 6 件 → 自動承認。乗務員の記録は承認済みのまま
    let same = matcher::enroll_template(&vec![synth::chara(7); 6]).unwrap();
    let (status, v) = send_with_device(r, a, "bp-1", &uri, json!({ "record": same })).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (
            v["device_record"].clone(),
            v["approved"].clone(),
            v["auto_approved"].clone()
        ),
        (json!(true), json!(true), json!(true))
    );
    assert_eq!(v["matched"], 6);
    assert!(pending_modules(r, a).await.is_empty());
    // 自動で承認された行が、預かった時刻と承認の時刻つきで点検の一覧に出る (since より前・件数の上限 0・別テナントには出ない)
    let epoch = chrono::DateTime::<chrono::Utc>::UNIX_EPOCH;
    let auto = r.list_device_records_since(a, epoch, 10).await.unwrap();
    assert_eq!(auto.len(), 1);
    assert_eq!(
        (
            auto[0].employee_id,
            auto[0].device_id.as_str(),
            &auto[0].record,
            auto[0].status()
        ),
        (yamada, "bp-1", &same, "auto_approved")
    );
    assert_eq!(auto[0].approved_at, Some(auto[0].updated_at));
    let later = auto[0].updated_at + chrono::Duration::seconds(1);
    for (tenant, since, limit) in [(a, later, 10), (a, epoch, 0), (manager, epoch, 10)] {
        let rows = r
            .list_device_records_since(tenant, since, limit)
            .await
            .unwrap();
        assert_eq!(rows, vec![]);
    }

    // 3 件しか合わない → その端末だけ承認待ち
    let other = matcher::enroll_template(&[7, 7, 7, 8, 9, 10].map(synth::chara)).unwrap();
    let (status, v) = send_with_device(r, a, "seat-1", &uri, json!({ "record": other })).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(
        (v["approved"].clone(), v["matched"].clone()),
        (json!(false), json!(3))
    );
    let waiting = pending_modules(r, a).await;
    assert_eq!(waiting.len(), 1, "{waiting:?}");
    assert_eq!(waiting[0]["employee_id"], yamada.to_string());
    assert_eq!(waiting[0]["device_id"], "seat-1");
    // 承認待ちの行も点検の一覧に出る (承認の時刻は無い。預かった時刻の順で bp-1 の後)。件数の上限も効く
    let listed = r.list_device_records_since(a, epoch, 10).await.unwrap();
    let states: Vec<_> = listed
        .iter()
        .map(|d| (d.device_id.as_str(), d.status(), d.approved_at.is_some()))
        .collect();
    assert_eq!(
        states,
        vec![
            ("bp-1", "auto_approved", true),
            ("seat-1", "pending", false)
        ]
    );
    assert_eq!(listed[1].record, other);
    let seat_registered_at = listed[1].updated_at;
    let first = r.list_device_records_since(a, epoch, 1).await.unwrap();
    assert_eq!(first, listed[..1]);
    // since は預かった時刻で絞る (承認待ちの行もその時刻で拾える)
    let from_seat = r
        .list_device_records_since(a, seat_registered_at, 10)
        .await
        .unwrap();
    assert_eq!(from_seat, listed[1..]);
    // その端末へは承認済みの記録 (乗務員の記録) を配り、自動承認の端末へはその端末の記録を配る
    let served = |device: &'static str| async move {
        let (status, v) = send_from(r, a, device, "GET", "/vein/module-templates", None).await;
        assert_eq!(status, StatusCode::OK, "{v}");
        v["templates"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["employee_id"] == yamada.to_string())
            .unwrap()["record"]
            .clone()
    };
    // seat-1 の記録は承認待ちなので配らず、承認済みのうち最新 (bp-1 の自動承認の記録) を配る
    assert_eq!(served("seat-1").await, json!(same));
    assert_eq!(served("bp-1").await, json!(same));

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
    assert_eq!(served("seat-1").await, json!(other));
    // 運行管理者が承認した行は manual。承認しても預かった時刻は動かない (一覧の位置が変わらない)
    let listed = r.list_device_records_since(a, epoch, 10).await.unwrap();
    assert_eq!(
        (
            listed[1].device_id.as_str(),
            listed[1].status(),
            listed[1].updated_at
        ),
        ("seat-1", "manual", seat_registered_at)
    );
    assert!(listed[1].approved_at.is_some());

    // 管理者のログインでも端末を指して承認できる (席の運行管理者が承認できない人の分)。承認済みの端末は 409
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
        device_approval_columns(&mut prep.inner, a, yamada, "bp-1").await,
        (true, true, None)
    );
    assert_eq!(
        device_approval_columns(&mut prep.inner, a, yamada, "seat-1").await,
        (true, false, Some(manager))
    );
    // 管理者が承認した行は承認者を残さない (manual)
    assert_eq!(
        device_approval_columns(&mut prep.inner, a, yamada, "seat-2").await,
        (true, false, None)
    );
    // 端末での登録も履歴に端末つきで残る (乗務員の記録の登録 2 件 + 端末の登録 3 件)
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
    for (emp, tpl, approved, at) in [
        (suzuki, near.clone(), true, before),
        (yamada, template3(5), true, before),
        // 前日に初回の登録 (承認待ち)
        (sato, near.clone(), false, inside),
        // 削除済みの乗務員は載せない
        (gone, near.clone(), false, inside),
    ] {
        let approved_at = if approved { "now()" } else { "NULL" };
        c.execute(
            &format!(
                "INSERT INTO alc_api.vein_templates (tenant_id, employee_id, template, template_format, approved_at, updated_at) \
                 VALUES ($1, $2, $3, 'module', {approved_at}, '{at}')"
            ),
            &[&a, &emp, &tpl],
        )
        .await
        .unwrap();
    }
    // yamada の端末ごとの記録 (前日)。窓の外の古い端末の記録は載せない
    for (device, at) in [("kiosk-2", inside), ("kiosk-old", before)] {
        c.execute(
            &format!(
                "INSERT INTO alc_api.vein_device_records (tenant_id, employee_id, device_id, record, approved_at, updated_at) \
                 VALUES ($1, $2, '{device}', $3, now(), '{at}')"
            ),
            &[&a, &yamada, &near],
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
    // 窓の中の登録: 佐藤の初回 (承認待ち) と、山田の端末ごとの記録 (古い端末と削除済みは入らない)
    let got: Vec<(&str, bool)> = facts
        .enrolled
        .iter()
        .map(|e: &Enrolled| (e.name.as_str(), e.per_device))
        .collect();
    assert_eq!(got.len(), 2, "{got:?}");
    assert!(got.contains(&("佐藤", false)) && got.contains(&("山田", true)));
    // 見比べる相手は承認済みだけ (佐藤の承認待ちと、削除済みは入らない)
    let mut others: Vec<&str> = facts.others.iter().map(|o| o.name.as_str()).collect();
    others.sort();
    assert_eq!(others, vec!["山田", "鈴木"]);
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
    assert_eq!(analysis.compared, 2);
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

/// 重複の直後に撮った 1 本 (`vein_enroll_collision_notices.enrolling_capture`) と、本を抜いた記録
/// (`vein_record_trims`。どちらも alc-migrations 224。Refs ippoan/alc-app#745): 撮った 1 本は通知の行があるときに入り、
/// 間引きの回も差し替え、その端末の行を先に読む。本を抜いた記録は生きている社員にだけ入り、効いている行は
/// (乗務員, 端末) に 1 つ。元に戻すと読まれず、テナントを越えない。
#[tokio::test(flavor = "multi_thread")]
async fn enrolling_captures_and_record_trims() {
    use alc_vein::repo::CollisionNotice;
    use alc_vein::report::REPORT_GROUP;
    let db = Embedded::start().await;
    let mut prep = db.client(APP_ROLE).await;
    let t = tenant(&mut prep.inner, "Trim A").await;
    let other = tenant(&mut prep.inner, "Trim B").await;
    let yamada = employee(&mut prep.inner, t, "山田").await;
    let suzuki = employee(&mut prep.inner, t, "鈴木").await;
    let gone = employee(&mut prep.inner, t, "退職").await;
    soft_delete_employee(&mut prep.inner, t, gone).await;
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

    // 本を抜いた記録: 生きている社員だけ
    assert_eq!(
        r.create_record_trim(t, gone, "kiosk-1", &[0], "AAEC", admin_id())
            .await
            .unwrap(),
        None
    );
    let first = r
        .create_record_trim(t, suzuki, "kiosk-1", &[0, 2], "AAEC", admin_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            first.employee_id,
            first.device_id.as_str(),
            first.removed_indexes.clone(),
            first.trimmed_record.as_str(),
            first.created_by_user_id
        ),
        (suzuki, "kiosk-1", vec![0, 2], "AAEC", Some(admin_id()))
    );
    // 同じ (乗務員, 端末) は前の行を元に戻して新しい行 (効いているのは 1 つ)
    let second = r
        .create_record_trim(t, suzuki, "kiosk-1", &[1], "AAED", admin_id())
        .await
        .unwrap()
        .unwrap();
    assert_ne!(second.id, first.id);
    let third = r
        .create_record_trim(t, yamada, "kiosk-1", &[3], "AAEE", admin_id())
        .await
        .unwrap()
        .unwrap();
    let fourth = r
        .create_record_trim(t, suzuki, "kiosk-2", &[0], "AAEF", admin_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        r.record_trims_on_device(t, "kiosk-1").await.unwrap(),
        vec![second.clone(), third.clone()]
    );
    // テナント全体 (端末をまたいで古い順。記録つき。別のテナントからは見えない)
    assert_eq!(
        r.record_trims_of_tenant(t).await.unwrap(),
        vec![second.clone(), third.clone(), fourth.clone()]
    );
    assert!(r.record_trims_of_tenant(other).await.unwrap().is_empty());
    let list = r.list_record_trims(t).await.unwrap();
    let ids: Vec<Uuid> = list.iter().map(|x| x.id).collect();
    assert_eq!(ids, vec![fourth.id, third.id, second.id]);
    assert_eq!(
        (
            list[2].employee_id,
            list[2].name.as_str(),
            list[2].device_id.as_str(),
            list[2].removed_indexes.clone(),
            list[2].created_at,
            list[2].created_by_user_id
        ),
        (
            suzuki,
            "鈴木",
            "kiosk-1",
            vec![1],
            second.created_at,
            Some(admin_id())
        )
    );
    // 別のテナントからは見えず、戻せない
    assert!(r.list_record_trims(other).await.unwrap().is_empty());
    assert!(r
        .record_trims_on_device(other, "kiosk-1")
        .await
        .unwrap()
        .is_empty());
    assert!(!r.revert_record_trim(other, second.id).await.unwrap());
    // 元に戻す (2 回目と、置き換えられた行は 0 行)
    assert!(r.revert_record_trim(t, second.id).await.unwrap());
    assert!(!r.revert_record_trim(t, second.id).await.unwrap());
    assert!(!r.revert_record_trim(t, first.id).await.unwrap());
    assert_eq!(
        r.record_trims_on_device(t, "kiosk-1").await.unwrap(),
        vec![third.clone()]
    );
    // その端末で登録し直した (その端末の分だけ。無ければ何もしない)
    r.revert_active_record_trim(t, suzuki, "kiosk-2")
        .await
        .unwrap();
    r.revert_active_record_trim(t, suzuki, "kiosk-9")
        .await
        .unwrap();
    assert!(r
        .record_trims_on_device(t, "kiosk-2")
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        r.list_record_trims(t)
            .await
            .unwrap()
            .iter()
            .map(|x| x.id)
            .collect::<Vec<_>>(),
        vec![third.id]
    );
    repo.close().await;

    // 後から削除された人の分は読まない
    let mut prep = db.client(APP_ROLE).await;
    soft_delete_employee(&mut prep.inner, t, yamada).await;
    prep.close().await;
    let repo = db.repo(APP_ROLE).await;
    assert!(repo
        .inner
        .record_trims_on_device(t, "kiosk-1")
        .await
        .unwrap()
        .is_empty());
    assert!(repo.inner.list_record_trims(t).await.unwrap().is_empty());
    // 戻した行 (second) と削除された人 (yamada) の行は読まない
    assert!(repo
        .inner
        .record_trims_of_tenant(t)
        .await
        .unwrap()
        .iter()
        .all(|x| x.employee_id != yamada && x.id != second.id));
    repo.close().await;
}

/// 基の記録から本を抜く (alc-migrations 240、Refs ippoan/alc-app#745): 基の記録を抜いた後の記録に書き換えて元を退避し、
/// 配信 (`GET /vein/module-templates`) は書き換え後を返し、抜き直しは元から組み直し、元に戻すと元の記録と跡の消去、
/// 登録し直すと跡と退避が消える。他のテナントからは触れず、端末 ID はコロン形で保存される。
#[tokio::test(flavor = "multi_thread")]
async fn base_trim_rewrites_the_base_and_keeps_the_original() {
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
    let served = || async {
        let (_, v) = send(r, a, "GET", "/vein/module-templates", None).await;
        v["templates"][0].clone()
    };
    let trim_uri = format!("/vein/templates/{yamada}/base-trim");
    let admin_post = |uri: String, body: Option<Value>| async move {
        send_as(r, a, Some("admin"), "POST", &uri, body).await
    };

    // 抜く: 基の記録が 4 本の記録になり、元は退避され、updated_at が進む
    let before = served().await;
    assert_eq!(before["record"], json!(original));
    let (status, v) =
        admin_post(trim_uri.clone(), Some(json!({ "removed_indexes": [5, 4] }))).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["removed_indexes"], json!([4, 5]));
    let after = served().await;
    assert_ne!(after["record"], before["record"]);
    assert_eq!(after["record"], json!(record_of(&[7, 7, 7, 7])));
    assert_ne!(after["updated_at"], before["updated_at"]);
    assert_eq!(after["updated_at"], v["updated_at"]);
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
    // 承認済みの一覧と候補に跡が出る (候補は退避した元の 6 本)
    let list = approved(r, a).await;
    assert_eq!(list[0]["base_trim"]["removed_indexes"], json!([4, 5]));
    assert_eq!(
        list[0]["base_trim"]["trimmed_by_user_id"],
        json!(admin_id())
    );
    let (_, c) = send_as(r, a, Some("admin"), "GET", &trim_uri, None).await;
    assert_eq!(c["templates"].as_array().unwrap().len(), 6);
    assert_eq!(c["base_trim"]["removed_indexes"], json!([4, 5]));

    // 抜き直す: 退避した元の 6 本から組み直す (4 本からの位置ではない)
    let (status, v) = admin_post(trim_uri.clone(), Some(json!({ "removed_indexes": [0] }))).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(served().await["record"], json!(record_of(&[7, 7, 7, 8, 8])));
    // 6 本から 3 本は上限超え。残りが 4 本未満になる抜き方も止める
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

    // 抜いた後に登録し直すと、跡と退避が消える (新しい記録が基になる)
    assert_eq!(
        admin_post(trim_uri.clone(), Some(json!({ "removed_indexes": [4] })))
            .await
            .0,
        StatusCode::OK
    );
    let fresh = record_of(&[9, 9, 9, 9, 9, 9]);
    let (status, put) = send(r, a, "PUT", &uri, Some(json!({ "record": fresh }))).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    repo.close().await;
    let su = db.superuser().await;
    let row = su
        .inner
        .query_one(
            "SELECT original_record IS NULL, base_trimmed_indexes IS NULL, base_trimmed_at IS NULL, \
             base_trimmed_by_user_id IS NULL FROM alc_api.vein_templates WHERE employee_id = $1",
            &[&yamada],
        )
        .await
        .unwrap();
    assert_eq!(
        (
            row.get::<_, bool>(0),
            row.get::<_, bool>(1),
            row.get::<_, bool>(2),
            row.get::<_, bool>(3)
        ),
        (true, true, true, true)
    );
    su.close().await;

    // 端末 ID のハイフン形 (alarm-<16 進>) は、コロン形で保存される
    let repo = db.repo(APP_ROLE).await;
    let r = &repo.inner;
    assert_eq!(
        approve(r, a, yamada, &put["updated_at"]).await.0,
        StatusCode::NO_CONTENT
    );
    let body =
        json!({ "employee_id": yamada, "device_id": "alarm-0123abcd", "remove_indexes": [0] });
    let (status, v) = send_as(
        r,
        a,
        Some("admin"),
        "POST",
        "/vein/record-trims",
        Some(body),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["device_id"], "alarm:0123abcd");
    let (_, v) = send_as(r, a, Some("admin"), "GET", "/vein/record-trims", None).await;
    assert_eq!(v["trims"][0]["device_id"], "alarm:0123abcd");
    repo.close().await;
    db.shutdown();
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
        captured_at: at.parse().unwrap(),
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
        captured_at: at,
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
            },
            Hit {
                at: t0 + min(5),
                name: None,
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
                    name: Some("山田".into())
                },
                Hit {
                    at: t0 + min(3),
                    name: Some("山田".into())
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
/// 乗務員ごとの本を抜いた記録 (`record_trims_of_employee`) は、その乗務員の効いている行だけを古い順に返す。
#[tokio::test(flavor = "multi_thread")]
async fn sync_reports_and_record_trims_of_employee() {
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

    // 乗務員ごとの本を抜いた記録: 効いている行だけ、他の乗務員・別のテナントは出ない
    let first = r
        .create_record_trim(t, yamada, "kiosk-1", &[0], "AAEB", admin_id())
        .await
        .unwrap()
        .unwrap();
    let replaced = r
        .create_record_trim(t, yamada, "kiosk-1", &[1], "AAEC", admin_id())
        .await
        .unwrap()
        .unwrap();
    let second = r
        .create_record_trim(t, yamada, "kiosk-2", &[2], "AAED", admin_id())
        .await
        .unwrap()
        .unwrap();
    r.create_record_trim(t, suzuki, "kiosk-1", &[3], "AAEE", admin_id())
        .await
        .unwrap()
        .unwrap();
    assert_ne!(first.id, replaced.id);
    assert_eq!(
        r.record_trims_of_employee(t, yamada).await.unwrap(),
        vec![replaced, second]
    );
    assert!(r
        .record_trims_of_employee(other, yamada)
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
