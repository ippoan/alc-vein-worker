# alc-vein-worker

指静脈 (vein) の口 (crates/alc-vein。登録・照合・一覧の 3 本と、管理者だけの削除・承認待ちの一覧・承認済みの一覧・承認の 4 本) を workers-rs + tokio-postgres で提供する Cloudflare Worker `alc-vein`。
rust-alc-api を Cloudflare Workers へ段階移行する最初の 1 本 (Refs ippoan/rust-alc-api#680 / ippoan/rust-alc-api#683 / ippoan/rust-alc-api#691) で、
backend (ippoan/rust-alc-api) の `workers/vein/` と `crates/alc-vein/` をこの repo へ分けた (Refs ippoan/rust-alc-api#721)。
口・照合・trait・SQL (`repo::sql`)・repo の実装 (`pg`) は alc-vein (`crates/alc-vein`) をそのまま使い、
この Worker が持つのは repo の計測とログの包み (`src/repo.rs`)・DB への経路 (`src/db.rs`)・staging の DB を抱える
Durable Object (`src/vein_db.rs`) と workers-rs への載せ方
(`src/lib.rs`) だけ。

## 配置

| 場所 | 中身 |
|---|---|
| 直下 (`Cargo.toml`・`wrangler.toml`・`src/`) | Worker 本体 (package `alc-vein-worker`、wasm32-unknown-unknown)。workspace の root で、`Cargo.lock` はここの 1 つだけ |
| `crates/alc-vein/` | route の crate (口・照合 `matcher`・trait・SQL の定数・repo の tokio-postgres 実装 `pg`)。接続は持たない (張るのは Worker とテスト。テストの DB は process の中で起こす組み込みの PostgreSQL — 下の「DB の検査」) |
| `container/` | staging の DB の image (postgres + PgBouncer)。SQL は ippoan/alc-migrations から取る (下の「migration の取り方」。同じ SQL を `crates/alc-vein` のテストも使う) |
| `scripts/` | 公開範囲の検査 (`check-exposure.sh` と陰性対照 `check-exposure-test.sh`)、`fetch-migrations.sh`、coverage の gate (`check_coverage_100.sh`、登録簿は直下の `coverage_100.toml`) |
| `tests/` | テナント漏れテスト・測定 (staging / ローカル / CI 向け) |
| `.github/workflows/` | `ci.yml` (検査) / `deploy.yml` (デプロイ) / `tag-release.yml` (本番用のタグ) |

## 依存の取り方

- **`alc-core-wasm`** は ippoan/alc-worker-kit (public) から引く (正本を ippoan/rust-alc-api から kit へ移した。Refs ippoan/rust-alc-api#736。
  中身は前に引いていた rust-alc-api 4f96141 のものと同じ)。**`alc-worker-db` と同じ kit の rev** で、直下の `Cargo.toml` の `[workspace.dependencies]` に
  **git 依存・rev 固定で 1 か所だけ**書き、Worker と `crates/alc-vein` は `workspace = true` で継承する。
  出どころが 2 つになると `TenantId` が別の型になり、**コンパイルは通るのに全リクエストが 500** になる
  (layer が入れる型と route が取り出す型が合わない)。確かめ方:

  ```bash
  cargo tree -i alc-core-wasm --target wasm32-unknown-unknown   # 出どころが 1 つだけ
  ```
- **`alc-worker-db`** (テナントの transaction の部品 `PgClient`・`TenantTx`・`TxOutput`) は ippoan/alc-worker-kit (public) に在る。
  `alc-core-wasm` と同じく、直下の `[workspace.dependencies]` に **git 依存・rev 固定で 1 か所だけ**書き (feature `chrono`。`alc-core-wasm` と同じ rev。同じ git URL の 2 つの rev を混ぜない)、
  Worker と `crates/alc-vein` は `workspace = true` で継承する (出どころが 2 つになると `PgClient` が別の型になる)。
- **`vein-match` / `vein-match-search`** は private repo ippoan/vein-match への git 依存 (tag 固定)。取得に GitHub の認証が要る:
  ローカルは `gh auth setup-git` 済みであること、CI は cargo を打つ job の checkout 直後に
  `ippoan/ci-workflows/.github/actions/private-git-auth` (GitHub App の token で git の URL を書き換える)。
  **cargo を打つ job を足すときはこの step も足す。**
  `ci.yml` は、依存を取り終えた直後 (`cargo fetch --locked` の後) に、その token を git 設定から外す — dev-dependency の
  `pglite-oxide` が数百 package を連れてくるので、以降の build script とテストに token を渡さないため。
  **守れる範囲はそこまで**: 外すのは git 設定の token だけで、取得済みの vein-match の checkout (`~/.cargo/git`) は build script から
  読めるまま。token の権限は vein-match の contents:read だけで、job の終わりに失効する。
- rev を上げる手順は `CLAUDE.md`。

## デプロイ

| きっかけ | 行き先 | workflow |
|---|---|---|
| pull_request | `wrangler deploy --dry-run` (本番と `--env staging`) だけ | `deploy.yml` |
| main への push (= PR のマージ) | staging (`alc-vein-staging`、`--tag staging-<短い SHA>`) | `deploy.yml` |
| タグ `v*` の push | **本番** (`alc-vein`、`--tag <タグ> --message <SHA>`) | `deploy.yml` |

本番のタグは Actions の **Tag Release** (`tag-release.yml`、workflow_dispatch) を手動で打つ。マージで自動のタグは付かない。
応答ヘッダー `x-worker-version` / `x-worker-tag` で、どの版が応えたか分かる。Cloudflare の token は org の secret を使う
(repo 単位の secret を作らない)。

## DB への経路 (`src/db.rs` の 1 か所で出し分ける)

上から順に見て、最初にあったものを使う。本番は **Hyperdrive** (Refs ippoan/rust-alc-api#723)。staging は通さない
(staging の DB は平文の PgBouncer で、Hyperdrive の接続先にできない)。transaction の部品と SQL の呼び方は staging と本番で
同じコードが動き、違うのは接続の段だけ。1・2 とローカルは間に **transaction mode のプーラー** (PgBouncer) が入り、3 は Hyperdrive が間に入る。
4 は接続文字列の host:port へ繋ぐだけで、宛先の形は接続文字列しだい (repo の RLS はトランザクション単位で、SQL は名前なしの文だけなので、どれでも動く作り)。

| 順 | env | 読むもの | 経路 |
|---|---|---|---|
| 1 | staging (`--env staging`、**一時**、ippoan/rust-alc-api#695) | Workers VPC の binding `VEIN_DB_VPC` (VPC Service 型、TCP) | Worker → 既存の Cloudflare Tunnel → 運用者の Linux 機の docker (`127.0.0.1:6432` にだけ bind。手元で動かす `container/` の image 内の PgBouncer) |
| 2 | staging (fallback、ippoan/rust-alc-api#691) | Durable Object の binding `VEIN_DB` | Worker → `VeinDb` へ TCP (`Stub::connect`) → Container の 6432 (PgBouncer、`container/`) へ中継。`VEIN_DB_VPC` を外して deploy するとこちらに戻る |
| 3 | 本番 (トップレベル) | Hyperdrive の binding `VEIN_HYPERDRIVE` (実行用ロールの設定。`wrangler.toml` の `[[hyperdrive]]`、トップレベルにだけ置く) | Worker → Hyperdrive → DB。接続・TLS・接続の使い回しは Hyperdrive が受け持つ (接続の部品は `alc_worker_db::hyperdrive::connect`) |
| 4 | ローカル | 文字列 `DATABASE_URL` (worker 自身の secret / `wrangler dev --var`) | 接続文字列の host:port へ STARTTLS。`sslmode=disable` + var `ALLOW_INSECURE_DB=1` のときだけ手元の PgBouncer へ平文 |

どれも無ければ 503 (`database_not_configured`)。`src/db.rs` は binding (`VEIN_DB_VPC` → `VEIN_DB` → `VEIN_HYPERDRIVE`) を接続文字列
(`DATABASE_URL`) より先に見る。`VEIN_DB_VPC` と `VEIN_DB` は
平文 (trust 認証) なので本番 (トップレベル) に置かないこと、`VEIN_HYPERDRIVE` (本番の DB へ届く) を `env.*` の下に置かないことを `scripts/check-exposure.sh` が検査する。
`ALLOW_INSECURE_DB` はローカル専用 (`wrangler dev --var` /
`.dev.vars`) で、読むのは 4 の段だけ。無ければ `sslmode=disable` でも TLS を強制する。wrangler.toml の vars に書かないことを
`scripts/check-exposure.sh` が検査する。

### Hyperdrive の設定 (本番の DB)

- **設定は実行用ロールのもの 1 つを複数の worker で共有する (worker ごとに作らない)。** `wrangler.toml` に書くのは設定の ID だけ
  (接続先・資格情報は設定の側に在り、repo に書かない)。query caching は無効。
- **資格情報の入れ直しは 2 か所**: GCP Secret Manager の secret `alc-app-database-url-rt` と、Hyperdrive の設定
  (`wrangler hyperdrive update <ID> --origin-password …` をオーナーの端末で。値を人にも LLM にも見せない)。
  設定の更新が反映された時点から効く (Worker の deploy は要らない)。
- **binding `VEIN_HYPERDRIVE` が在るのに使えないときは 500** (`internal_error`) で、4 の `DATABASE_URL` へは戻らない。
  4 へ落ちるのは binding が無いときだけ。ログに出るのは binding 名・段の label・`kind` だけ (宛先・接続文字列は出ない)。
- **DB の証明書の検証 (`verify-full`) は設定の側に在り、この repo と CI からは検査できない。** 設定は共有なので、後の
  `hyperdrive update` で戻っても repo は気づけない。確かめ方: `npx wrangler hyperdrive get <ID>` の `mtls.sslmode` が `verify-full`・
  `caching.disabled` が `true` (出力には接続先が含まれるので、貼るときはその 2 項目だけ)。
- worker 自身の secret `DATABASE_URL` (`wrangler secret put`) は、ローカル (`tests/run-local.sh`) 専用の経路として残る。
  ローカルの `wrangler dev` は **`--env local`** (binding を持たない env。deploy しない) で立てる — `--env` なしだと、トップレベルの
  `VEIN_HYPERDRIVE` の段に入ってローカルの接続文字列の段へ進まない。
  本番に残っている古い worker secret は、Hyperdrive への切り替えを確かめた後に消す。

## 到達面

- **本番の到達経路は auth-worker からの Service Binding だけ。** JWT を検証せず `X-Tenant-ID` を
  信頼するので、トップレベルは `workers_dev` / `preview_urls` を false にし、`route` / `routes` を持たない。
- **staging はテストから叩くため `workers_dev = true`**
  (URL は `wrangler deploy --env staging` の出力を見る)。**この workers.dev は Cloudflare Access で保護する前提**
  (アプリ名・ポリシー・service token は親タスク / 運用側が Access に設定する。repo には持たない)。
  Access を通らないリクエストは Worker に届かず、Access がログインへの 302 か 403 を返す。
  テストは service token を `CF-Access-Client-Id` / `CF-Access-Client-Secret` で付ける。
- `workers_dev = true` を許すのは `env.staging` だけ。`scripts/check-exposure.sh` が CI で毎回これを検査し、
  `scripts/check-exposure-test.sh` が陰性対照 (wrangler.toml を崩すと exit 1) を回す。
- **`VeinDb` の `connect` ハンドラは Worker の `Stub::connect` (DO binding `VEIN_DB`) からしか呼べない。**
  DO も Container も外部から直接届く口は無い (Container の 6432 は `getTcpPort()` 経由だけ)。
- **staging の手元 DB (ippoan/rust-alc-api#695) に届く口は VPC binding `VEIN_DB_VPC` だけ。** ホストの 6432 は `127.0.0.1` にだけ
  bind し、Tunnel の ingress / public hostname / CIDR route には出さない。VPC Service 型は宛先を 1 host:port に
  固定するので、Worker からホストの他のポートへは届かない (VPC Networks 型は Tunnel の先の網全体に届くので使わない)。

## RLS

**repo のメソッド 1 回 = 1 トランザクション。** `BEGIN` の中で
`set_config('app.current_tenant_id', $1, true)` を打つ (プーラーはトランザクション単位で
コネクションを使い回すので、session スコープの `set_current_tenant` は使えない)。
**repo の DB 操作はすべて、共通 crate `alc-worker-db` の `PgClient::tenant_tx` を通す** (順は `BEGIN` → 頭の文 `SET_TENANT` →
本文 → `COMMIT` で固定。テナントを設定しないトランザクションを作る口は無い)。その中で流せるのは `TenantTx` の
**型付きの名前なしの文** (`query_typed`・`query_typed_one`・`query_typed_opt`・`execute_typed`) だけ —
名前付き prepared statement は Hyperdrive 経由で接続が切れるので、型で塞いでいる (Refs ippoan/rust-alc-api#723)。
戻り値は印 `TxOutput` の付いた owned 型に限るので、`Row` をトランザクションの外へ返すとコンパイルが通らない。
実装は `crates/alc-vein/src/pg.rs` の 1 つ (SQL は `repo::sql` の定数、引数の型の並びはここだけ) で、Worker (`src/repo.rs`) は
それに計測とログを足すだけ、DB のテスト (`tests/sql_db.rs`) も同じ実装を使う。

## 接続ロールを返す口 `GET /internal/db-role` (Refs ippoan/auth-worker#605)

**目的**: この Worker の DB 接続がどのロールで繋がっているかを確かめる。vein が触る表には
FORCE ROW LEVEL SECURITY の無いものがあり、表の所有者で繋ぐと RLS が掛からない。実行用ロール
(`alc_api_rt`、非所有者) で繋いでいるかを、auth-worker の MCP tool (`verify_rls`) が Service Binding で
1 回呼んで確かめる。

- **引数なし。** path・query・header・body を読まない。同じ接続に `SELECT current_user` を 1 文流すだけ
  (書き込み・`SET`・トランザクションなし。テナントを取らないので `tenant_tx` は通さない。`alc-worker-db` の
  `PgClient::current_user` = 固定の文を `simple_query` で 1 回、prepared statement を作らない)
- **返す値** (200):

  ```json
  { "current_user": "alc_api_rt", "is_runtime_role": true }
  ```

  `is_runtime_role` は `current_user` が `alc_api_rt` と一致するか。接続文字列・ホスト・DB 名・版は返さない
- **失敗**: 問い合わせ (`SELECT current_user`) のエラーは 500 `{"error":"internal_error"}` で、DB のエラー文は
  応答にもログにも出さない (ログは固定の 1 行だけ)。**接続の失敗はこの口より手前**で、ほかの口と同じく
  `fetch` が扱う — 応答は 500 `{"error":"internal_error"}` か 503 `{"error":"database_not_configured"}`、
  原因は今までどおり `fetch` が Workers のログに出す
- **`/api` の外・tenant ヘッダーの layer の外に置く** (`src/lib.rs` の `router` で素にだけ merge する)。
  auth-worker の proxy がブラウザ・端末から vein に転送するのは `/api/vein` で始まる path だけなので、
  `/internal/db-role` には proxy からは届かず、auth-worker のコードが binding で直接呼んだときだけ届く。
  `/api/internal/db-role` に route は無く、ほかの未定義の path と同じ扱い (tenant ヘッダー無しは 401、
  有りは 404)。**path を `/api/…` や `/vein/…` に変えないこと**
- `router` では **この口の Router を alc-vein の Router より先に merge する** (axum の `merge` は fallback を
  後から merge した側で置き換える。後に置くと、未定義の path の fallback から tenant の layer が外れる)
- staging は workers.dev が Access 配下で開いているので、Access を通る者はこの口を呼べる
  (返るのは staging の設定に直書きのロール名だけ)

## staging の DB (手元の docker + Workers VPC、一時、ippoan/rust-alc-api#695)

Container 経路は止まった後の cold start (約 3.5 秒)・置き場所が `APAC` までしか絞れない (往復 60〜140ms)・
起動のたびの migration が重いので、**一時的に** staging の DB を運用者の Linux 機の docker に置く。
staging は Hyperdrive を通さない (本番だけ。ippoan/rust-alc-api#680 / #723)。

- DB は `container/` の image をそのまま使う (build context は repo の直下)。systemd --user の unit が
  `docker rm -f` → `docker run --rm -p 127.0.0.1:6432:6432` で毎回作り直す (start.sh は既存の PGDATA があると
  落ちるので restart policy・volume は使わない)。**ポートは必ず `127.0.0.1` に bind する** (PgBouncer は
  trust 認証で、届けば全テナントを読める)
- **image は手で build しない。** systemd --user の timer `vein-db-695-sync.timer` (10 分ごと) が
  `scripts/staging-db-sync.sh` を呼び、main の `container/` (`ALC_MIGRATIONS_REV` を含む) と `tests/seed.sql` から作った鍵を
  image の label `org.ippoan.vein-db.inputs` と比べ、違えば main の中身で fetch-migrations → `docker build` → restart する
  (Refs ippoan/ci-dashboard#520)。**`ALC_MIGRATIONS_REV` を上げた PR を merge すれば、最長 10 分 + 起動の時間で追従する。**
  restart で DB は空から作り直され、この DB を共有する staging の worker (vein / lineworks / trouble / measurements 等) の
  データも消えるので、入力が変わらない限り作り直さない。build が落ちたら restart せず前の image のまま動かす。
  unit 3 つ (`container/systemd/`) の置き方と見方:

  ```bash
  bash scripts/staging-db-sync.sh --install   # script を ~/.local/libexec に、unit を ~/.config/systemd/user に置き timer を有効にする
  bash scripts/staging-db-sync.sh --check     # 追従済みなら exit 0、ずれていれば exit 10
  journalctl --user -u vein-db-695-sync -n 20 # 直近の同期
  ```

  script や unit を変えたら `--install` をし直す (timer が呼ぶのは `~/.local/libexec` の写し)
- 起動のたびに、テナント漏れテストの種 (leak-a / leak-b) と、CI の dev token (auth-worker の `POST /api/ci/staging-token`) の
  会社 `11111111-…` と利用者 `22222222-…` を入れる (`container/start.sh`。値は auth-worker の `CI_TOKEN_*` と揃える)
- Worker からの到達口は **VPC Service (TCP 型、宛先 = そのホストの `127.0.0.1:6432` だけ)** の binding だけ。
  既存の Tunnel の ingress・public hostname・CIDR route には出さない (VPC Service は ingress 不要)。
  宛先は Service 側で固定なので、`connect()` に渡すアドレスは名目だけ
- wrangler.toml に書くのは VPC Service の ID だけ。Tunnel の ID・ホスト名・account ID・IP は repo に書かない
  (Service は `wrangler vpc service create <名前> --type tcp --tunnel-id … --ipv4 127.0.0.1 --tcp-port 6432` で作る)
- **wrangler は 4.78.0 以上**を使う (TCP 型の VPC Service は 4.78.0 から。手元の 4.58 には `--type tcp` が無い)。
  CI (`deploy.yml`) の版は `WRANGLER_VERSION`

```bash
bash scripts/fetch-migrations.sh            # Container の image が COPY する SQL を取る (下の「migration の取り方」)
npx wrangler@4.144.0 deploy --env staging   # 4.78.0 以上なら可
```
- **Worker の実行場所は `[env.staging.placement] region` で DB の近く (Tunnel の繋がる関西) に固定する。**
  指定しないとリクエストが入った colo (実測で SIN) で動き、DB の往復ごとに海を越えて一覧の p50 が 944ms になる
  (固定後は入口が SIN でも `cf-placement: remote-KIX` で動き、DB 部分は connect 37ms + db 120ms)
- 本番 (トップレベルの `[placement]`) は `aws:ap-northeast-1` (東京)。DB の近くで動かす。
  staging と同じくヒントであり、実際に動いた場所は応答ヘッダー `cf-placement` で分かる
- DB は止まらないので cold start は無い。ディスクは揮発のまま (unit の再起動で空の DB から作り直す)

**終わりの条件** — 次のどれかが来たら、`[[env.staging.vpc_services]]`・`src/db.rs` の `connect_vpc`・VPC Service・
systemd の unit・コンテナ・image を消し、staging を Container 経路 (または本番と同じ経路) に戻す:

- 本番の DB 接続が決まり、staging をそれに揃えるとき
- Workers VPC が有料化されるとき
- この Linux 機を止めるとき

## staging の DB (Cloudflare Containers、fallback)

`container/`: postgres 17 + PgBouncer (`pool_mode = transaction`、サーバー側 4 本、
`max_prepared_statements = 0`)。image の版は本番 (PostgreSQL 17 系) に合わせる。
**image の定義 (`container/Dockerfile` の `FROM`) を替えても、動いている常駐のコンテナ (上の「手元の docker」) は作り直すまで前の版のまま。**
**ディスクは揮発**なので、起動のたびに空の DB から
alc-migrations の `scripts/init_local_db.sql` → `migrations/` → `scripts/local_app_grants.sql` (本番の GRANT の写し) →
テナント漏れテストの種 (`tests/seed.sql`) を流し、最後に PgBouncer を起動する。

migration は sqlx ではなく psql で 1 ファイルずつ流すので、sqlx の適用履歴の表 `alc_api._sqlx_migrations` が無い。
migration 160 の `migration_status()` が本体でその表を参照するため、`container/start.sh` が migration の前に**空の表だけ**用意する
(中身は入れないので、この DB では `migration_status()` は適用 0 件を返す。vein は呼ばない)。

### migration の取り方

image が COPY する SQL (`init_local_db.sql`・`local_app_grants.sql`・`migrations/`) は、この repo に写しを置かず、
正本の ippoan/alc-migrations (public) から**版を固定して**取る。

- 版は `container/ALC_MIGRATIONS_REV` の 1 行 (commit の SHA)。**rev を書くのはこのファイルだけ**
- `bash scripts/fetch-migrations.sh` がその rev を `container/.alc-migrations/` (`.gitignore` 済み) に取り出す。
  既に同じ rev が在れば何もしない
- **docker build の前に必ず通す** (CI・`wrangler deploy --env staging`・手元で image を作るとき)。通していないと
  Dockerfile の COPY が落ちる

```bash
bash scripts/fetch-migrations.sh
docker build -f container/Dockerfile -t vein-db .     # build context は repo の直下
```

- `VeinDb` は Container が止まっていれば起動し、PgBouncer が応答するまで StartupMessage を送り直して待つ
  (`getTcpPort().connect()` は listen 前でも「開く」ので、応答が返ったかで判定する。上限 90 秒)
- **常時起動にしない**: 最後の接続が閉じて 10 分で alarm が Container を止める。次のリクエストは
  cold start (Container 起動 + migration) になる
- Cloudflare Containers には `/var/run/postgresql` も `/dev/shm` も無い (unix socket は `/tmp` に置く)
- 既定だと北米に置かれて往復ごとに太平洋を越えるので `constraints.regions = ["APAC"]`

```bash
bash scripts/fetch-migrations.sh
wrangler deploy --env staging    # docker で container/ を build して push する
```

## 不一致が続いたときの電話 (Twilio、Refs ippoan/alc-app#813)

同じ端末で指静脈の不一致が 10 分以内に 2 回以上 (`crates/alc-vein/src/mismatch_alert.rs`、メールを送る判定と同じ。2 回目以降は毎回)
のとき、メールの後に Twilio の REST API (`POST .../Accounts/{AccountSid}/Calls.json`) で管理者の電話へ 1 本発信する。
読み上げるのは端末名と回数だけで、氏名は読まない (`crates/alc-vein/src/call.rs`、HTTP は `src/twilio.rs`)。

設定は Worker の secret / 変数だけ (`wrangler.toml` に値を書かない)。どれか 1 つでも無ければ発信しない (staging は無いので掛からない):

| 名前 | 種類 | 意味 |
|---|---|---|
| `TWILIO_ACCOUNT_SID` | secret | Twilio のアカウント SID (Basic 認証のユーザー名 + URL) |
| `TWILIO_AUTH_TOKEN` | secret | Twilio の Auth Token (Basic 認証のパスワード) |
| `TWILIO_FROM` | secret | 発信元の番号 (Twilio で取得した E.164 形式) |
| `VEIN_ALERT_CALL_TO` | secret | 発信先 = 管理者の電話番号 (E.164 形式) |

発信の失敗 (2xx 以外・10 秒のタイムアウト) はログ 1 行 (`vein: mismatch call failed: <段>`) だけで、受け口もメールも普段どおり。リトライしない。

## ビルド

```bash
cargo install worker-build@0.8.7 --locked
worker-build --release
```

## 検査 (CI の `ci.yml` と同じもの)

```bash
bash scripts/check-exposure.sh && bash scripts/check-exposure-test.sh
cargo fmt --check
cargo clippy --target wasm32-unknown-unknown --release -- -D warnings
bash scripts/fetch-migrations.sh
cargo test -p alc-vein          # crates/alc-vein の unit test (routes と matcher) と tests/sql_db.rs (下の「DB の検査」)
```

### coverage の gate

`crates/alc-vein/src/` の `matcher.rs`・`routes.rs`・`repo.rs`・`pg.rs` は行カバレッジ 100% を保つ (登録簿は直下の `coverage_100.toml`。
backend の gate を移した、Refs ippoan/rust-alc-api#721)。計測は上の `cargo test -p alc-vein` と同じテスト (unit test と `sql_db`) で、
docker は要らないが、先に `bash scripts/fetch-migrations.sh` が要る。
**CI がテストを走らせるのはこの計測の 1 回だけ** (`cargo llvm-cov … --no-report` → `cargo llvm-cov report`。素の `cargo test` の step は無い —
分けると dev-dependency の `pglite-oxide` と wasmer 系を 2 回 compile することになる)。手元では、素の `cargo test -p alc-vein` と下の計測のどちらを流してもよい。

```bash
cargo llvm-cov --locked -p alc-vein --text > /tmp/alc-vein-cov.txt     # cargo-llvm-cov が要る
bash scripts/check_coverage_100.sh --use-cache /tmp/alc-vein-cov.txt
```

### DB の検査 (SQL の定数)

`crates/alc-vein/tests/sql_db.rs` は、**worker が使うものと同じ repo の実装** (`alc_vein::pg::PgVeinTemplates`。`BEGIN` → `SET_TENANT` →
`repo::sql` の定数を型付きの文で → `COMMIT`) に native の tokio-postgres の接続を渡し、**テストの process の中で起こす組み込みの
PostgreSQL** (dev-dependency の `pglite-oxide`) に流す (Refs ippoan/rust-alc-api#727)。docker も外の DB も env も要らない。
`#[ignore]` ではないので `cargo test -p alc-vein` と coverage の計測に入る。

```bash
bash scripts/fetch-migrations.sh                # 先に要る (テストが container/.alc-migrations の SQL を流す)
cargo test -p alc-vein --test sql_db
```

確かめること (10 本。CI は `10 passed; 0 failed; 0 ignored` を固定で見るので、減らすと落ちる):

- 登録 → 照合で当たる → 学習後のテンプレートが書き戻される / 同じ乗務員の登録は 1 行を上書き / 読んだ後に登録し直されていたら
  書き戻しは 0 行 / 別テナントから見えない・削除済みの乗務員の除外・DELETE の行数 (backend に在った `tests/vein_templates_test.rs` の代わり)
- 登録は承認待ちで照合・`GET /vein/templates` に載らず、管理者が `updated_at` を固定して承認すると載る / 登録し直すと承認待ちに戻る /
  版違い・承認済み・別テナントの承認は 409 / 管理者以外は 403 (Refs ippoan/alc-app#436)
- 承認済みの一覧 `GET /vein/templates/approved` は承認済みだけを `employee_id` と `updated_at` で返し (テンプレートは返さない)、別テナント・
  削除済みの乗務員を載せない / 一覧と `DELETE /vein/templates/{employee_id}` は管理者だけ (管理者以外は 403)。管理者が付いた別テナントへの DELETE は 404
- モジュールの記録 (`PUT /vein/templates/{employee_id}/module`、`template_format = 'module'`、alc-migrations 182) は形式の列で
  chara の行と分かれる: 承認済みだけが `GET /vein/module-templates` に出て、identify・`GET /vein/templates`・chara の人数には載らない /
  形式を問わず承認・削除でき、chara で登録し直すと chara に戻る / 人数は形式ごと (module も 500 人まで。端末の枠 91 個は使い回す。口の 409 は `routes_tests.rs`) (Refs ippoan/alc-app#436)
- 端末ごとの記録 (`PUT /vein/templates/{employee_id}/module/devices`、`vein_device_records`、alc-migrations 196): 承認済みの module の行が在る
  乗務員にだけ足せる (無ければ 409) / 同じ端末は差し替え / `X-Device-Id` つきの `GET /vein/module-templates` が端末向けに
  「その端末の 3 件 + 他の端末の最新 3 件」へ混ぜる (`composed: true`。ヘッダ無しは元の行のまま) / 別テナントに出ない /
  元の行が承認待ちに戻ると一覧から外れ、`DELETE` で一緒に消える (Refs ippoan/alc-app#558)
- 端末の記録の履歴 (`vein_device_record_history`、alc-migrations 230) は足すだけで、削除しても残る / 1 人の 1 端末の 1 種類を新しい順に
  上限まで読める (`POST /vein/templates/{employee_id}/module/devices/study-check` の `keep: true` が、その端末で越えた覚えの件
  (kind = accepted) を足していく元。別の端末・別の種類・別テナントは混ざらない) (Refs ippoan/alc-app#817)
- `current_user` が繋いだロールであること / DB のエラーが `DbError::Other` (message と SQLSTATE) になり、失敗した transaction が
  残らないこと / 接続が切れているときの `DbError::Other`

**RLS が実際に行を止めることは、ここでは確かめない。** RLS の確かめは ippoan/alc-migrations の CI (`ci/check_rls_rows.sql`。
`tenant_id` を持つ全部の表を、実行用ロールから実際の行で) が持つ (Refs ippoan/rust-alc-api#727)。上の「別テナントから見えない」は、
vein の SQL の `WHERE tenant_id` と RLS が合わさった結果を正しい引数で見るもの。

作りと、本物の DB との違い:

- **migration が未取得だと失敗する** (skip して緑にしない)。接続ロールが superuser / BYPASSRLS / 表の所有者でも失敗する
  (準備の `Embedded::start` が全テストで確かめる)
- **同時に張れる接続は 1 本。** テストごとに DB を 1 つ起こし、準備の接続と repo の接続を順に張り替える
  (閉じ切ってから次を張る。`tests/embedded/mod.rs`)
- エンジンは **PostgreSQL 17.5** (wasm の 32-bit build)。本番・staging の DB の image (`container/`)・この組み込みのエンジンは、
  どれも PostgreSQL 17 系で major が一致する
- **PL/pgSQL の `EXCEPTION` ブロックがエラーを受けない**エンジン差が在る。vein の SQL が触る表
  (`vein_templates`・`employees`・`tenants`) に trigger は無いので、この検査には効かない
- 接続は **superuser の session に `SET ROLE` を重ねた形**になる (認証と「昇格できない」ことは再現しない。`current_user` を基準にした
  policy の評価は同じ)
- **直結で流す。PgBouncer (transaction mode) 越しの確かめは `tests/run-local.sh` が持つ** (下の「テナント漏れテスト」。
  worker ごと、staging と同じ image の DB に通す)
- **migration を流す順は 2 か所に在る**: `container/start.sh` (staging の DB の image) と `crates/alc-vein/tests/embedded/mod.rs` の
  `migrate` (`init_local_db.sql` → 空の `alc_api._sqlx_migrations` → `migrations/*.sql` を 1 ファイル 1 transaction →
  `local_app_grants.sql` → `ALTER ROLE alc_api_app LOGIN`)。片方を変えたらもう片方も変える。テストの側は種と PgBouncer を持たず、
  `ALTER DATABASE … SET search_path` が効かないので migration の接続にだけ options で search_path を渡す
- 初回は `~/.cache/pglite-oxide` に runtime の cache (約 99MB) が書かれる。unix socket は TMPDIR (長いときは `crates/alc-vein/.vein-pg-*/`、
  `.gitignore` 済み) に置き、テストの終わりに消す

#### lock の pin

`pglite-oxide` は `=0.5.0` に固定している。その依存の wasmer 系 13 crate は、素の解決だと Rust 1.93 を要求する版になり、
この repo の toolchain (1.92.0) で build が落ちる (`wasmer … requires rustc 1.93`)。`Cargo.lock` で alpha 版に pin している。
**toolchain は上げない。** lock を作り直したときは pin し直す:

```bash
for c in wasmer wasmer-compiler wasmer-derive wasmer-types wasmer-vm; do cargo update -p "$c" --precise 7.2.0-alpha.2; done
for c in wasmer-wasix wasmer-wasix-types wasmer-config wasmer-journal wasmer-package virtual-fs virtual-mio virtual-net; do
  cargo update -p "$c" --precise 0.702.0-alpha.2
done
grep -c -- '-alpha' Cargo.lock                                                                # 13
cargo tree --target wasm32-unknown-unknown -e normal | grep -ciE 'pglite|wasmer|webc'         # 0 (本番の wasm に入らない)
```

## テナント漏れテスト / 測定

`tests/tenant-leak.mjs` は 2 テナント (A / B) のリクエストを並列に交互に投げ、全レスポンスが
自テナントの件数・ID と完全一致することを数える。worker は **RLS が効く `alc_api_app` で**繋ぐこと
(superuser だと RLS を素通りして全部通ってしまう)。

staging (VPC 経路でも Container 経路でも、種は DB の起動時に `container/start.sh` が入れている):

```bash
VEIN_URL="<wrangler deploy --env staging が出す URL>" \
  CF_ACCESS_CLIENT_ID=... CF_ACCESS_CLIENT_SECRET=... \
  TENANT_A=0a000000-0000-4000-8000-00000000000a TENANT_B=0b000000-0000-4000-8000-00000000000b \
  N_A=7 N_B=13 node tests/tenant-leak.mjs     # Access のヘッダー無し・値違いが 302/403 になることも数える
```

ローカル (接続文字列は repo に書かず環境変数で渡す。`container/` の image をそのまま DB に使える —
image を作る前に `bash scripts/fetch-migrations.sh`):

```bash
PG_ADMIN_URL=... APP_DB_URL=... bash tests/run-local.sh     # tenant-leak.mjs (A/B 各 200 本、同時 20)
APP_DB_URL=... bash tests/run-local.sh                      # PG_ADMIN_URL 無し = 種を流さない (image が起動時に入れた種を使う。CI はこの形)
PG_ADMIN_URL=... APP_DB_URL=... bash tests/bench-local.sh   # /vein/identify の CPU 時間 (100/500/1000/5000 件)
```

DB は alc-migrations の `scripts/init_local_db.sql` + `migrations/` を流したもの。`alc_api_app` は `NOLOGIN` で
作られるので、ローカルでは `ALTER ROLE alc_api_app LOGIN PASSWORD '...'` が要る。
