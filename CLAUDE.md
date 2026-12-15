# alc-vein-worker

指静脈 (vein) の Cloudflare Worker `alc-vein` と、その route の crate `alc-vein`。
backend (ippoan/rust-alc-api) から分けた repo (Refs ippoan/rust-alc-api#721)。構造は `.claude/skills/alc-vein-worker-map`、詳細は `README.md`。

- 直下 = Worker 本体 (workers-rs + tokio-postgres、wasm32-unknown-unknown。workspace の root)
- `crates/alc-vein/` = 口 4 本 (+ 認証ログの `auth_shots` 3 本)・照合・trait・SQL の定数・repo の実装 `pg` (tokio-postgres。接続は持たない — 張るのは worker とテスト。テストの DB は process の中で起こす組み込みの PostgreSQL)
- `POST /vein/enroll-reports` の失敗の報告は、DB の `vein_enroll_reports` とメールに加えて R2 に 24 時間置く (任意の欄 `run_id`・`shot_images`。撮影は暗号化。古い端末の本文はそのまま通る)。読むのは `GET /vein/enroll-reports?employee_id=&limit=` (`crates/alc-vein/src/enroll_trail.rs`。Refs ippoan/alc-app-s3#390)
- `POST /vein/verify-shot` の任意の欄 `detail: true` (Refs ippoan/alc-app-s3#390) は新しい口ではない: 本人の配る記録の枚ごとの点数 `entries`・認証ログと同じ `top10`・`logic_version` を足して返す (保存しない・鍵は取らない・氏名・撮影・記録は返さない)。省略 / false の応答は変えない
- `POST /vein/diagnosis-reports` / `GET /vein/diagnosis-reports?employee_id=&limit=` = 端末の診断画面が「結果を送信」で送る診断の結果と撮影を、どちらも暗号化して R2 に 1 日置き、管理者・開発者が `results` を復号して読む (`crates/alc-vein/src/diagnosis_trail.rs`。撮影は返さない。Refs ippoan/alc-app-s3#390)
- `POST /vein/diagnosis-reports/replace` 本文 `{employee_id, run_id, dry_run}` = 診断の撮影 (R2 の 1 回。復号は worker の中だけ) で、診断を送った端末に配っている記録の「どの回とも合わない 1 枚」を、残す枚と合う撮影のうち一番よく効く 1 本で置き換える提案 (`dry_run: true`。点数だけ返し撮影・記録は返さない) と、押されたときの新しい世代 (origin `replace`、登録と同じ判定。配るときの `record_kind` = `replaced`) (`crates/alc-vein/src/record_replace.rs`。Refs ippoan/alc-app-s3#390)
- `GET /vein/auth-log` (認証の履歴。`crates/alc-vein/src/auth_log.rs`) は管理者・開発者に加えて端末の鍵でも読める (運行管理者の画面)。この worker は鍵の種類を見分けられず、**絞り込みは auth-worker の `TENKO_MANAGER_ROUTES` だけ** — キオスク・血圧台の表に足さない。行に `id` と `photo_url` (指静脈の照合も。alc-migrations 263) (Refs yhonda-ohishi-alc/alc-app#676)
- `container/` = staging の DB の image。SQL は ippoan/alc-migrations から取る

## コマンド

```bash
bash scripts/check-exposure.sh && bash scripts/check-exposure-test.sh   # 公開範囲の検査と陰性対照
cargo fmt --check
cargo clippy --target wasm32-unknown-unknown --release -- -D warnings
bash scripts/fetch-migrations.sh && cargo test -p alc-vein              # unit test (routes と matcher) と tests/sql_db.rs (組み込みの PostgreSQL。docker も env も要らない)
cargo llvm-cov --locked -p alc-vein --text > /tmp/alc-vein-cov.txt && bash scripts/check_coverage_100.sh --use-cache /tmp/alc-vein-cov.txt   # coverage 100% の gate (CI はテストをこの計測の 1 回にまとめる)
worker-build --release                                                  # worker-build 0.8.7
bash scripts/fetch-migrations.sh                                        # テスト・coverage・docker build の前に必ず
docker build -f container/Dockerfile -t vein-db .
npx wrangler@4.144.0 deploy --dry-run [--env staging]                   # 配信しない
bash scripts/fetch-migrations.sh && cargo test -p alc-vein --test sql_db   # repo::sql の定数 (README の「DB の検査」)
# worker を通したテナント漏れテスト (上の image を空きポートで立ててから)
APP_DB_URL=... bash tests/run-local.sh
```

private repo ippoan/vein-match への git 依存がある。ローカルは `gh auth setup-git` 済みであること。

## 規範

- **公開範囲と、その検査を弱めない。** この Worker は JWT を検証せず `X-Tenant-ID` を信頼する。本番の到達経路は
  auth-worker からの Service Binding だけ (`workers_dev` / `preview_urls` = false、route 無し)。
  `scripts/check-exposure.sh` と陰性対照 `check-exposure-test.sh` を緩めない・外さない。
- **`wrangler.toml` の表の順を変えない・前の方に表を足さない。** 陰性対照は `[build]` の初出の前・
  `[env.staging]` 直後の `[env.staging.observability]` という位置に行を挿す作りで、順が変わると検査が意味を失う。
  worker 名・binding・`[version_metadata]` (トップレベルと `env.staging` の両方) も変えない (同じ worker への上書きにするため)。
- **secret・binding・入口 (route) を増やさない。** (例外: 認証ログ `crates/alc-vein/src/auth_shots.rs` の撮影の暗号化に、Secrets Store の binding `SSO_ENCRYPTION_KEY` (`[[secrets_store_secrets]]`、トップレベルだけ。auth-worker・alc-cam と同じ secret で新しい secret は作らない) と、90 日より古い撮影を消す毎日の cron (`[triggers]`、staging / local は `crons = []`)。鍵は `auth_shots::needs_key` の口のときだけ fetch の最初に取る。もう 1 つの例外: 端末が照合 1 回ごとに送る `POST /vein/match-events` (表 `vein_match_events`・`vein_study_check_events` は alc-migrations 239、毎日の掃除 `vein_match_events_purge`。日報の分析用。Refs ippoan/alc-app#813。secret・binding は増やさない)。もう 1 つの例外: 毎朝 7:00 (日本時間) の「指静脈の日報」メール `crates/alc-vein/src/report.rs` に、cron `0 22 * * *` と `send_email` の binding `ALERT_EMAIL`・var `NOTIFY_EMAIL_FROM` (どれもトップレベルだけ。ippoan/alc-measurements-worker の血圧の日報と同じ値で、新しい secret は作らない)。もう 1 つの例外: 登録の失敗の跡 `crates/alc-vein/src/enroll_trail.rs` に、R2 の binding `ENROLL_TRAIL` (bucket `alc-crash-logs`。cf-alc-recorder の crash_log と同じ bucket で、新しい bucket は作らない。本番と staging の両方) と読む口 `GET /vein/enroll-reports`。失敗の理由を後から確かめるため、失敗の報告を撮影 (`SSO_ENCRYPTION_KEY` で暗号化。平文は R2 にもログにも置かない) ごと prefix `vein-enroll-trail/` に置き、bucket の lifecycle が 1 日で消す。本番の DB には置かない (ユーザー決定 2026-12-12。Refs ippoan/alc-app-s3#390)。読む口は撮影 (暗号文も) を返さず、24 時間より古いものも返さない。認可は端末の鍵 (ログイン無し + `X-Device-Id`) か管理者か開発者。もう 1 つの例外: 指静脈の診断の結果 `crates/alc-vein/src/diagnosis_trail.rs` の口 `POST /vein/diagnosis-reports` と `GET /vein/diagnosis-reports`。端末の診断画面で「結果を送信」を押したときだけ、診断の結果と撮影を送り、Claude が MCP (auth-worker 経由) で読んで指の入れ方・指の選び方を提案するため。binding・bucket・secret は増やさない (R2 は `ENROLL_TRAIL`、prefix `vein-enroll-trail/diagnosis/` で同じ lifecycle の 1 日。鍵は `SSO_ENCRYPTION_KEY`)。`results` も撮影も暗号化して置き、鍵か binding が無ければ置かずに 503。DB は使わない (ユーザー決定 2026-12-12。Refs ippoan/alc-app-s3#390)。書く口の認可は登録の失敗の跡と同じ、読む口は管理者か開発者だけ (端末の鍵は 403) で、撮影 (暗号文も) を返さず、24 時間より古いものも返さない。もう 1 つの例外: 記録の弱い 1 枚を診断の撮影で置き換える口 `POST /vein/diagnosis-reports/replace` (`crates/alc-vein/src/record_replace.rs`)。診断で「どの回とも合わない 1 枚」が見つかった人の記録を、人が根拠 (置き換え前後の点数) を見て 1 回押して直すため。binding・bucket・secret は増やさない (材料は上の診断の R2、鍵は `SSO_ENCRYPTION_KEY` で `needs_key` に入れる)。認可は登録の失敗の跡と同じで、**端末の鍵ではその端末が送った診断だけ** (違えば 403)。撮影・記録は返さない。ユーザー決定 2026-12-12。Refs ippoan/alc-app-s3#390。) Cloudflare の token は org の secret を使い、repo 単位の secret を作らない。
  本番の DB は Hyperdrive の binding `VEIN_HYPERDRIVE` (トップレベルにだけ。設定は共有で worker ごとに作らない)。
  **`env.*` の下に `hyperdrive` を置かない** (本番の DB へ届くため。`check-exposure.sh` が検査)。平文の DB binding (`vpc_services` 等) を本番に置かないのも同じ検査。
- **public repo。** ホスト名・IP・account ID・Tunnel ID・project ref・テナント ID・メール・接続文字列の実物を、
  コード・コメント・commit・PR に書かない (`wrangler.toml` に既に在る binding 用の ID は別)。
- **タグ `v*` = 本番。** main へのマージは staging に出るだけ。本番は Actions の Tag Release を手動で打つ
  (マージで自動のタグは付けない)。手で `v*` のタグを push しない。
- DB 操作は共通 crate `alc-worker-db` (ippoan/alc-worker-kit) の `PgClient::tenant_tx` を通す (1 メソッド = 1 トランザクション、戻り値は `TxOutput`)。
  SQL は `crates/alc-vein` の `repo::sql` の 1 か所、流すのは `crates/alc-vein/src/pg.rs` の 1 か所。
  **名前付き prepared statement を呼ぶコード (`execute`・`query`・`query_one`・`query_opt`・`prepare`) を足さない** — 使うのは
  `TenantTx` の `query_typed`・`query_typed_one`・`query_typed_opt`・`execute_typed` だけ (Hyperdrive 経由では名前付きの文で接続が切れる)。
  生の `tokio_postgres::Client` を `src/db.rs` の外へ出さない。
- **DB の検査と coverage の gate を弱めない。** `crates/alc-vein/tests/sql_db.rs` は、テストの中で起こす組み込みの PostgreSQL
  (`pglite-oxide`) に流す。migration が未取得 (`container/.alc-migrations` が無い) なら失敗する作り
  (skip にしない・`#[ignore]` にしない)。`repo::sql` の定数・`pg.rs` の引数の型・`alc-worker-db` の rev を変えたら、このテストを通す。
  CI は本数を固定して回す (`ci.yml` の `9 passed`。テストを減らさない)。CI がテストを走らせるのは coverage の計測の 1 回だけ
  (素の `cargo test` の step は無い — dev-dependency を 2 回 compile しないため。step を分けて計測から外さない)。
  `coverage_100.toml` の 4 ファイル (`matcher.rs`・`routes.rs`・`repo.rs`・`pg.rs`) は行カバレッジ 100% (登録を外さない。ほかに登録したファイル — `enroll_trail.rs` など — も同じ)。
  RLS が実際に行を止めることの確かめは ippoan/alc-migrations の CI (`ci/check_rls_rows.sql`) が持ち、この repo では確かめない
  (RLS だけを見ていた 1 本を外して 8 本 → 7 本にしたのは、同じ確かめが alc-migrations に在ることを示したうえでのオーナーの決定。Refs ippoan/rust-alc-api#727)。
- **`pglite-oxide` は `=0.5.0` に固定** (`crates/alc-vein/Cargo.toml` の dev-dependency)。wasmer 系 13 crate は `Cargo.lock` で
  alpha 版に pin している (Rust 1.92.0 で build が通る版)。lock を作り直すときは pin し直す (手順は README の「lock の pin」)。
  本番の wasm に入らないこと (`cargo tree --target wasm32-unknown-unknown -e normal` に pglite / wasmer が 0 行) を崩さない。
- **staging の DB を動かしている機では、`127.0.0.1:6432` を常駐のコンテナが使っている** (README)。手元の検査の DB は別名・空きポート
  (`-p 127.0.0.1::6432`) で立て、常駐のコンテナには繋がない・止めない。
- **指静脈テンプレートは開発用の端末 (`X-Device-Dev`) でも本番と共有する。印は読まない (`app.device_dev` を立てない)。**
  開発用の鍵で試すときも、本番で登録済みのテンプレートで照合できるようにするため (ユーザー決定 2026-10-19。ippoan/vein-match#20)。
  DB の `vein_templates.is_dev` (alc-migrations 179) は印が立たないので常に false。`ON CONFLICT` は 2 列 `(tenant_id, employee_id)`。

## 記録の世代と守り (懸念を挙げる前に読む)

module の記録は世代で持つ (`crates/alc-vein/src/generations.rs`、表は alc-migrations 243〜245。設計は ippoan/alc-app#745)。
「守りが足りないのでは」と書く前に、下の守りがその懸念を既に塞いでいないかを確かめること。

- **配る記録 (端末ごと)**: 端末 R には、**R で登録した世代のうち承認済みで一番新しいもの** (登録・指を足す・R の照合で育てた世代・移行した元の端末の記録)。R で登録した世代が無ければ全体の承認済みで一番新しいもの。R で登録した承認待ちの世代が、今 R に配る世代より新しければ R にだけそれ (`?generations=1` の端末だけ)。別の端末で撮った記録は指の位置がずれて通りにくいため (2026-12-11 に、別の端末の世代を書いた開発機で本人が通らなくなった)。印・取り消し・1 つ前に戻すは世代単位で、端末ごとの「今の世代」は上の規則で決まる (`generations::serve`)。
- **登録 (新しい世代) の自動承認** (`auto_approve_blocked`・`others_passing`): 本人の承認済みの記録と `AUTO_APPROVE_MIN_MATCHES` (4) 件以上が合い、かつ他の人の承認済みの記録と合格の線で 1 件も合わないときだけ。欠ければ承認待ち (`too_few_matches` / `near_other` / `others_check_failed`)。
- **育てる** (`refine::grow`、study-check の `keep: true`。元にするのは、その端末に配っている世代。育った世代はその端末で登録した世代になる): 覚えの件のうち、本人と厳しい線で合い (`owner_pass`)、**他の全員の承認済みの記録と 1 件ずつ見比べて誰とも合わず** (`others.is_empty()`)、見比べ自体ができた (`others_checked`) 件だけを、本の空き (6 枚まで) の分だけ足す。照合は件ごとに比べるので、記録全体として他人に当たりやすくなることはこの条件で防いでいる。判定なしで承認済みの世代 (origin = grow) にするのはこのため。
- **育った知らせ**: 世代が育つたび (study-check の中で 1 回)、登録結果のメール (`enroll_report`) と同じ送り手・宛先 (`ALERT_EMAIL` / `NOTIFY_EMAIL_FROM`。新しい secret・binding は無い) へ、誰が・何世代目・本が何枚から何枚に・どの端末か・日本時間を送る (生体データは載せない)。同じ人は 1 時間に 1 通まで (直前の育った世代の作った時刻で見る)。メールの失敗で育てるのは失敗にしない (ログだけ)。
- **置き換える** (`record_replace`、origin `replace`): 診断 (`POST /vein/diagnosis-reports` で送った回、24 時間) の撮影で、その端末に配っている記録の弱い 1 枚 (撮影と 1:1 の合格が最少) を、その位置のまま撮影 1 本に置き換える (ほかの枚の順は変えない。記録の全体の照合は枚の順に効くため)。入れてよいのは**残す枚と合う撮影だけ** (本どうしの比べ `entry_scores` と同じ合格で、残す枚どうしの合う数の中央値以上。無ければ `no_fitting_shot`)。その撮影以外の回の合格が増えなければ提案しない (`no_improvement`)。**人が根拠を見て 1 回押すもので自動では動かない** (2026-11-10 に止めた照合のたびの自動の入れ替えとは別物)。承認は**登録と同じ判定** (`generations::judge`。他の人に合えば承認待ち)。端末は診断を送った端末。配るときの `record_kind` は `replaced` で、端末は「その場の記録を残す」設定でも書き直す。古い世代は履歴に残る。
- **指を足す** (`add_finger`): 判定なしで承認済みの世代。足す件は端末側で厳しい線を通っている。
- **印 (外す)**: 世代に付き全端末に効く。最大 2 枚・残り 4 枚以上 (`BASE_TRIM_MAX_REMOVED` / `BASE_TRIM_MIN_KEPT`)。
- **組み直した記録** (育てる・印・新しい登録の流れ) は指紋互換の部分を持たない。照合は静脈の層 (FV) で通る (2026-12-11 の本番の認証ログで確認)。端末がその場で撮った記録 (native) は当面守り、書き換えない (端末側 keepsOwnRecordOver)。

## rev を上げる手順

- **`alc-core-wasm`** と **`alc-worker-db`** (どちらも ippoan/alc-worker-kit。**2 つは同じ rev で一緒に上げる**): 直下の `Cargo.toml` の
  `[workspace.dependencies]` の `rev` を変え (**書くのはここ 1 か所だけ**。`crates/alc-vein/Cargo.toml` や `[dependencies]` に git / path を書かない)、
  `cargo update -p alc-core-wasm -p alc-worker-db` で `Cargo.lock` を一緒に更新する。その後 `cargo tree -i alc-core-wasm --target wasm32-unknown-unknown` と
  `cargo tree -i alc-worker-db --target wasm32-unknown-unknown` で出どころが 1 つずつであることを確かめる
  (2 つになると、コンパイルは通るのに全リクエストが 500 になる。`worker`・`tokio-postgres` も版が 1 つのままであること)。その後、
  `bash scripts/fetch-migrations.sh && cargo test -p alc-vein --test sql_db` を通す。
- **alc-migrations** (staging の DB と、テストの組み込みの PostgreSQL の SQL): `container/ALC_MIGRATIONS_REV` の 1 行を変える (**rev を書くのはこのファイルだけ**)。
  rev は ippoan/rust-alc-api の `Cargo.toml` が固定している alc-migrations の rev と揃える。
  `bash scripts/fetch-migrations.sh` → `cargo test -p alc-vein` → `docker build` → 起動確認 (CI の「staging DB の Container image が起動する」と同じ命令) を手元で通す。
- **vein-match**: `crates/alc-vein/Cargo.toml` の `tag` (2 行とも) と `Cargo.lock`。
