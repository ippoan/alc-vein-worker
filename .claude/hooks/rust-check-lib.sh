# rust-check.sh と rust-check-stop.sh の共通部分 (source して使う)。
# ippoan の alc-*-worker に同じ内容で置く。repo 名・crate 名を書かず、直すときは全 repo をそろえる。

# 非対話シェルの PATH に cargo が無い環境がある
[ -d "$HOME/.cargo/bin" ] && PATH="$HOME/.cargo/bin:$PATH"
export CARGO_TERM_COLOR=never

for tool in jq cargo; do
  command -v "$tool" >/dev/null 2>&1 || { echo "rust-check: $tool が無いので検査しない" >&2; exit 0; }
done

ERRORS=

has_wasm() {
  [ -d "$(rustc --print sysroot 2>/dev/null)/lib/rustlib/wasm32-unknown-unknown" ] && return
  echo "rust-check: wasm32-unknown-unknown の target が無いので Worker 本体は検査しない" >&2
  return 1
}

# run_check <秒> <見出し> <cargo check の引数...>: 失敗を ERRORS にためる。
# 時間切れと通信の失敗はコードの誤りではないので、1 行出すだけで失敗にしない。
# 時間は timeout で切る (hook の timeout に任せると cargo が残り、target の lock を握り続ける)。
run_check() {
  local limit=$1 label=$2 out rc errors
  shift 2
  out=$(timeout -k 5 "$limit" cargo check -q --message-format=short "$@" 2>&1)
  rc=$?
  [ "$rc" -eq 0 ] && return
  if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then
    echo "rust-check: $label は ${limit} 秒で終わらず打ち切った" >&2
    return
  fi
  if printf '%s\n' "$out" | grep -qE 'Could not resolve host|failed to authenticate|network failure|spurious network error|[Cc]onnection (refused|reset|timed out)|No space left on device'; then
    echo "rust-check: $label は環境の問題で検査できない: $(printf '%s\n' "$out" | grep -m1 '^error')" >&2
    return
  fi
  # 型エラーは 1 件 1 行。無ければ (Cargo.toml の書式の誤りなど) 出力をそのまま使う
  errors=$(printf '%s\n' "$out" | grep -E '^[^ ]+:[0-9]+:[0-9]+: error|^error\[' | awk '!seen[$0]++')
  ERRORS+="== $label"$'\n'"${errors:-$out}"$'\n'
}

# 失敗があれば最大 40 行を stderr に出して exit 2 (exit 0 だと Claude に見えない)
report() {
  [ -z "$ERRORS" ] && exit 0
  printf 'cargo check が失敗 (%s)\n%s' "$1" "$ERRORS" | head -40 >&2
  exit 2
}
