# rust-check.sh と rust-check-stop.sh の共通部分 (source して使う)。
# ippoan の alc-*-worker に同じ内容で置く。repo 名・crate 名を書かず、直すときは全 repo をそろえる。

# 非対話シェルの PATH に cargo が無い環境がある
[ -d "$HOME/.cargo/bin" ] && PATH="$HOME/.cargo/bin:$PATH"
export CARGO_TERM_COLOR=never

for tool in jq cargo; do
  command -v "$tool" >/dev/null 2>&1 || { echo "rust-check: $tool が無いので検査しない" >&2; exit 0; }
done

SUMMARY= # 1 エラー 1 行
DETAILS= # rustc の詳細 (修正案を含む)
NAMES=   # エラーに出てきた型の名前

has_wasm() {
  [ -d "$(rustc --print sysroot 2>/dev/null)/lib/rustlib/wasm32-unknown-unknown" ] && return
  echo "rust-check: wasm32-unknown-unknown の target が無いので Worker 本体は検査しない" >&2
  return 1
}

# run_check <秒> <見出し> <cargo check の引数...>: 失敗を SUMMARY などにためる。
# 時間切れと通信の失敗はコードの誤りではないので、1 行出すだけで失敗にしない。
# 時間は timeout で切る (hook の timeout に任せると cargo が残り、target の lock を握り続ける)。
run_check() {
  local limit=$1 label=$2 out rc errors text
  shift 2
  out=$(timeout -k 5 "$limit" cargo check -q --message-format=json "$@" 2>&1)
  rc=$?
  [ "$rc" -eq 0 ] && return
  if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then
    echo "rust-check: $label は ${limit} 秒で終わらず打ち切った" >&2
    return
  fi
  text=$(printf '%s\n' "$out" | grep -v '^{')
  if printf '%s\n' "$text" | grep -qE 'Could not resolve host|failed to authenticate|network failure|spurious network error|[Cc]onnection (refused|reset|timed out)|No space left on device'; then
    echo "rust-check: $label は環境の問題で検査できない: $(printf '%s\n' "$text" | grep -m1 '^error')" >&2
    return
  fi
  # lib とテストで同じエラーが 2 回出るので、重複を除く
  errors=$(printf '%s\n' "$out" | jq -Rnc '[inputs | fromjson? | select(.reason == "compiler-message") | .message
    | select(.level == "error" and (.spans | length) > 0)
    | .at = (first(.spans[] | select(.is_primary)) // .spans[0])]
    | unique_by([.at.file_name, .at.line_start, .at.column_start, .message]) | .[]')
  SUMMARY+="== $label"$'\n'
  if [ -z "$errors" ]; then
    # Cargo.toml の書式の誤りなど、rustc まで届かない失敗
    SUMMARY+="$text"$'\n'
    return
  fi
  SUMMARY+=$(jq -r '"\(.at.file_name):\(.at.line_start):\(.at.column_start): error\(if .code then "[\(.code.code)]" else "" end): \(.message)\(if .at.label then ": \(.at.label)" else "" end)"' <<<"$errors")$'\n'
  DETAILS+=$(jq -r '.rendered' <<<"$errors")$'\n'
  NAMES+=$(jq -r '[.message, .spans[].label, (.children[] | .message, .spans[].label)] | map(strings | scan("\\b[A-Z][A-Za-z0-9_]+\\b")) | .[]' <<<"$errors")$'\n'
}

# show_definition <ファイル> <行> <最大行数>: /// の説明と属性から閉じ括弧まで
show_definition() {
  awk -v n="$2" -v max="$3" '
    NR < n { if ($0 ~ /^[ \t]*(\/\/\/|#\[)/) doc = doc $0 "\n"; else doc = ""; next }
    NR == n { printf "%s", doc; match($0, /^[ \t]*/); close_re = "^" substr($0, 1, RLENGTH) "[})]" }
    { print; if (NR == n ? /[;}][ \t]*$/ : $0 ~ close_re) exit }
    NR >= n + max { print "    …"; exit }' "$1"
}

# エラーに出てきた型のうち、この repo で定義しているものを出す (3 つまで)。
# 同じ名前の定義が複数あれば並べて出し、重複や取り違えに気づけるようにする
show_types() {
  local name hits count hit shown=0
  while read -r name; do
    [ "$shown" -ge 3 ] && return
    hits=$(git grep --untracked -nE "^\s*(pub(\([^)]*\))? )?(struct|enum|union|trait|type) $name\b" -- '*.rs' 2>/dev/null | cut -d: -f1,2)
    [ -z "$hits" ] && continue
    shown=$((shown + 1))
    count=$(wc -l <<<"$hits")
    [ "$count" -gt 1 ] && echo "-- $name は同じ名前の定義が $count 個ある。取り違えていないか、重複なら 1 つにまとめられないか確かめる"
    while read -r hit; do
      echo "-- $name の定義 ($hit)"
      show_definition "${hit%:*}" "${hit##*:}" "$([ "$count" -gt 1 ] && echo 12 || echo 25)"
    done < <(head -3 <<<"$hits")
  done < <(awk 'NF && !seen[$0]++' <<<"$NAMES")
}

# 失敗があれば最大 100 行を stderr に出して exit 2 (exit 0 だと Claude に見えない)
report() {
  [ -z "$SUMMARY" ] && exit 0
  cd "$(git rev-parse --show-toplevel 2>/dev/null || pwd)" || exit 0
  {
    printf 'cargo check が失敗 (%s)\n%s' "$1" "$SUMMARY"
    show_types
    [ -n "$DETAILS" ] && printf '== rustc の詳細 (修正案は候補。意味が合うか確かめてから使う)\n%s' "$DETAILS"
  } | cat -s | awk 'NR <= 99; NR == 100 { print "(以下略)" }' >&2
  exit 2
}
