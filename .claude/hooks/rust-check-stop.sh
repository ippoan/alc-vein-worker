#!/usr/bin/env bash
# Stop: Rust の変更がある時だけ workspace 全体を検査する (crate の変更で呼び手が壊れたのを拾う)。
input=$(cat)
source "$(dirname "${BASH_SOURCE[0]}")/rust-check-lib.sh"

# この hook で続行した後の Stop は通す (無限ループ防止)
[ "$(jq -r '.stop_hook_active // false' <<<"$input" 2>/dev/null)" = true ] && exit 0

# 作業中の worktree を検査する
cwd=$(jq -r '.cwd // empty' <<<"$input" 2>/dev/null)
top=$(git -C "${cwd:-.}" rev-parse --show-toplevel 2>/dev/null) || exit 0
cd "$top" && [ -f Cargo.toml ] || exit 0

paths=('*.rs' '*Cargo.toml' '*Cargo.lock')
changed() {
  # status は未追跡の新しいファイルも拾う
  [ -n "$(git status --porcelain --untracked-files=all -- "${paths[@]}")" ] && return 0
  git rev-parse -q --verify origin/main >/dev/null || return 1
  # 浅い clone では分岐点が無いことがあるので、そのときは origin/main と直接比べる
  local base
  base=$(git merge-base origin/main HEAD 2>/dev/null) || base=origin/main
  ! git diff --quiet "$base" HEAD -- "${paths[@]}"
}
changed || exit 0

# 次の Stop は素通りするので、片方が失敗しても両方検査する
# 直下の package は wasm32 専用の Worker 本体なので host から外す (host では正しくても失敗する repo がある)
root=$(cargo metadata --no-deps --format-version 1 2>/dev/null |
  jq -r --arg m "$top/Cargo.toml" '.packages[] | select(.manifest_path == $m) | .name')
run_check 240 host --workspace ${root:+--exclude "$root"} --tests
if has_wasm; then
  run_check 240 wasm32 --target wasm32-unknown-unknown
fi
report "$top"
