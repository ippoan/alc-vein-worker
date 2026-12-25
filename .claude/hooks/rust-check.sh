#!/usr/bin/env bash
# PostToolUse (Edit|Write): 編集したファイルの crate だけ型を検査し、エラーを Claude に返す。
input=$(cat)
# .rs / Cargo.toml と無関係な編集では何も起動しない (正確な判定は下の case)
case "$input" in *.rs\"*|*Cargo.toml\"*) ;; *) exit 0 ;; esac
source "$(dirname "${BASH_SOURCE[0]}")/rust-check-lib.sh"

file=$(jq -r '.tool_input.file_path // empty' <<<"$input" 2>/dev/null)
case "$file" in *.rs|*/Cargo.toml) ;; *) exit 0 ;; esac

# CLAUDE_PROJECT_DIR に移ると、worktree の編集なのに本体側を検査してしまう
cd -P "$(dirname "$file")" 2>/dev/null || exit 0
package=$PWD
while [ ! -f "$package/Cargo.toml" ]; do
  [ "$package" = / ] && exit 0
  package=$(dirname "$package")
done

# 直下の package は wasm32 専用の Worker 本体。host では中身が cfg で空になるか、正しくても必ず失敗する
if [ "$package" != "$(git rev-parse --show-toplevel 2>/dev/null)" ]; then
  run_check 120 host --tests
elif has_wasm; then
  run_check 120 wasm32 --target wasm32-unknown-unknown
fi
report "$package"
