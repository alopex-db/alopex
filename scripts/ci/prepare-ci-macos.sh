#!/usr/bin/env bash
set -euo pipefail
[[ "$RUNNER_OS" == macOS && "$RUNNER_ENVIRONMENT" == self-hosted ]]
root="$(dirname "$RUNNER_TEMP")/_alopex_job"
mount | grep -F " on $root (" >/dev/null
mkdir -p "$root"/{bin,cargo,cache,tmp,target,home}
ln -s "$root/target" "$GITHUB_WORKSPACE/target"
python="$(command -v python3.11)"
"$python" -c 'import sys; assert sys.version_info[:2] == (3, 11)'
ln -sf "$python" "$root/bin/python"
ln -sf "$python" "$root/bin/python3"
echo "$root/bin" >> "$GITHUB_PATH"
{
  echo "RUSTUP_HOME=${RUSTUP_HOME:-$HOME/.rustup}"
  echo "HOME=$root/home"
  echo "CARGO_HOME=$root/cargo"
  echo "CARGO_TARGET_DIR=$root/target"
  echo "XDG_CACHE_HOME=$root/cache"
  echo "TMPDIR=$root/tmp"
  echo "PIP_NO_CACHE_DIR=1"
  echo "CARGO_BUILD_JOBS=2"
  echo "CARGO_INCREMENTAL=0"
} >> "$GITHUB_ENV"
