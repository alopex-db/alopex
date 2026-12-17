#!/usr/bin/env bash
# Keep retention, byte confirmation and cleanup on the producer's ref format.
set -euo pipefail
tools_dir=$(dirname "$0")
operation=$1
shift
case "$RECOVERY_FORMAT" in
  standard) ;;
  legacy-v0817)
    set -- "$@" --projection
    if [[ "$operation" == cleanup ]]; then
      set -- "$@" --source-ref-inventory "$tools_dir/legacy-v0817-48946449191.json"
    fi ;;
  *) echo "unknown publication recovery format" >&2; exit 1 ;;
esac
exec python3 "$tools_dir/publication_failure.py" "$operation" "$@"
