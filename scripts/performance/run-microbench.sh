#!/usr/bin/env bash
# run-microbench.sh - Standardized local Criterion micro-bench helper for agents.
#
# Enforces Alopex serialized build constraints (CARGO_BUILD_JOBS=2, incremental=0,
# debug=0) and supports lightweight before/after baseline comparison.

set -euo pipefail

CRATE=""
BENCH=""
FILTER=""
MODE="quick"
BASELINE="before"
FAST="1"
DRY_RUN="0"

usage() {
    cat <<'EOF'
Usage: scripts/performance/run-microbench.sh --crate <crate> --bench <bench> [options]

Options:
  --crate <name>       Target workspace crate (required, e.g. alopex-core)
  --bench <name>       Target Criterion bench name (required, e.g. lsm_kv_bench)
  --filter <pattern>   Optional Criterion benchmark filter
  --mode <mode>        quick | save | compare (default: quick)
  --baseline <name>    Baseline name for save/compare (default: before)
  --fast               Use short warm-up/measurement times (default)
  --no-fast            Use Criterion default warm-up/measurement times
  --dry-run            Print the resolved cargo command without executing
  -h, --help           Show this help
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --crate)
            CRATE="${2:-}"
            shift 2
            ;;
        --bench)
            BENCH="${2:-}"
            shift 2
            ;;
        --filter)
            FILTER="${2:-}"
            shift 2
            ;;
        --mode)
            MODE="${2:-}"
            shift 2
            ;;
        --baseline)
            BASELINE="${2:-}"
            shift 2
            ;;
        --fast)
            FAST="1"
            shift
            ;;
        --no-fast)
            FAST="0"
            shift
            ;;
        --dry-run)
            DRY_RUN="1"
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "Unknown option: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

if [[ -z "${CRATE}" || -z "${BENCH}" ]]; then
    echo "Error: --crate and --bench are required." >&2
    usage >&2
    exit 2
fi

case "${MODE}" in
    quick|save|compare) ;;
    *)
        echo "Error: --mode must be quick, save, or compare (got '${MODE}')." >&2
        exit 2
        ;;
esac

export CARGO_INCREMENTAL="${CARGO_INCREMENTAL:-0}"
export CARGO_PROFILE_DEV_DEBUG="${CARGO_PROFILE_DEV_DEBUG:-0}"
export CARGO_PROFILE_TEST_DEBUG="${CARGO_PROFILE_TEST_DEBUG:-0}"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"

CMD=(cargo bench -p "${CRATE}" --bench "${BENCH}" --)

if [[ -n "${FILTER}" ]]; then
    CMD+=("${FILTER}")
fi

if [[ "${FAST}" == "1" ]]; then
    CMD+=(--warm-up-time 1 --measurement-time 2 --sample-size 20)
fi

case "${MODE}" in
    save)
        CMD+=(--save-baseline "${BASELINE}")
        ;;
    compare)
        CMD+=(--baseline "${BASELINE}")
        ;;
    quick)
        ;;
esac

if [[ "${DRY_RUN}" == "1" ]]; then
    printf '%s\n' "${CMD[*]}"
    exit 0
fi

"${CMD[@]}"
