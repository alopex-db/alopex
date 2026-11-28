#!/usr/bin/env bash
set -euo pipefail

# The guard seals both exit statuses in one execution receipt. The public
# stress artifact has a fixed smoke-case inventory.
status=0
cargo test --locked --features test-hooks,lane_ci,lane_smoke --test 'stress_*' -- --test-threads=1 || status=1
if [[ ${RUN_NIGHTLY_STRESS:?} == true ]]; then
    export STRESS_LANE=nightly STRESS_STORAGE_MODE=both
    export STRESS_ARTIFACTS_DIR="" STRESS_REPORT_DIR=""
    log=$(mktemp)
    trap 'rm -f "$log"' EXIT
    cargo test --locked -p alopex-core --features test-hooks,lane_nightly \
        --test stress_recovery --test stress_error_injection --test stress_invalid_ops \
        --test stress_ddl_dml --no-fail-fast -- test_ --test-threads=1 | tee "$log" || status=1
    # Only scenario names match test_. Require a nonempty, unignored result
    # for each of the four binaries, including when libtest exits successfully.
    awk '/^test result:/ { suites++; passed += $4; if ($0 !~ /^test result: ok\. [1-9][0-9]* passed; 0 failed; 0 ignored;/) bad=1 }
         END { exit (suites != 4 || passed < 34 || bad) }' "$log" || status=1
fi
exit "$status"
