#!/usr/bin/env bash
set -euo pipefail

# The guard seals both exit statuses in one execution receipt. The public
# stress artifact has a fixed smoke-case inventory.
failed_stages=()
status=0
cargo test --locked --features test-hooks,lane_ci,lane_smoke --test 'stress_*' -- --test-threads=1 || { failed_stages+=(smoke_cargo_failed); status=1; }
if [[ ${RUN_NIGHTLY_STRESS:?} == true ]]; then
    export STRESS_LANE=nightly STRESS_STORAGE_MODE=both
    export STRESS_ARTIFACTS_DIR="" STRESS_REPORT_DIR=""
    log=$(mktemp)
    trap 'rm -f "$log"' EXIT
    cargo test --locked -p alopex-core --features test-hooks,lane_nightly \
        --test stress_recovery --test stress_error_injection --test stress_invalid_ops \
        --test stress_ddl_dml --no-fail-fast -- test_ --test-threads=1 | tee "$log" || {
        pipeline_status=("${PIPESTATUS[@]}")
        if (( pipeline_status[0] )); then failed_stages+=(nightly_cargo_failed); fi
        if (( pipeline_status[1] )); then failed_stages+=(nightly_log_failed); fi
        status=1
    }
    # Only scenario names match test_. Require a nonempty, unignored result
    # for each of the four binaries, including when libtest exits successfully.
    awk '/^test result:/ { suites++; passed += $4; if ($0 !~ /^test result: ok\. [1-9][0-9]* passed; 0 failed; 0 ignored;/) bad=1 }
         END { exit (suites != 4 || passed < 34 || bad) }' "$log" || { failed_stages+=(nightly_count_failed); status=1; }
fi
if (( status )) && [[ -n ${STRESS_SUITE_MARKERS:-} ]]; then
    (umask 077; set -C; printf '%s\n' "${failed_stages[@]}" > "$STRESS_SUITE_MARKERS")
fi
exit "$status"
