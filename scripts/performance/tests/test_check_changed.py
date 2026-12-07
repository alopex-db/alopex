import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import check_changed as cc  # noqa: E402


def test_filter_clippy_diagnostics_ignores_untouched_files(tmp_path: Path = Path("/tmp/alopex-test-root")):
    changed = {"crates/alopex-core/src/kv/memory.rs"}
    lines = [
        # Warning in untouched file -> MUST be ignored
        json.dumps({
            "reason": "compiler-message",
            "message": {
                "level": "warning",
                "rendered": "warning: untouched file warning",
                "spans": [{"file_name": "crates/alopex-core/src/lsm/mod.rs"}],
            },
        }),
        # Warning in changed file -> MUST be reported
        json.dumps({
            "reason": "compiler-message",
            "message": {
                "level": "warning",
                "rendered": "warning: changed file perf issue",
                "spans": [{"file_name": "crates/alopex-core/src/kv/memory.rs"}],
            },
        }),
        # Error anywhere -> MUST be reported
        json.dumps({
            "reason": "compiler-message",
            "message": {
                "level": "error",
                "rendered": "error[E0001]: broken build",
                "spans": [{"file_name": "crates/alopex-core/src/other.rs"}],
            },
        }),
    ]
    warnings, errors = cc.filter_clippy_diagnostics(lines, changed, tmp_path)
    assert warnings == ["warning: changed file perf issue"], warnings
    assert errors == ["error[E0001]: broken build"], errors


def test_group_files_by_crate_and_bench_hints():
    files = [
        "crates/alopex-core/src/kv/memory.rs",
        "crates/alopex-core/tests/perf_deterministic_regression.rs",
        "crates/alopex-tools/src/main.rs",
    ]
    grouped = cc.group_files_by_crate(files)
    assert grouped == {
        "alopex-core": [
            "crates/alopex-core/src/kv/memory.rs",
            "crates/alopex-core/tests/perf_deterministic_regression.rs",
        ]
    }
    hints = cc.suggest_microbenches(files)
    assert hints == [
        "bash scripts/performance/run-microbench.sh --crate alopex-core --bench lsm_kv_bench --mode quick"
    ]
