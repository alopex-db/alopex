import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import check_changed as cc  # noqa: E402


def test_parse_diff_hunks():
    diff = (
        "diff --git a/crates/alopex-core/src/kv/memory.rs b/crates/alopex-core/src/kv/memory.rs\n"
        "--- a/crates/alopex-core/src/kv/memory.rs\n"
        "+++ b/crates/alopex-core/src/kv/memory.rs\n"
        "@@ -10,0 +11,3 @@ fn foo() {\n"
        "+line11\n"
        "+line12\n"
        "+line13\n"
        "@@ -40,2 +43,0 @@ fn bar() {\n"
        "-deleted\n"
        "@@ -90 +91 @@ fn baz() {\n"
        "+single\n"
    )
    hunks = cc.parse_diff_hunks(diff)
    assert hunks == {
        "crates/alopex-core/src/kv/memory.rs": [(11, 13), (91, 91)]
    }, hunks


def test_filter_clippy_diagnostics_scopes_to_changed_hunks(tmp_path: Path = Path("/tmp/alopex-test-root")):
    changed_hunks = {
        "crates/alopex-core/src/kv/memory.rs": [(50, 60)],
    }
    lines = [
        # Warning in untouched file -> MUST be ignored
        json.dumps({
            "reason": "compiler-message",
            "message": {
                "level": "warning",
                "code": {"code": "clippy::needless_collect"},
                "rendered": "warning: untouched file",
                "spans": [{"file_name": "crates/alopex-core/src/lsm/mod.rs", "line_start": 10, "line_end": 10, "is_primary": True}],
            },
        }),
        # Warning in SAME file, but OUTSIDE changed hunk -> MUST be ignored
        json.dumps({
            "reason": "compiler-message",
            "message": {
                "level": "warning",
                "code": {"code": "clippy::needless_collect"},
                "rendered": "warning: untouched line in changed file",
                "spans": [{"file_name": "crates/alopex-core/src/kv/memory.rs", "line_start": 12, "line_end": 15, "is_primary": True}],
            },
        }),
        # Non-clippy compiler warning in changed hunk -> ignored
        json.dumps({
            "reason": "compiler-message",
            "message": {
                "level": "warning",
                "code": {"code": "dead_code"},
                "rendered": "warning: unused helper",
                "spans": [{"file_name": "crates/alopex-core/src/kv/memory.rs", "line_start": 55, "line_end": 55, "is_primary": True}],
            },
        }),
        # Clippy perf warning INSIDE changed hunk -> MUST be reported
        json.dumps({
            "reason": "compiler-message",
            "message": {
                "level": "warning",
                "code": {"code": "clippy::needless_collect"},
                "rendered": "warning: changed hunk perf issue",
                "spans": [{"file_name": "crates/alopex-core/src/kv/memory.rs", "line_start": 52, "line_end": 54, "is_primary": True}],
            },
        }),
        # Error anywhere -> MUST be reported
        json.dumps({
            "reason": "compiler-message",
            "message": {
                "level": "error",
                "rendered": "error[E0001]: broken build",
                "spans": [{"file_name": "crates/alopex-core/src/other.rs", "line_start": 1, "line_end": 1, "is_primary": True}],
            },
        }),
    ]
    warnings, errors = cc.filter_clippy_diagnostics(lines, changed_hunks, tmp_path)
    assert warnings == ["warning: changed hunk perf issue"], warnings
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
