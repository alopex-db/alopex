import os
import subprocess
from pathlib import Path

SCRIPT_PATH = (
    Path(__file__).resolve().parents[1] / "run-microbench.sh"
)


def run_script(*args: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)
    return subprocess.run(
        ["bash", str(SCRIPT_PATH), *args],
        capture_output=True,
        text=True,
        env=merged_env,
        check=False,
    )


def test_dry_run_quick_default_fast():
    res = run_script("--crate", "alopex-core", "--bench", "lsm_kv_bench", "--dry-run")
    assert res.returncode == 0, res.stderr
    assert res.stdout.strip() == (
        "cargo bench -p alopex-core --bench lsm_kv_bench -- "
        "--warm-up-time 1 --measurement-time 2 --sample-size 20"
    )


def test_dry_run_save_and_compare_with_filter():
    save = run_script(
        "--crate", "alopex-core",
        "--bench", "hnsw_bench",
        "--filter", "hnsw_search",
        "--mode", "save",
        "--baseline", "pre",
        "--no-fast",
        "--dry-run",
    )
    assert save.returncode == 0, save.stderr
    assert save.stdout.strip() == (
        "cargo bench -p alopex-core --bench hnsw_bench -- hnsw_search --save-baseline pre"
    )

    cmp_res = run_script(
        "--crate", "alopex-core",
        "--bench", "hnsw_bench",
        "--filter", "hnsw_search",
        "--mode", "compare",
        "--baseline", "pre",
        "--dry-run",
    )
    assert cmp_res.returncode == 0, cmp_res.stderr
    assert cmp_res.stdout.strip() == (
        "cargo bench -p alopex-core --bench hnsw_bench -- "
        "hnsw_search --warm-up-time 1 --measurement-time 2 --sample-size 20 --baseline pre"
    )


def test_rejects_missing_required_args_and_invalid_mode():
    missing = run_script("--crate", "alopex-core")
    assert missing.returncode == 2
    assert "--crate and --bench are required" in missing.stderr

    invalid = run_script(
        "--crate", "alopex-core", "--bench", "hnsw_bench", "--mode", "bogus"
    )
    assert invalid.returncode == 2
    assert "--mode must be quick, save, or compare" in invalid.stderr

    missing_val = run_script("--crate", "alopex-core", "--bench")
    assert missing_val.returncode == 2
    assert "--bench requires a value" in missing_val.stderr
