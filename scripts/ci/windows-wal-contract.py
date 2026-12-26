"""Run the existing release build and tiny Windows WAL contracts serially.

UC-V0817-682-WAL-PUBLIC-GATE-01 (fixed 2026-12-09): a release operator runs
the hosted Windows WAL contract phase against this checkout; the runner returns
per-command logs and fails if the public overflow integration set is not exactly
the reviewed ten successful cases. Test names/counts are inputs from Cargo's
runner output; malformed, missing, duplicated, ignored, filtered, or failed
cases fail closed. Acceptance: the named retained-directory-after-GC regression
appears once, all ten tests pass, and failed/ignored/measured/filtered are zero.
This gate does not assert that Windows execution occurred on another platform.

Hosted Windows only; not a self-hosted/WSL inventory substitute. Additional
storage is bounded to 20 GB per command, 40 GB host stop, using one target.
Build, WAL/LSM, and HNSW phases share one target but have separate workflow
deadlines. Test-binary compilation counts against its owning phase's deadline.
Artifacts contain source identity and raw results; the workflow removes target
after retaining those results. No durability/power-loss claim for the writer.
"""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from windows_wal_console import print_log_tail

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--phase", required=True,
                    choices=("build", "wal-contracts", "hnsw-contracts"))
args = parser.parse_args()

repo = Path(__file__).resolve().parents[2]
output = repo / "artifacts/windows-wal"
output.mkdir(parents=True, exist_ok=True)
if sys.platform != "win32" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
    raise SystemExit("requires an inventoried, isolated GitHub-hosted Windows runner")
os.environ["CARGO_TARGET_DIR"] = str(repo / "target")
identity = {"sha": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
            "tree": subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], text=True).strip(),
            "run_id": os.environ.get("GITHUB_RUN_ID"),
            "attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
            "platform": sys.platform,
            "writer_supported": True,
            "lowlevel_wal_writer_supported": True,
            "lsm_file_publication_supported": True}
(output / "source.json").write_text(json.dumps(identity, indent=2), encoding="utf-8")
commands = [
    ("release-build", ["cargo", "build", "--release", "--locked", "--all-features"]),
    ("readonly-recovery", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                           "--lib", "lsm::wal::overflow::recovery_portability_tests::"]),
    ("spool-codec", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                     "--lib", "lsm::wal::spool::tests::"]),
    ("lowlevel-writer", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                          "--lib", "lsm::wal::overflow::tests::"]),
    ("windows-publication", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                        "--lib", "lsm::wal::overflow::windows_tests::"]),
    ("lsm-publication", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                         "--lib", "lsm::publication_tests::"]),
    ("container-fence", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                        "--lib", "lsm::overflow::fence_tests::"]),
    ("large-container-reopen", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                                "--lib", "lsm::overflow::windows_reopen_tests::windows_fences_and_reopens_container_above_old_default_copy_budget",
                                "--", "--exact"]),
    ("staging-recovery", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                         "--lib", "storage::publication::staging::tests::"]),
    ("activation-staging", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                         "--lib", "lsm::wal::overflow::activation_staging_tests::"]),
    ("overflow-garbage", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                         "--lib", "lsm::wal::overflow::garbage::tests::"]),
    ("overflow-lifecycle", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                         "--lib", "lsm::overflow::lifecycle_tests::"]),
    ("inline-lifecycle", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                          "--lib", "lsm::overflow::inline_lifecycle_tests::"]),
    ("publication-boundaries", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                                "--lib", "lsm::overflow::publication_acceptance::", "--",
                                "--skip", "lsm::overflow::publication_acceptance::child"]),
    ("public-overflow", ["cargo", "test", "--release", "--locked", "-p", "alopex-embedded",
                         "--test", "wal_overflow"]),
    ("public-journal", ["cargo", "test", "--release", "--locked", "-p", "alopex-embedded",
                        "--test", "wal_overflow_journal"]),
    ("lsm-borrowed-journal", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                              "--lib", "lsm::journal_tests::"]),
    ("lsm-owned-journal", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                           "--lib", "kv::any::journal_tests::"]),
    ("lsm-public-journal", ["cargo", "test", "--release", "--locked", "-p", "alopex-embedded",
                            "--test", "lsm_journal_before_images"]),
    ("directory-publication", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                        "--lib", "storage::publication::directories::tests::"]),
    ("memory-snapshots", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                           "--test", "memory_snapshot_overwrite"]),
    ("hnsw-transaction-snapshots", ["cargo", "test", "--release", "--locked", "-p", "alopex-embedded",
                                     "--test", "hnsw_transaction_cache"]),
    ("hnsw-cold-publication", ["cargo", "test", "--release", "--locked", "-p", "alopex-embedded",
                               "--test", "hnsw_cold_publication"]),
    ("hnsw-statistics", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                         "--lib", "vector::hnsw::stats::tests"]),
    ("hnsw-two-index-eviction", ["cargo", "test", "--release", "--locked", "-p", "alopex-embedded",
                                "--test", "hnsw_two_index_eviction"]),
    ("hnsw-savepoint-cache", ["cargo", "test", "--release", "--locked", "-p", "alopex-embedded",
                              "--test", "hnsw_savepoint_cache"]),
    ("hnsw-begin-cache", ["cargo", "test", "--release", "--locked", "-p", "alopex-embedded",
                          "--lib", "hnsw_begin_tests"]),
    ("hnsw-scoring-dispatch", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                               "--lib", "vector::hnsw::graph::scoring_dispatch_tests::layer_scoring_matches_dynamic_distance_bits_order_and_statistics",
                               "--", "--exact"]),
    ("hnsw-cosine-kernel", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                           "--lib", "vector::hnsw::cosine::tests", "--", "--show-output"]),
    ("hnsw-copy-on-write", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                            "--lib", "vector::hnsw::cow::tests"]),
    ("hnsw-dirty-writes", ["cargo", "test", "--release", "--locked", "-p", "alopex-core",
                           "--lib", "vector::hnsw::tests::dirty_write_tests"]),
]
for name, command in commands:
    phase = ("build" if name == "release-build" else
             "hnsw-contracts" if name.startswith("hnsw-") else "wal-contracts")
    if phase != args.phase:
        continue
    print(f"Starting {name}", flush=True)
    with (output / (name + ".log")).open("w", encoding="utf-8") as log:
        result = subprocess.run([sys.executable, str(repo / "scripts/compatibility/storage.py"),
                                 "--log", str(output / "storage.jsonl"),
                                 "--additional-bytes", "20000000000", "--", *command],
                                cwd=repo, stdout=log, stderr=subprocess.STDOUT)
    contents = (output / (name + ".log")).read_text(encoding="utf-8")
    print_log_tail(contents)
    if result.returncode:
        raise SystemExit(result.returncode)
    named_tests = {
        "hnsw-scoring-dispatch": ["vector::hnsw::graph::scoring_dispatch_tests::layer_scoring_matches_dynamic_distance_bits_order_and_statistics"],
        "hnsw-cosine-kernel": ["vector::hnsw::cosine::tests::" + suffix for suffix in (
            "batched_f64_query_and_fused_add_match_scalar_bits",
            "finite_vectors_match_scalar_bits",
            "known_scores_preserve_reduction_order_tails_and_clamping",
            "tails_unaligned_slices_and_zero_norm_preserve_bits",
        )],
    }
    if name in named_tests:
        expected = named_tests[name]
        summaries = re.findall(
            r"^test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored; (\d+) measured;",
            contents, re.M,
        )
        passed = re.findall(r"^test (\S+) \.\.\. ok\s*$", contents, re.M)
        if summaries != [("ok", str(len(expected)), "0", "0", "0")] or sorted(passed) != sorted(expected):
            raise SystemExit(f"{name}: expected native tests did not run")
    if name == "public-overflow":
        regression = (
            "failure_acceptance::independent_commit_observes_retained_directory_usage_after_gc"
        )
        summaries = re.findall(
            r"^test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored; "
            r"(\d+) measured; (\d+) filtered out(?:; finished in \d+(?:\.\d+)?s)?$",
            contents, re.M,
        )
        passed = re.findall(r"^test (\S+) \.\.\. ok\s*$", contents, re.M)
        expected = [
            "memory_mode_rejects_disk_overflow_options",
            "invalid_or_unsupported_overflow_open_does_not_create_storage",
            "invalid_overflow_budget_preserves_existing_file",
            "failure_acceptance::dropped_transaction_preserves_prior_commit_without_creating_spool",
            "public_overflow_creates_nested_ancestors_and_reopens",
            "failure_acceptance::commit_missing_spool_directory_returns_io_and_preserves_prior_commit",
            "failure_acceptance::commit_foreign_spool_path_returns_format_error_without_deleting_it",
            "public_sql_rows_and_unique_index_survive_overflow_commit_and_reopen",
            "failure_acceptance::explicit_rollback_preserves_prior_commit_without_creating_spool",
            regression,
        ]
        if (summaries != [("ok", "10", "0", "0", "0", "0")]
                or len(passed) != 10
                or sorted(passed) != sorted(expected)):
            raise SystemExit(f"{name}: expected exactly ten successful public tests")
    if name == "hnsw-cosine-kernel" and re.findall(r"^HNSW_COSINE_KERNEL=(avx|scalar)$", contents, re.M) not in (["avx"], ["scalar"]):
        raise SystemExit(f"{name}: runtime kernel evidence missing")
    if name == "lowlevel-writer":
        regression = "lsm::wal::overflow::tests::append_spool_rejects_retired_identity_without_mutation"
        if (re.findall(r"^test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored; (\d+) measured;", contents, re.M)
                != [("ok", "40", "0", "0", "0")]
                or len(re.findall(r"^test " + re.escape(regression) + r" \.\.\. ok\s*$", contents, re.M)) != 1):
            raise SystemExit(f"{name}: expected native tests did not run")
    required = {"readonly-recovery": "3 passed; 0 failed", "lowlevel-writer": "40 passed; 0 failed; 0 ignored",
                "spool-codec": "29 passed; 0 failed; 0 ignored",
                "windows-publication": "5 passed; 0 failed", "lsm-publication": "12 passed; 0 failed",
                "container-fence": "11 passed; 0 failed", "directory-publication": "8 passed; 0 failed",
                "large-container-reopen": "1 passed; 0 failed; 0 ignored",
                "overflow-garbage": "17 passed; 0 failed", "overflow-lifecycle": "4 passed; 0 failed",
                "public-overflow": "10 passed; 0 failed; 0 ignored",
                "public-journal": "2 passed; 0 failed; 0 ignored",
                "lsm-borrowed-journal": "4 passed; 0 failed; 0 ignored",
                "lsm-owned-journal": "3 passed; 0 failed; 0 ignored",
                "lsm-public-journal": "1 passed; 0 failed; 0 ignored",
                "inline-lifecycle": "2 passed; 0 failed",
                "publication-boundaries": "12 passed; 0 failed; 0 ignored",
                "staging-recovery": "13 passed; 0 failed", "activation-staging": "4 passed; 0 failed",
                "memory-snapshots": "20 passed; 0 failed; 0 ignored",
                "hnsw-transaction-snapshots": "5 passed; 0 failed; 0 ignored",
                "hnsw-cold-publication": "21 passed; 0 failed; 0 ignored",
                "hnsw-statistics": "4 passed; 0 failed; 0 ignored",
                "hnsw-two-index-eviction": "6 passed; 0 failed; 0 ignored",
                "hnsw-savepoint-cache": "13 passed; 0 failed; 0 ignored",
                "hnsw-begin-cache": "11 passed; 0 failed; 0 ignored",
                "hnsw-copy-on-write": "11 passed; 0 failed; 0 ignored",
                "hnsw-dirty-writes": "17 passed; 0 failed; 0 ignored"}
    if name in required and required[name] not in contents:
        raise SystemExit(f"{name}: expected native tests did not run")
