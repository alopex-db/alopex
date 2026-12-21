from __future__ import annotations

import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


class BuildResponsibilityContractTests(unittest.TestCase):
    def read(self, relative: str) -> str:
        return (ROOT / relative).read_text(encoding="utf-8")

    def test_pr_ci_assigns_each_platform_suite_to_one_owner(self) -> None:
        workflow = self.read(".github/workflows/ci.yml")
        compatibility_test = workflow.split("  test:\n", 1)[1].split(
            "\n  coverage:", 1
        )[0]
        build = workflow.split("  build:\n", 1)[1].split(
            "\n  v08-release-gate:", 1
        )[0]
        current = workflow.split("  v08-release-gate:\n", 1)[1].split(
            "\n  ci-success:", 1
        )[0]

        self.assertIn("- os: macos-latest\n            rust: stable", compatibility_test)
        self.assertIn("- os: ubuntu-latest\n            rust: beta", compatibility_test)
        self.assertNotIn("os: [ubuntu-latest, macos-latest, windows-latest]", compatibility_test)
        self.assertNotIn("name: Run doc tests", compatibility_test)
        self.assertIn("scripts/ci/run_with_metrics.py", compatibility_test)
        self.assertIn("Publish compatibility build metrics to job summary", compatibility_test)
        self.assertNotIn("upload-artifact", compatibility_test)
        self.assertIn("os: [ubuntu-latest, macos-latest, windows-latest]", build)
        self.assertIn("- os: ubuntu-latest\n            rust_suite: full", current)
        self.assertIn("rust_suite: full", current)
        self.assertNotIn("windows-latest", current)
        self.assertNotIn("windows-smoke", current)
        self.assertIn(
            "ALOPEX_CURRENT_RUST_SUITE: ${{ matrix.rust_suite }}", current
        )
        self.assertNotIn("Run v0.7 baseline gate", current)

        extension = current.split(
            "- name: Build Python extension for v0.8 gate", 1
        )[1].split("- name: Run v0.8 release gate", 1)[0]
        self.assertNotIn("if: runner.os == 'Windows'", extension)
        self.assertIn("scripts/ci/run_with_metrics.py", extension)

    def test_current_surface_runs_the_workspace_suite_once_with_metrics(self) -> None:
        verifier = self.read("crates/alopex-tools/v08/verify-v08-surfaces.sh")

        self.assertEqual(verifier.count("cargo test "), 1)
        self.assertIn("--workspace", verifier)
        self.assertIn("--timings", verifier)
        self.assertIn("scripts/ci/run_with_metrics.py", verifier)
        self.assertIn('case "${ALOPEX_CURRENT_RUST_SUITE:-full}"', verifier)
        full_suite = verifier.split("    full)", 1)[1].split(";;", 1)[0]
        self.assertIn("--workspace --features lane_ci", full_suite)
        self.assertNotIn("windows-smoke", verifier)
        for duplicate_selector in (
            "--test distributed_read_http",
            "--test streaming_contract",
            "cargo test --doc",
        ):
            self.assertNotIn(duplicate_selector, verifier)

    def test_historical_gates_are_independent_scheduled_owners(self) -> None:
        compatibility = self.read(".github/workflows/compatibility.yml")
        v07 = self.read("scripts/release/v07_gate.sh")

        self.assertIn("workflow_dispatch:", compatibility)
        self.assertIn("schedule:", compatibility)
        self.assertNotIn("historical-parser:", compatibility)
        self.assertIn("historical-contract:", compatibility)
        self.assertIn("Build and test historical parser in this job", compatibility)
        self.assertIn("current-windows-full:", compatibility)
        self.assertIn("gate: [v06, v07]", compatibility)
        # Only the Windows overflow acceptance chain still uploads artifacts
        # (residual); the historical parser is built in the contract job.
        self.assertNotIn("actions/download-artifact", compatibility)
        self.assertNotIn("actions/cache@v3", compatibility)
        self.assertIn("version: v0.15.0", compatibility)
        self.assertNotIn("version: latest", compatibility)
        self.assertIn(
            "CARGO_TARGET_DIR: ${{ github.workspace }}/target/historical-${{ matrix.gate }}",
            compatibility,
        )
        native = compatibility.split("  native:\n", 1)[1].split("\n  wasm:", 1)[0]
        wasm = compatibility.split("  wasm:\n", 1)[1]
        for job in (native, wasm):
            self.assertIn("github.event_name == 'push'", job)
            self.assertIn("needs.domain-scope.outputs.product == 'true'", job)
        windows_full = compatibility.split("  current-windows-full:\n", 1)[1].split(
            "\n  native:", 1
        )[0]
        self.assertIn("runs-on: windows-latest", windows_full)
        self.assertIn("cargo test --workspace --features lane_ci", windows_full)
        self.assertIn("scripts/ci/run_with_metrics.py", windows_full)
        self.assertIn(
            'echo "VIRTUAL_ENV=$venv_root" >> "$GITHUB_ENV"', windows_full
        )
        self.assertIn('"$venv_python" -m pip install "numpy<2"', windows_full)
        self.assertIn('echo "PYTHONPATH=$python_site" >> "$GITHUB_ENV"', windows_full)
        self.assertNotIn("V07_GATE_RUN_V06", v07)
        self.assertNotIn("scripts/release/v06_gate.sh", v07)
        self.assertNotIn("cargo clean --profile dev", v07)
        self.assertNotIn("cargo fmt", v07)
        self.assertNotIn("cargo clippy", v07)
        main = v07.split("main() {", 1)[1]
        self.assertLess(
            main.index('if [[ "${1:-}" == "--workflow-contract-only" ]]'),
            main.index("configure_python_environment"),
        )

    def test_test_profile_reduces_debug_artifact_generation(self) -> None:
        workspace = self.read("Cargo.toml")
        profile = workspace.split("[profile.test]", 1)[1].split("\n[", 1)[0]
        self.assertIn('debug = "line-tables-only"', profile)

    def test_ci_publishes_owner_metrics_and_final_gate_is_status_only(self) -> None:
        workflow = self.read(".github/workflows/ci.yml")
        current = workflow.split("  v08-release-gate:\n", 1)[1].split(
            "\n  ci-success:", 1
        )[0]
        final = workflow.split("  ci-success:\n", 1)[1]

        self.assertIn("Publish current implementation build metrics to job summary", current)
        self.assertNotIn("upload-artifact", current)
        self.assertNotIn("cargo test", final)
        self.assertNotIn("cargo build", final)


if __name__ == "__main__":
    unittest.main()
