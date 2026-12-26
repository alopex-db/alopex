from __future__ import annotations

import re
import subprocess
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

        import json
        include = next(line for line in compatibility_test.splitlines() if "include:" in line)
        push, pr = map(json.loads, re.findall(r"'(\[.*?\])'", include))
        stable = {"os": "macos-latest", "rust": "stable"}
        self.assertIn("github.event_name == 'push'", include)
        self.assertEqual(pr, [stable])
        self.assertEqual(push, [stable, {"os": "ubuntu-latest", "rust": "beta"}])
        self.assertNotIn("os: [ubuntu-latest, macos-latest, windows-latest]", compatibility_test)
        self.assertNotIn("name: Run doc tests", compatibility_test)
        self.assertIn("scripts/ci/run_with_metrics.py", compatibility_test)
        self.assertIn("Record compatibility build metrics in job log", compatibility_test)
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

    def test_candidate_jobs_and_pr_gate_agree(self) -> None:
        workflow = self.read(".github/workflows/ci.yml")
        for job in ("clippy-beta", "coverage"):
            self.assertIn(f"  {job}:\n", workflow)
            self.assertIn("github.event_name == 'push'", workflow.split(
                f"  {job}:\n", 1
            )[1].split("    runs-on:", 1)[0])
        gate = workflow.split("      - name: Check all jobs passed", 1)[1]
        gate = gate.split("run: |", 1)[1]
        for event, result, receipt, fmt, succeeds in (
            ("pull_request", "skipped", "attested", "skipped", True),
            ("pull_request", "skipped", "sample-audit", "failure", False),
            ("pull_request", "skipped", "no-eligible-receipt", "skipped", False),
            ("pull_request", "skipped", "policy-change", "success", True),
            ("push", "success", "", "success", True),
            ("pull_request", "success", "attested", "success", True), ("push", "skipped", "", "success", False),
        ):
            def value(match):
                key = match[1]
                if key == "needs.scope.outputs.fmt_receipt":
                    return receipt
                if key == "needs.fmt.result":
                    return fmt
                if key == "github.event_name":
                    return event
                if key in ("needs.coverage.result", "needs.clippy-beta.result"):
                    return result
                if "outputs." in key:
                    return "true"
                return "success"
            script = re.sub(r"\$\{\{ (.*?) \}\}", value, gate)
            outcome = subprocess.run(["bash", "-c", script], capture_output=True)
            self.assertEqual(outcome.returncode == 0, succeeds, (event, result))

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
        self.assertIn("bash scripts/test-nim-parser.sh --backend host", compatibility)
        self.assertIn("historical-contract:", compatibility)
        self.assertIn("current-windows-full:", compatibility)
        self.assertIn("gate: [v06, v07]", compatibility)
        self.assertIn("sha256sum -c SHA256SUMS", compatibility)
        self.assertNotIn("actions/download-artifact@", compatibility)
        self.assertNotIn("actions/cache@v3", compatibility)
        self.assertIn("version=0.15.0", compatibility)
        self.assertIn(
            "sha256=c09f971ecaed9a2efc80fdcea7a00ef6b53c7fadc8c57d1f61b53a6aa66b668a",
            compatibility,
        )
        self.assertNotIn("version: v0.15.0", compatibility)
        self.assertNotIn("jetli/wasm-pack-action", compatibility)
        self.assertNotIn("version: latest", compatibility)
        self.assertIn(
            "CARGO_TARGET_DIR: ${{ github.workspace }}/target/historical-${{ matrix.gate }}",
            compatibility,
        )
        regular_event_guard = (
            "if: github.event_name == 'push' || github.event_name == 'pull_request'"
        )
        native = compatibility.split("  native:\n", 1)[1].split("\n  wasm:", 1)[0]
        wasm = compatibility.split("  wasm:\n", 1)[1]
        self.assertIn(regular_event_guard, native)
        self.assertIn("github.event_name == 'schedule'", wasm)
        self.assertNotIn(regular_event_guard, wasm)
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

    def test_ci_logs_owner_metrics_and_final_gate_is_status_only(self) -> None:
        workflow = self.read(".github/workflows/ci.yml")
        current = workflow.split("  v08-release-gate:\n", 1)[1].split(
            "\n  ci-success:", 1
        )[0]
        final = workflow.split("  ci-success:\n", 1)[1]

        self.assertIn("Record current implementation build metrics in job log", current)
        self.assertNotIn("actions/upload-artifact@", current)
        self.assertIn("scripts/ci/log-evidence.py", current)
        self.assertNotIn("cargo test", final)
        self.assertNotIn("cargo build", final)


if __name__ == "__main__":
    unittest.main()
