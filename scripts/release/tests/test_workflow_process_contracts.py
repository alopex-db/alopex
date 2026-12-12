from __future__ import annotations

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import workflow_process_contracts as contracts


class WorkflowProcessContractTests(unittest.TestCase):
    def test_rejects_pre_preflight_services_and_unpinned_image(self) -> None:
        wf = """
name: Required parity performance
jobs:
  performance:
    runs-on: ubuntu-24.04
    timeout-minutes: 360
    services:
      postgres:
        image: postgres:16.14
    steps:
      - uses: actions/checkout@v4
"""
        findings = contracts.audit_workflow_text(".github/workflows/parity-performance.yml", wf)
        rule_ids = {f.rule_id for f in findings}
        self.assertIn("NO_PRE_PREFLIGHT_SERVICES", rule_ids)
        self.assertIn("PINNED_CONTAINER_IMAGE_DIGEST", rule_ids)
        self.assertIn("LONG_JOB_EARLY_STOP_REQUIRED", rule_ids)

    def test_rejects_cms_and_raw_stress_uploads(self) -> None:
        wf = """
name: Stress Tests
jobs:
  stress:
    runs-on: ubuntu-latest
    timeout-minutes: 30
    steps:
      - uses: actions/upload-artifact@v4
        with:
          name: stress-reports
          path: |
            target/stress-reports
            export/private-evidence.cms
"""
        findings = contracts.audit_workflow_text(".github/workflows/stress-tests.yml", wf)
        self.assertEqual(
            [f.rule_id for f in findings],
            [
                "NO_PUBLIC_CMS_OR_RAW_STRESS_UPLOAD",
                "NO_PUBLIC_CMS_OR_RAW_STRESS_UPLOAD",
            ],
        )

    def test_rejects_adhoc_privilege_relaxation_in_any_workflow(self) -> None:
        wf = """
name: Test env
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - run: docker run --privileged --security-opt seccomp=unconfined alpine true
"""
        findings = contracts.audit_workflow_text(".github/workflows/test-env.yml", wf)
        self.assertEqual([f.rule_id for f in findings], ["NO_ADHOC_PRIVILEGE_RELAXATION"])

    def test_accepts_compliant_public_measurement_workflow(self) -> None:
        wf = """
name: Compliant parity performance
jobs:
  performance:
    runs-on: ubuntu-24.04
    timeout-minutes: 120
    steps:
      - name: Storage and security preflight with early_stop budget
        run: python3 scripts/check_stage_budget.py --early-stop
      - name: Start pinned peer
        run: echo "postgres@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
      - uses: actions/upload-artifact@v4
        with:
          name: parity-public
          path: |
            performance-public/hnsw-diagnostic.json
            performance-public/hnsw-diagnostic.md
"""
        findings = contracts.audit_workflow_text(".github/workflows/parity-performance.yml", wf)
        self.assertEqual(findings, [])

    def test_rejects_bare_bash_under_python_wrapper_in_windows_job(self) -> None:
        wf = """
name: Release
jobs:
  build-matrix:
    runs-on: ${{ matrix.os }}
    strategy:
      matrix:
        include:
          - os: ubuntu-latest
          - os: windows-latest
    steps:
      - name: Wrapped single-line bare bash
        run: |
          python scripts/compatibility/storage.py --log a.jsonl --additional-bytes 1000 -- bash scripts/build.sh
  windows-direct:
    runs-on: windows-latest
    steps:
      - name: Wrapped continuation bare bash
        run: |
          python scripts/release/release_storage.py --log b.jsonl -- \\
            bash -euo pipefail <<'EOF'
          echo hi
          EOF
"""
        findings = contracts.audit_workflow_text(".github/workflows/release.yml", wf)
        self.assertEqual(
            [f.rule_id for f in findings],
            [
                "WINDOWS_PYTHON_BARE_BASH_FORBIDDEN",
                "WINDOWS_PYTHON_BARE_BASH_FORBIDDEN",
            ],
        )

    def test_accepts_resolved_git_bash_and_non_windows_steps(self) -> None:
        wf = """
name: Release
jobs:
  build-matrix:
    runs-on: ${{ matrix.os }}
    strategy:
      matrix:
        include:
          - os: ubuntu-latest
          - os: windows-latest
    steps:
      - name: Resolved Git Bash on Windows
        run: |
          bash_bin="$(cygpath -w "${BASH:-/usr/bin/bash}" 2>/dev/null || command -v bash)"
          python scripts/compatibility/storage.py --log a.jsonl -- "$bash_bin" scripts/build.sh
      - name: Linux-only step may use bare bash
        if: ${{ !env.ACT && matrix.os == 'ubuntu-latest' }}
        run: |
          python scripts/compatibility/storage.py --log b.jsonl -- bash scripts/linux.sh
  linux-only:
    runs-on: ubuntu-latest
    steps:
      - name: Linux job may use bare bash
        run: |
          python scripts/compatibility/storage.py --log c.jsonl -- bash -euo pipefail <<'EOF'
          echo ok
          EOF
"""
        findings = contracts.audit_workflow_text(".github/workflows/release.yml", wf)
        self.assertEqual(findings, [])

    def test_repository_workflows_have_no_windows_bare_bash_violations(self) -> None:
        repo_root = Path(__file__).resolve().parents[3]
        findings = [
            f
            for f in contracts.audit_repository(repo_root)
            if f.rule_id == "WINDOWS_PYTHON_BARE_BASH_FORBIDDEN"
        ]
        self.assertEqual(findings, [])

    def test_pinned_native_pip_wheel_requires_setup_python(self) -> None:
        bad = """
name: Public verify
jobs:
  verify:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - run: python3 -m pip install --target /tmp/pkg numpy==2.2.1
"""
        findings = contracts.audit_workflow_text(".github/workflows/public-release-verification.yml", bad)
        self.assertEqual([f.rule_id for f in findings], ["PINNED_PIP_REQUIRES_SETUP_PYTHON"])

        good = """
name: Public verify
jobs:
  verify:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: '3.11'
      - run: python3 -m pip install --target /tmp/pkg numpy==2.2.1
"""
        self.assertEqual(
            contracts.audit_workflow_text(".github/workflows/public-release-verification.yml", good),
            [],
        )

    def test_repository_workflows_have_no_unpinned_python_for_pinned_wheels(self) -> None:
        repo_root = Path(__file__).resolve().parents[3]
        findings = [
            f
            for f in contracts.audit_repository(repo_root)
            if f.rule_id == "PINNED_PIP_REQUIRES_SETUP_PYTHON"
        ]
        self.assertEqual(findings, [])


if __name__ == "__main__":
    unittest.main()
