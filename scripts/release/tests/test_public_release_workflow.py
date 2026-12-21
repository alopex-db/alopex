from __future__ import annotations

import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]


class PublicReleaseWorkflowContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.text = (
            ROOT / ".github/workflows/public-release-verification.yml"
        ).read_text()
        cls.verify = cls.text.split("  verify:\n", 1)[1].split("  publish:\n", 1)[0]
        cls.publish = cls.text.split("  publish:\n", 1)[1].split(
            "  publish-vector-benchmark:\n", 1
        )[0]
        cls.publish += (
            ROOT / ".github/workflows/publish-public-report.yml"
        ).read_text()
        cls.dispatch_helper = (
            ROOT / "scripts/release/dispatch_docs_ingestion.py"
        ).read_text()

    def test_complete_scenarios_execute_after_exact_version_resolution(self):
        self.assertIn("workflow_call:", self.text)
        self.assertIn("workflow_dispatch:", self.text)
        self.assertIn('cron: "23 3 * * 1"', self.text)
        self.assertIn('python_tag="alopex-py-v${version}"', self.verify)
        self.assertIn('git rev-parse "${python_tag}^{commit}"', self.verify)
        self.assertIn('"${VERSION}" --native', self.verify)
        self.assertIn("scripts/compatibility/storage.py", self.verify)
        self.assertIn("--additional-bytes 18000000000", self.verify)
        self.assertIn("CARGO_TARGET_DIR: ${{ github.workspace }}/target", self.verify)
        self.assertIn("Remove regenerable verification outputs", self.verify)
        self.assertIn(
            "VECTOR_SCENARIO_OUTCOME: ${{ steps.vector_scenario.outcome }}", self.verify
        )

    def test_report_identity_and_transfer_follow_producing_attempt(self):
        self.assertIn(
            "report_attempt: ${{ steps.report_context.outputs.attempt }}", self.verify
        )
        self.assertIn(
            "report_attempt: ${{ needs.verify.outputs.report_attempt }}", self.publish
        )
        self.assertIn("REPORT_RUN_ATTEMPT=", self.publish)
        self.assertIn(
            'report_id="run-${REPORT_RUN_ID}-${REPORT_RUN_ATTEMPT}"', self.publish
        )
        self.assertIn(
            'branch="report/verify-release-v${VERSION}-${REPORT_RUN_ID}-${REPORT_RUN_ATTEMPT}"',
            self.publish,
        )

    def test_report_sender_dispatches_event_and_bounds_confirmation(self):
        self.assertIn(
            "if: ${{ always() && needs.validate-request.result == 'success' && needs.verify.result != 'cancelled' && inputs.baseline_run_id == '' && inputs.publication_run_id == '' && inputs.publication_recovery_run_id == '' }}",
            self.publish,
        )
        self.assertIn("report.py validate-report", self.publish)
        self.assertIn("for ext in md json; do", self.publish)
        self.assertIn('git add "${report_path}.md" "${report_path}.json"', self.publish)
        self.assertIn("refusing to overwrite immutable report", self.publish)
        self.assertIn("cmp -s", self.publish)
        self.assertIn("DOCS_REPO_TOKEN", self.publish)
        self.assertNotIn("docs-431-e2e", self.publish)
        self.assertIn("dispatch_docs_ingestion.py", self.publish)
        self.assertIn("timeout-minutes: 40", self.publish)
        self.assertIn("RECEIVER_WAIT_SECONDS = 1800", self.dispatch_helper)
        self.assertIn("receiver_id = wait_for_receiver(", self.dispatch_helper)
        self.assertIn('--run-id "${REPORT_RUN_ID}"', self.publish)
        self.assertIn('--run-attempt "${REPORT_RUN_ATTEMPT}"', self.publish)
        self.assertIn("--record-kind verification", self.publish)
        self.assertIn("raw.githubusercontent.com/${DOCS_REPOSITORY}/main/", self.publish)
        self.assertIn('for attempt in $(seq 1 20); do', self.publish)
        self.assertIn('sleep 15', self.publish)
        self.assertLess(self.publish.index("Dispatch docs ingestion"), self.publish.index("Wait for identical bytes"))
        self.assertLess(self.publish.index("Wait for identical bytes"), self.publish.index("Cleanup publication branch"))
        self.assertNotIn("git push --force", self.publish)

    def test_failure_bundle_is_retained_dispatched_and_confirmed_before_cleanup(self):
        fallback = self.text.split("  publish-publication-failure-report:\n", 1)[
            1
        ].split("  notify-publication-failure:\n", 1)[0]
        self.assertIn("release-verification-transfer/", fallback)
        self.assertNotIn("upload-artifact", fallback)
        self.assertIn("publication_failure.py prepare", fallback)
        self.assertIn('publication_failure.py" retain', fallback)
        self.assertIn("dispatch_docs_ingestion.py", fallback)
        self.assertIn('--run-id "$RUN_ID"', fallback)
        self.assertIn('--run-attempt "$ATTEMPT"', fallback)
        self.assertIn("--record-kind publication_failure", fallback)
        self.assertIn("Dispatch docs recovery and wait for receiver", fallback)
        self.assertIn('publication_failure.py" confirm', fallback)
        self.assertIn('publication_failure.py" cleanup', fallback)
        self.assertLess(fallback.index("Prepare separate failure record and bundle"), fallback.index("Retain immutable failure branch"))
        self.assertLess(fallback.index("Verify every public failure bundle byte"), fallback.index("Clean source branches only after public hash confirmation"))
        failure_job = self.text.split("  publish-publication-failure-report:\n", 1)[1].split(
            "  recover-publication:\n", 1
        )[0]
        self.assertIn("needs.validate-request.result == 'success'", failure_job)
        notification_job = self.text.split("  notify-publication-failure:\n", 1)[1].split(
            "  notify-scheduled-failure:\n", 1
        )[0]
        self.assertIn("needs.validate-request.result == 'success'", notification_job)
        self.assertIn("needs.publish.result == 'failure'", self.text)

    def test_retained_recovery_report_can_replay_without_product_verification(self):
        replay = self.text.split("  recover-publication:\n", 1)[1].split(
            "  notify-publication-failure:\n", 1
        )[0]
        self.assertIn("publication_recovery_run_id", self.text)
        self.assertIn("publication_recovery_destination", self.text)
        self.assertIn("default: candidate", self.text)
        self.assertIn('args+=(--run-id "${RUN_ID}" --run-attempt "${ATTEMPT}"', replay)
        self.assertIn("--record-kind publication_failure", replay)
        self.assertIn("release-verification-transfer/${RUN_ID}-${ATTEMPT}", replay)
        self.assertIn("mkdir -p retained-source-report", replay)
        self.assertIn("find retained-source-report -type f -name 'v*.json'", replay)
        self.assertIn('"${report_count}" == 1', replay)
        self.assertIn("identity.get(\"run_id\")", replay)
        self.assertIn("publication_failure.py prepare", replay)
        self.assertIn("--stage docs_ingestion", replay)
        self.assertIn("storage.jsonl", replay)
        self.assertIn('"${bundle_file_count}" == 4', replay)
        self.assertIn("exact four-file public bundle", replay)
        self.assertIn("publication_failure.py\" retain", replay)
        self.assertIn("dispatch_docs_ingestion.py\"", replay)
        self.assertIn("DOCS_REPO_TOKEN: ${{ secrets.DOCS_REPO_TOKEN }}", replay)
        self.assertIn("DOCS_BRANCH: ${{ needs.validate-request.outputs.docs_branch }}", replay)
        self.assertIn('args+=(--branch "${DOCS_BRANCH}" --failure-run-id "${RUN_ID}"', replay)
        self.assertIn("Dispatch docs recovery and wait for receiver", replay)
        self.assertIn("publication_failure.py\" confirm", replay)
        self.assertIn("publication_failure.py\" cleanup", replay)
        self.assertIn("RUN_ID: ${{ inputs.publication_recovery_run_id }}", replay)
        self.assertLess(replay.index("Verify every public recovery byte"), replay.index("Clean source branches only after exact public match"))
        self.assertIn('"fix/431-report-failure-ingest"', self.text)
        self.assertIn('"refs/heads/fix/v0817-431-current-ingestion"', self.text)
        self.assertIn("needs: validate-request", replay)
        self.assertIn("Record public docs main before branch recovery", replay)
        self.assertIn("Verify public docs main stayed unchanged", replay)
        self.assertNotIn("docs-431-e2e", self.text)
        self.assertNotIn("DOCS_E2E_REPO_TOKEN", self.text)
        self.assertNotIn("DOCS_BRANCH_E2E_TOKEN", self.text)
        self.assertLess(replay.index("Verify every public recovery byte"), replay.index("Verify public docs main stayed unchanged"))
        self.assertLess(replay.index("Verify public docs main stayed unchanged"), replay.index("Clean source branches only after exact public match"))
        verify = self.text.split("  verify:\n", 1)[1].split("  publish:\n", 1)[0]
        self.assertIn("inputs.publication_recovery_run_id == ''", verify)

    def test_report_json_and_markdown_keep_raw_logs_private(self):
        reporter = (ROOT / "scripts/release/verify-release/report.py").read_text()
        self.assertIn('"log_excerpt": []', reporter)
        self.assertIn('"diagnostics": []', reporter)
        self.assertIn('step.get("log_excerpt", []) != []', reporter)
        self.assertIn('step.get("diagnostics", []) != []', reporter)

    def test_serialized_registry_builds_share_target_and_clear_parser_overrides(self):
        script = (ROOT / "scripts/release/verify-release/run.sh").read_text()
        self.assertIn("CARGO_BUILD_JOBS=2", script)
        self.assertIn('VERIFY_TOOLS_TARGET="${CARGO_TARGET_DIR}"', script)
        self.assertIn(
            'cargo install alopex-cli --version "=${ALOPEX_VERSION}" --locked', script
        )
        self.assertIn(
            'cargo install alopex-server --version "=${ALOPEX_VERSION}" --locked',
            script,
        )
        self.assertIn("unset ALOPEX_SQL_PARSER_LIB_DIR", script)
        self.assertIn("--suite scenarios", script)
        self.assertIn('result["outcome"] != "success"', script)

    def test_resolved_python_tag_and_peeled_commit_own_report_identity(self) -> None:
        release = self.text.split("      - name: Resolve exact public version\n", 1)[
            1
        ].split("      - name: Verify exact public package availability\n", 1)[0]
        self.assertIn('python_tag="alopex-py-v${version}"', release)
        self.assertIn('"refs/tags/${python_tag}:refs/tags/${python_tag}"', release)
        self.assertIn('git rev-parse "${python_tag}^{commit}"', release)
        self.assertIn('--commit "${python_commit}" --tag "${python_tag}"', release)
        self.assertIn('if [[ "${GITHUB_REF_TYPE}" == tag ]]; then', release)
        self.assertIn('[[ "${GITHUB_REF_NAME}" == "${python_tag}" ]]', release)
        self.assertIn('[[ "${GITHUB_SHA}" == "${python_commit}" ]]', release)
        self.assertIn('provisional_report_root="${REPORT_ROOT}"', release)
        self.assertIn(
            'rm -f "${provisional_report_root}/vunknown.json" '
            '"${provisional_report_root}/vunknown.md"',
            release,
        )
        self.assertLess(
            release.index('echo "REPORT_COMMIT=${python_commit}"'),
            release.index('if [[ "${GITHUB_REF_TYPE}" == tag ]]; then'),
        )
        self.assertLess(
            release.index('rm -f "${provisional_report_root}/vunknown.json"'),
            release.index('if [[ "${GITHUB_REF_TYPE}" == tag ]]; then'),
        )
        self.assertNotIn(
            '--commit "${GITHUB_SHA}" --tag "${GITHUB_REF_NAME}"', self.text
        )

    def test_report_context_exists_before_failure_prone_steps(self) -> None:
        self.assertIn("- name: Initialize verification report context", self.text)
        self.assertIn("id: report_context", self.text)
        self.assertIn("report.py init", self.text)
        self.assertIn("id: availability", self.text)
        self.assertIn(
            "VERSION: ${{ steps.release.outputs.version || "
            "steps.report_context.outputs.version || 'unknown' }}",
            self.text,
        )

    def test_stable_delivery_only_imports_exact_sha_benchmark_evidence(self) -> None:
        benchmark = self.text.split("  publish-vector-benchmark:\n", 1)[1].split(
            "  publish-publication-failure-report:\n", 1
        )[0]
        self.assertIn("needs: [validate-request, verify, publish]", benchmark)
        self.assertIn("actions: read", benchmark)
        self.assertIn("PARITY_RUN_ID: ${{ inputs.parity_run_id || '' }}", benchmark)
        self.assertNotIn("actions/workflows/parity-performance.yml/runs", benchmark)
        self.assertIn("actions/runs/${PARITY_RUN_ID}", benchmark)
        self.assertIn('run.get("head_sha") != os.environ["SOURCE_COMMIT"]', benchmark)
        self.assertIn(
            'run.get("path") != ".github/workflows/parity-performance.yml"',
            benchmark,
        )
        self.assertNotIn("gh run download", benchmark)
        self.assertIn("no longer transferred as an Actions artifact", benchmark)
        self.assertIn("release_hnsw_evidence.py", benchmark)
        self.assertIn("--public-pair", benchmark)
        self.assertIn("already_published=true", benchmark)
        self.assertIn('report="reports/vector-benchmarks/v${VERSION}"', benchmark)
        self.assertIn("repository: alopex-db/docs", benchmark)
        self.assertIn('branch="report/vector-benchmark-v${VERSION}"', benchmark)
        self.assertIn(
            "[Vector benchmark reports](reports/vector-benchmarks/README.md)",
            benchmark,
        )
        self.assertIn("publish-vector-benchmarks.yml", benchmark)
        self.assertIn("candidate-benchmark.json", benchmark)
        self.assertIn('cmp -s "${REPORT_ROOT}/hnsw-diagnostic.json"', benchmark)
        self.assertIn("Wait for identical benchmark bytes on docs main", benchmark)
        self.assertIn("Cleanup benchmark publication branch", benchmark)
        self.assertNotIn("hnsw_v0811_contract.py", benchmark)
        self.assertNotIn("maturin", benchmark)
        self.assertNotIn("pip install", benchmark)


if __name__ == "__main__":
    unittest.main()
