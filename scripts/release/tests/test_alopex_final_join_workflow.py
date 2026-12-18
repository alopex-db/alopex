#!/usr/bin/env python3
"""Static contract tests for the required Alopex/Python release join."""

from pathlib import Path
import unittest
import re


ROOT = Path(__file__).resolve().parents[3]
WORKFLOW = ROOT / ".github/workflows/alopex-py-release.yml"


class FinalJoinWorkflowTests(unittest.TestCase):
    @staticmethod
    def job(text, name):
        remainder = text.split(f"  {name}:\n", maxsplit=1)[1]
        return re.split(r"^  [a-z][a-z0-9_-]*:\n", remainder, maxsplit=1, flags=re.M)[0]

    def test_final_join_is_required_after_public_surfaces(self) -> None:
        text = WORKFLOW.read_text(encoding="utf-8")
        block = self.job(text, "final-release-join")
        self.assertIn("needs: [core-closure, publish-pypi, github-release]", block)
        self.assertIn("contents: read", block)
        self.assertIn("actions: read", block)
        self.assertIn('actions/runs/${CORE_RUN_ID}', block)
        self.assertIn('actions/runs/${CORE_RUN_ID}/jobs?per_page=100', block)
        self.assertIn("Publish qualified crate archives to crates.io", block)
        self.assertIn("Create stable GitHub Release", block)
        self.assertIn("CORE_RUN_HEAD_SHA", block)
        self.assertIn("CORE_RUN_ID: ${{ inputs.core_run_id }}", block)
        self.assertIn("bash scripts/release/verify-release/run.sh --verify-join", block)
        self.assertIn('parser-assets-v${VERSION}.json', block)
        self.assertIn('parser-vendor-manifest-v${VERSION}.json', block)
        self.assertIn('f"parser-assets-v{version}.json"', block)
        self.assertIn('f"parser-vendor-manifest-v{version}.json"', block)
        self.assertIn('test "${core_tag_sha}" = "${python_tag_sha}"', block)
        self.assertNotIn("origin/main", block)

    def test_join_does_not_use_unbound_latest_run_or_rebuild(self) -> None:
        text = WORKFLOW.read_text(encoding="utf-8")
        block = self.job(text, "final-release-join")
        self.assertNotIn("--branch main --limit 1", block)
        self.assertNotIn("cargo publish", block)
        self.assertNotIn("maturin build", block)

    def test_dispatch_runs_from_the_python_tag(self) -> None:
        text = WORKFLOW.read_text(encoding="utf-8")
        self.assertIn("workflow_dispatch:", text)
        self.assertIn("core_run_id:", text)
        self.assertIn("source_ref:", text)
        self.assertNotIn("target_sha:", text)
        self.assertNotIn("release_tag:", text)
        self.assertNotIn("repair_forward:", text)
        self.assertIn("ref: ${{ needs.core-closure.outputs.source_sha }}", text)
        self.assertIn('PYTHON_HEAD_SHA="$(git rev-parse HEAD)"', text)
        self.assertIn("PYTHON_TAG_NAME: ${{ inputs.source_ref || github.ref_name }}", text)
        self.assertIn("PYTHON_HEAD_SHA=%s", text)

    def test_python_head_sha_is_exported_from_the_tag(self) -> None:
        text = WORKFLOW.read_text(encoding="utf-8")
        block = text.split(
            "      - name: Resolve exact core and Python workflow identities",
            maxsplit=1,
        )[1].split(
            "      - name: Download the immutable parser envelope",
            maxsplit=1,
        )[0]
        self.assertIn(
            "printf 'PYTHON_HEAD_SHA=%s\\n' \"${PYTHON_HEAD_SHA}\" >> \"${GITHUB_ENV}\"",
            block,
        )

    def test_release_has_no_repair_prepare_job(self) -> None:
        text = WORKFLOW.read_text(encoding="utf-8")
        self.assertNotIn("prepare-repair-release", text)
        self.assertNotIn("repair_forward", text)
        self.assertNotIn("prepare-python-repair", text)
        for job in ("linux", "macos", "windows", "sdist"):
            job_block = text.split(f"  {job}:", maxsplit=1)[1]
            self.assertIn("needs: [core-closure]", job_block.split("    steps:", maxsplit=1)[0])

    def test_join_records_independent_core_and_python_identities(self) -> None:
        text = WORKFLOW.read_text(encoding="utf-8")
        block = self.job(text, "final-release-join")
        self.assertIn('"core_tag": {"name": f"v{version}", "peeled_sha": core_sha}', block)
        self.assertIn('"python_tag": {"name": f"alopex-py-v{version}", "peeled_sha": python_sha}', block)
        self.assertIn('"python_descends_from_core": True', block)

    def test_python_release_requires_explicit_core_dispatch(self) -> None:
        text = WORKFLOW.read_text(encoding="utf-8")
        trigger = text.split("  workflow_dispatch:", maxsplit=1)[0]
        self.assertNotIn("push:", trigger)
        self.assertIn("core release dispatches", trigger)

    def test_public_verifier_is_detached_from_python_publish(self) -> None:
        text = WORKFLOW.read_text(encoding="utf-8")
        self.assertNotIn("verify-public-release:", text)

    def test_primary_wheel_targets_retarget_parser_pins_from_release_manifest(self) -> None:
        text = WORKFLOW.read_text(encoding="utf-8")
        text = "\n".join(self.job(text, name) for name in ("linux", "macos", "windows"))
        self.assertEqual(text.count("ref: ${{ github.sha }}"), 3)
        self.assertEqual(text.count("path: .release-tools"), 3)
        self.assertEqual(
            text.count(
                "python .release-tools/scripts/release/retarget_python_parser_source.py"
            ),
            3,
        )
        self.assertEqual(
            text.count(
                "--vendor-dir crates/alopex-sql/nim-sql-parser/vendor"
            ),
            3,
        )
        self.assertNotIn(
            "--vendor-manifest crates/alopex-sql/nim-sql-parser/vendor/",
            text,
        )
        self.assertEqual(text.count("name: Resolve source release version"), 3)
        self.assertEqual(text.count('core_tag="${{ inputs.core_tag }}"'), 3)
        self.assertEqual(text.count('echo "CORE_TAG=${core_tag:-v${version}}"'), 3)
        self.assertGreaterEqual(
            text.count('parser-vendor-manifest-v${ALOPEX_VERSION}.json'), 3
        )

    def test_delivery_builds_pin_maturin_and_repair_macos_dylibs(self) -> None:
        text = WORKFLOW.read_text(encoding="utf-8")
        from scripts.release import bounded_maturin

        for kind in ("linux", "macos", "windows", "sdist"):
            self.assertIn(f"bounded_maturin.py --kind {kind}", text)
            env = bounded_maturin.action_environment(kind, "123-1")
            self.assertEqual(env["INPUT_MATURIN-VERSION"], "1.14.1")
        self.assertIn("--auditwheel repair", bounded_maturin.PROFILES["macos"][1])

    def test_sdist_stages_source_without_native_vendor_directories(self) -> None:
        text = WORKFLOW.read_text(encoding="utf-8")
        block = text.split("  sdist:", maxsplit=1)[1].split("  candidate-release:", maxsplit=1)[0]
        self.assertIn("Remove native parser vendor files from sdist staging", block)
        self.assertIn("find crates/alopex-sql/nim-sql-parser/vendor", block)
        self.assertIn("-type d -exec rm -rf {} +", block)

    def test_github_release_uses_the_python_tag(self) -> None:
        text = WORKFLOW.read_text(encoding="utf-8")
        block = text.split("  github-release:", maxsplit=1)[1].split("  final-release-join:", maxsplit=1)[0]
        self.assertIn("tag_name: ${{ inputs.source_ref || github.ref_name }}", block)


if __name__ == "__main__":
    unittest.main()
