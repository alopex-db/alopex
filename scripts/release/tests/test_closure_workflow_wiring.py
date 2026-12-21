"""Check the decision boundary at each owner in the two release workflows."""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
OWNERS = {
    "release.yml": ["create-release", "package-crates", "record-candidate-manifest",
                    "promote-release", "publish-crate", "create-stable-release", "dispatch-python-release"],
    "alopex-py-release.yml": ["publish-pypi", "github-release", "intel-publish", "candidate-release"],
}


def job(text, owner):
    return re.split(r"^  [\w-]+:\n", text.split(f"  {owner}:\n", 1)[1], maxsplit=1, flags=re.M)[0]


class WorkflowWiring(unittest.TestCase):
    def test_each_publisher_consumes_prior_success_before_effects(self):
        for filename, owners in OWNERS.items():
            text = (ROOT / ".github/workflows" / filename).read_text()
            core = filename == "release.yml"
            self.assertEqual(text.count("live_gate.py"), int(core))
            upstream = "ci-gate" if core else "core-closure"
            for owner in owners:
                with self.subTest(owner=owner):
                    chunk = job(text, owner)
                    self.assertRegex(chunk, rf"needs: \[[^\]]*\b{upstream}\b")
                    self.assertIn(f"needs.{upstream}.outputs.closure", chunk)
                    self.assertIn("ref: ${{ env.RELEASE_TARGET_SHA }}" if core else "ref: ${{ needs.core-closure.outputs.source_sha }}", chunk)
                    self.assertNotIn("issues: read", chunk)
                    self.assertNotIn("continue-on-error:", chunk.split("frozen_closure.py")[0])
                    self.assertLess(chunk.index("frozen_closure.py"), chunk.index('>> "$GITHUB_ENV"', chunk.index("frozen_closure.py")))
                    for effect in ["uses: softprops/", "uses: pypa/", "gh release upload", "scripts/release/prepare-python-release.sh", "scripts/release/release_asset_retry.py"]:
                        if effect in chunk:
                            self.assertLess(chunk.index("frozen_closure.py"), chunk.index(effect))
            if core:
                gate = job(text, "ci-gate")
                self.assertIn("ref: main", gate)
                self.assertIn("set -euo pipefail", gate)
                self.assertLess(gate.index("live_gate.py"), gate.index("uses: actions/upload-artifact"))
                self.assertIn("pattern: alopex-*", job(text, "create-release"))
            else:
                reader = job(text, "core-closure")
                for required in ["run-id: ${{ inputs.core_run_id }}", ".github/workflows/release.yml", '.name == "Approved source evidence"', '.conclusion == "success"', '.head_branch == $tag', '.head_branch == "main"']:
                    self.assertIn(required, reader)

    def test_both_tag_paths_stop_before_tag_side_effects(self):
        for file, effect in [("safe-tag.sh", "FAILED=0"), ("prepare-python-release.sh", "git fetch --force")]:
            text = (ROOT / "scripts/release" / file).read_text()
            self.assertIn("set -euo pipefail", text)
            self.assertLess(text.index("RELEASE_TRUSTED_CONTROLLER:?"), text.index(effect))
