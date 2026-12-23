"""Check which ordinary CI jobs can select the Mac runner."""
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


class CandidateMacosRunnerContractTests(unittest.TestCase):
    def test_mac_build_cli_and_python_only(self):
        for workflow, job in (("ci", "build"), ("alopex-cli", "functional-tests"),
                              ("alopex-py", None)):
            source = (ROOT / f".github/workflows/{workflow}.yml").read_text()
            selectors = [line for line in source.splitlines() if '"alopex-macos"' in line]
            self.assertEqual(len(selectors), 1)
            self.assertIn("github.event.pull_request.head.repo.full_name == github.repository", selectors[0])
            self.assertIn("matrix.os == 'macos-latest'", selectors[0])
            if job:
                section = source.split(f"\n  {job}:\n", 1)[1].split("\n\n  ", 1)[0]
                self.assertIn(selectors[0], section)
