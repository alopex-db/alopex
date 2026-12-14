"""The ignored-advisory exception is valid only while rkyv is unreachable."""

import argparse
import subprocess
import tempfile
import unittest
from pathlib import Path

WORKFLOW_DIR = Path(__file__).resolve().parents[2] / ".github/workflows"
WORKFLOWS = [WORKFLOW_DIR / "ci.yml", WORKFLOW_DIR / "trusted-security-audit.yml"]
GRAPH = "cargo tree --locked --workspace --all-features --target all --prefix none --format '{p}'"
AUDIT = "cargo audit --file Cargo.lock --ignore RUSTSEC-2026-0235"


class IgnoredRkyvGuard(unittest.TestCase):
    def check_graph(self, graph, expected_status):
        with tempfile.TemporaryDirectory() as directory:
            tree = Path(directory) / "tree.txt"
            tree.write_text(graph, encoding="utf-8")
            for workflow in WORKFLOWS:
                with self.subTest(workflow=workflow.name):
                    source = workflow.read_text(encoding="utf-8")
                    start = source.index("if grep -Eq", source.index(GRAPH))
                    end = source.index("\n          fi", start) + len("\n          fi")
                    self.assertLess(end, source.index(AUDIT, start))
                    guard = source[start:end]
                    result = subprocess.run(
                        [
                            "bash",
                            "-eu",
                            "-c",
                            'tree_file="$1"\n' + guard,
                            "guard",
                            str(tree),
                        ],
                        check=False,
                        capture_output=True,
                    )
                    self.assertEqual(result.returncode, expected_status)

    def test_unreachable_dependency_allows_exception(self):
        self.check_graph("alopex-core v0.8.17\nrust_decimal v1.42.1\n", 0)

    def test_reachable_dependency_stops_audit(self):
        for version in ("0.7.46", "0.7.47", "0.8.16", "0.8.17"):
            with self.subTest(version=version):
                self.check_graph(f"alopex-core v0.8.17\nrkyv v{version}\n", 1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--workflow", type=Path, action="append")
    args, rest = parser.parse_known_args()
    if args.workflow:
        WORKFLOWS = args.workflow
    unittest.main(argv=[__file__, *rest])
