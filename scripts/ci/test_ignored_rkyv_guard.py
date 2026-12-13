"""The ignored-advisory exception is valid only while rkyv is unreachable."""
import argparse
from pathlib import Path
import subprocess
import unittest

WORKFLOW=Path(__file__).resolve().parents[2]/'.github/workflows/trusted-security-audit.yml'

class IgnoredRkyvGuard(unittest.TestCase):
    def rejects(self, graph):
        source=WORKFLOW.read_text()
        line=next(line for line in source.splitlines() if 'grep -Eq' in line and 'rkyv' in line)
        pattern=line.split("'")[1]
        result=subprocess.run(['grep','-Eq',pattern],input=graph,text=True)
        self.assertIn(result.returncode,(0,1))
        return result.returncode==0

    def test_unreachable_dependency_allows_exception(self):
        self.assertFalse(self.rejects('alopex-core v0.8.17\nrust_decimal v1.42.1\n'))

    def test_reachable_dependency_requires_removing_exception(self):
        for version in ('0.7.46','0.7.47','0.8.16','0.8.17'):
            with self.subTest(version=version):
                self.assertTrue(self.rejects('alopex-core v0.8.17\nrkyv v'+version+'\n'))

    def test_full_graph_precedes_ignored_audit(self):
        source=WORKFLOW.read_text()
        graph="cargo tree --locked --workspace --all-features --target all --prefix none --format '{p}'"
        audit='cargo audit --file Cargo.lock --ignore RUSTSEC-2026-0235'
        self.assertIn(graph,source)
        self.assertLess(source.index(graph),source.index(audit))

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--workflow',type=Path,default=WORKFLOW)
    args,rest=parser.parse_known_args()
    WORKFLOW=args.workflow
    unittest.main(argv=[__file__,*rest])
