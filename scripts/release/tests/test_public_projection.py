import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import publication_failure as failure
import publication_record as contract

class PublicProjection(unittest.TestCase):
    def bundle(self, root):
        record={'schema':contract.SCHEMA,'repository':'alopex-db/alopex','version':'0.8.17','run_id':'123','publication_attempt':1,'publisher_commit':'a'*40,'outcome':'failure','stage':'docs_ingestion','source_artifact':'release-verification-123-1','verification':None}
        prefix=contract.stem(record)
        blobs={prefix+'.json':(json.dumps(record)+'\n').encode(),prefix+'.md':contract.render(record)}
        for n,b in blobs.items():
            p=root/n;p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(b)
        return record,blobs

    def test_projection_ref_is_bound_to_exact_public_bytes(self):
        with tempfile.TemporaryDirectory() as t:
            record,blobs=self.bundle(Path(t));calls=[]
            def git(*args,**kw):
                import subprocess
                calls.append(args)
                return subprocess.CompletedProcess(args,2 if args[0]=='ls-remote' else 0,b'',b'')
            # Git mechanics are proved by a separate real local-Git rehearsal.
            before=Path.cwd()
            try:
                os.chdir(t)
                with patch.object(failure,'git',side_effect=git):branch=failure.retain(Path(t),projection=True)
            finally:
                os.chdir(before)
            self.assertTrue(branch.endswith('-public-'+contract.bundle_digest(blobs)))
            self.assertIn(('push','origin','HEAD:refs/heads/'+branch),calls)

    def test_cleanup_requires_explicit_old_ref_ownership(self):
        with tempfile.TemporaryDirectory() as t:
            self.bundle(Path(t))
            with self.assertRaisesRegex(ValueError,'ownership inventory'):
                failure.cleanup(Path(t),projection=True)

    def test_digest_changes_when_public_file_changes(self):
        self.assertNotEqual(contract.bundle_digest({'report.json':b'first'}),contract.bundle_digest({'report.json':b'second'}))
