"""Reverse local dependencies select only affected workspace owners."""

import unittest

from scripts.ci.affected_consumers import affected


class ConsumerTests(unittest.TestCase):
    def test_reverse_closure_and_unrelated_package(self):
        packages = [
            {"id": "core", "name": "alopex-core", "dependencies": []},
            {"id": "sql", "name": "alopex-sql", "dependencies": [{"name": "alopex-core", "path": "/repo/crates/alopex-core"}]},
            {"id": "cli", "name": "alopex-cli", "dependencies": [{"name": "alopex-sql", "path": "/repo/crates/alopex-sql"}]},
            {"id": "plugin", "name": "alopex-fts-japanese", "dependencies": []},
        ]
        metadata = {"packages": packages, "workspace_members": [item["id"] for item in packages]}
        self.assertEqual(affected(metadata, ["alopex-sql"]), ["alopex-cli", "alopex-sql"])
        self.assertEqual(affected(metadata, ["alopex-core"]), ["alopex-cli", "alopex-core", "alopex-sql"])
        self.assertEqual(affected(metadata, ["alopex-fts-japanese"]), ["alopex-fts-japanese"])
        with self.assertRaisesRegex(ValueError, "outside workspace"):
            affected(metadata, ["unknown"])


if __name__ == "__main__":
    unittest.main()
