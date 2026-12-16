import tempfile
import unittest
from pathlib import Path

from scripts.ci.check_process_docs import check_document


class ProcessDocsCheckTest(unittest.TestCase):
    def test_broken_fixture_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            document = Path(directory) / "test.md"
            document.write_text("[missing](absent.md)  ")
            errors = check_document(document)
            self.assertEqual(3, len(errors))


if __name__ == "__main__":
    unittest.main()
