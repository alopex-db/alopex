"""Focused contract test for offline Japanese distribution notices."""
import importlib.util
from pathlib import Path
import tempfile
import tarfile
import unittest


PLUGIN = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("package_offline", PLUGIN / "package_offline.py")
PACKAGE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PACKAGE)


class PackageOfflineTest(unittest.TestCase):
    def test_archive_contains_verbatim_lindera_mit_notice_and_all_members(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            library = root / "plugin.dylib"
            library.write_bytes(b"test plugin")
            dictionary = root / "ipadic"
            dictionary.mkdir()
            for name in PACKAGE.DICTIONARY_FILES:
                (dictionary / name).write_bytes(name.encode())
            archive = root / "bundle.tar.gz"
            PACKAGE.package(library, dictionary, archive)
            with tarfile.open(archive, "r:gz") as result:
                members = {member.name: result.extractfile(member).read() for member in result.getmembers()}
            expected_members = {
                library.name,
                "licenses/IPADIC-COPYING",
                "licenses/Lindera-MIT",
                "licenses/Apache-2.0",
                *(f"ipadic/{name}" for name in PACKAGE.DICTIONARY_FILES),
            }
            self.assertEqual(set(members), expected_members)
            self.assertEqual(members["licenses/Lindera-MIT"], (PLUGIN / "licenses/Lindera-MIT").read_bytes())
            self.assertTrue(members["licenses/Lindera-MIT"].startswith(b"MIT License\n"))


if __name__ == "__main__":
    unittest.main()
