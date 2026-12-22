"""Domain declarations are checked against real Git diffs, including renames."""

from pathlib import Path
import subprocess
import tempfile
import unittest

from scripts.ci.select_verification_domains import select
from scripts.ci.select_native_matrix import selected as native_matrix


class DomainSelectionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = Path(self.temp.name)
        self.git("init", "-q")
        self.put("crates/example/Cargo.toml", '[package]\nname = "example"\nversion = "0.1.0"\n')
        self.put("crates/private/Cargo.toml", '[package]\nname = "private"\nversion = "0.1.0"\npublish = false\n')
        self.put("crates/alopex-sql/Cargo.toml", '[package]\nname = "alopex-sql"\nversion = "0.1.0"\n')
        self.put("crates/alopex-py/Cargo.toml", '[package]\nname = "alopex-py"\nversion = "0.1.0"\n')
        self.put("plugins/alopex-fts-japanese/Cargo.toml", '[package]\nname = "alopex-fts-japanese"\nversion = "0.1.0"\n')
        self.put("docs/guide.md", "Guide\n")
        self.commit("baseline", "")
        self.base = self.git("rev-parse", "HEAD")

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.repo), *args], text=True).strip()

    def put(self, name, content):
        path = self.repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)

    def commit(self, message, domains):
        self.git("add", "-A")
        body = message + (f"\n\nVerification-Domains: {domains}" if domains else "")
        self.git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
                 "commit", "-qm", body)
        return self.git("rev-parse", "HEAD")

    def test_pr_template_is_owned_by_ci(self):
        self.put(".github/pull_request_template.md", "Work evidence\n")
        head = self.commit("PR template", "ci")
        self.assertEqual(select(self.repo, self.base, head)["domains"], ["ci"])

    def test_published_package_selects_owner_without_full_build(self):
        self.put("crates/example/src/lib.rs", "pub fn value() {}\n")
        head = self.commit("change package", "crate:example,product:example")
        result = select(self.repo, self.base, head)
        self.assertEqual(result["domains"], ["crate:example", "product:example"])
        self.assertEqual(result["packages"], ["example"])
        self.assertEqual(result["products"], ["example"])
        self.assertTrue(result["product"])
        self.assertTrue(result["rust_product"])

    def test_unpublished_package_and_docs_have_separate_owners(self):
        self.put("crates/private/src/lib.rs", "pub fn value() {}\n")
        self.put("docs/guide.md", "Updated guide\n")
        head = self.commit("change private harness and docs", "docs,harness")
        self.assertEqual(select(self.repo, self.base, head)["domains"], ["docs", "harness"])
        self.assertFalse(select(self.repo, self.base, head)["product"])

    def test_mixed_change_cannot_hide_package_under_process_tag(self):
        self.put("crates/example/src/lib.rs", "pub fn value() {}\n")
        self.put(".github/workflows/ci.yml", "name: CI\n")
        head = self.commit("mixed change", "ci")
        with self.assertRaisesRegex(ValueError, "domain tag mismatch"):
            select(self.repo, self.base, head)

    def test_unknown_path_blocks_even_when_declared_as_product(self):
        self.put("surprise/feature.rs", "fn main() {}\n")
        head = self.commit("unknown", "crate:example,product:example")
        with self.assertRaisesRegex(ValueError, "owner missing"):
            select(self.repo, self.base, head)

    def test_rename_checks_both_owners(self):
        self.git("mv", "docs/guide.md", "crates/example/guide.md")
        head = self.commit("move file", "crate:example,docs")
        self.assertEqual(select(self.repo, self.base, head)["domains"], ["crate:example", "docs"])

    def test_manifest_change_requires_build_domain(self):
        self.put("crates/example/Cargo.toml", '[package]\nname = "example"\nversion = "0.2.0"\n')
        head = self.commit("manifest", "build:example,crate:example,security")
        self.assertEqual(select(self.repo, self.base, head)["domains"], ["build:example", "crate:example", "security"])

    def test_disabling_publication_preserves_previous_product_owner(self):
        self.put("crates/example/Cargo.toml", '[package]\nname = "example"\nversion = "0.2.0"\npublish = false\n')
        head = self.commit("make package private", "build:example,crate:example,harness,security")
        self.assertEqual(select(self.repo, self.base, head)["domains"],
                         ["build:example", "crate:example", "harness", "security"])

    def test_rust_case_and_fixture_only_select_test_owner(self):
        self.put("crates/example/tests/case.rs", "#[test] fn case() {}\n")
        self.put("crates/example/tests/support/fixture.rs", "// fixture\n")
        head = self.commit("rust tests", "crate:example,harness:example,test:example")
        result = select(self.repo, self.base, head)
        self.assertEqual(result["tests"], ["example"])
        self.assertEqual(result["harnesses"], ["example"])
        self.assertEqual(result["packages"], ["example"])
        self.assertFalse(result["product"])

    def test_nim_source_and_test_only_have_distinct_roles(self):
        self.put("crates/alopex-sql/nim-sql-parser/src/parser.nim", "echo 1\n")
        source = self.commit("nim source", "crate:alopex-sql,product:nim-parser")
        self.assertTrue(select(self.repo, self.base, source)["nim_product"])
        self.assertEqual(select(self.repo, self.base, source)["packages"], [])
        self.base = source
        self.put("crates/alopex-sql/nim-sql-parser/tests/test_parser.nim", "echo 2\n")
        head = self.commit("nim test", "crate:alopex-sql,test:nim-parser")
        result = select(self.repo, self.base, head)
        self.assertFalse(result["product"])
        self.assertTrue(result["nim_owner"])
        self.assertFalse(result["owner"])
        self.assertFalse(result["nim_product"])
        self.assertFalse(native_matrix(self.repo, self.base, head, "refs/heads/main", "python"))
        self.assertFalse(native_matrix(self.repo, self.base, head, "refs/heads/main", "cli"))

    def test_nim_fixture_only_is_harness_owned(self):
        self.put("crates/alopex-sql/nim-sql-parser/tests/fixtures/input.json", "{}\n")
        head = self.commit("Nim test fixture", "crate:alopex-sql,harness:nim-parser")
        result = select(self.repo, self.base, head)
        self.assertEqual(result["harnesses"], ["nim-parser"])
        self.assertEqual(result["tests"], [])
        self.assertFalse(result["product"])

    def test_python_module_extension_test_and_harness_roles(self):
        self.put("crates/alopex-py/python/alopex/remote.py", "value = 1\n")
        source = self.commit("python module", "crate:alopex-py,product:alopex-py-python")
        self.assertTrue(select(self.repo, self.base, source)["python_product"])
        self.assertEqual(select(self.repo, self.base, source)["packages"], [])
        self.base = source
        self.put("crates/alopex-py/src/lib.rs", "pub fn value() {}\n")
        extension = self.commit("extension", "crate:alopex-py,product:alopex-py-extension")
        self.assertTrue(select(self.repo, self.base, extension)["python_product"])
        self.assertEqual(select(self.repo, self.base, extension)["packages"], ["alopex-py"])
        self.base = extension
        self.put("crates/alopex-py/tests/test_remote.py", "def test_remote(): pass\n")
        self.put("crates/alopex-py/tests/conftest.py", "# fixture\n")
        head = self.commit("python tests", "crate:alopex-py,harness:alopex-py,test:alopex-py")
        result = select(self.repo, self.base, head)
        self.assertFalse(result["product"])
        self.assertTrue(result["python_owner"])
        self.assertEqual(result["packages"], [])
        self.assertFalse(native_matrix(self.repo, self.base, head, "refs/heads/main", "python"))

    def test_plugin_test_written_in_python_is_not_python_package(self):
        self.put("plugins/alopex-fts-japanese/tests/test_package_offline.py", "def test_package(): pass\n")
        head = self.commit("plugin test", "crate:alopex-fts-japanese,test:alopex-fts-japanese")
        result = select(self.repo, self.base, head)
        self.assertFalse(result["python_owner"])
        self.assertFalse(result["product"])

    def test_python_support_module_and_test_case_are_distinct(self):
        self.put("crates/alopex-py/tests/support/helper.py", "value = 1\n")
        support = self.commit("Python test helper", "crate:alopex-py,harness:alopex-py")
        self.assertEqual(select(self.repo, self.base, support)["harnesses"], ["alopex-py"])
        self.assertFalse(select(self.repo, self.base, support)["product"])
        self.base = support
        self.put("crates/alopex-py/tests/support/test_helper.py", "def test_helper(): pass\n")
        case = self.commit("Python support test", "crate:alopex-py,test:alopex-py")
        self.assertEqual(select(self.repo, self.base, case)["tests"], ["alopex-py"])

    def test_native_sources_select_only_affected_target_matrices(self):
        self.put("crates/alopex-sql/nim-sql-parser/src/parser.nim", "echo 1\n")
        nim = self.commit("native parser", "crate:alopex-sql,product:nim-parser")
        self.assertTrue(native_matrix(self.repo, self.base, nim, "refs/heads/main", "python"))
        self.assertTrue(native_matrix(self.repo, self.base, nim, "refs/heads/main", "cli"))
        self.base = nim
        self.put("crates/alopex-py/src/lib.rs", "pub fn value() {}\n")
        extension = self.commit("Python native extension", "crate:alopex-py,product:alopex-py-extension")
        self.assertTrue(native_matrix(self.repo, self.base, extension, "refs/heads/main", "python"))
        self.assertFalse(native_matrix(self.repo, self.base, extension, "refs/heads/main", "cli"))
        self.assertTrue(native_matrix(self.repo, self.base, extension,
                                      "refs/heads/integration/candidate", "cli"))

    def test_missing_trailer_rejected(self):
        self.put("docs/guide.md", "Updated guide\n")
        head = self.commit("docs without declaration", "")
        with self.assertRaisesRegex(ValueError, "trailer is required"):
            select(self.repo, self.base, head)

    def test_main_merge_reads_declaration_from_second_parent(self):
        main_branch = self.git("branch", "--show-current")
        self.git("checkout", "-qb", "feature")
        self.put("docs/guide.md", "Merged guide\n")
        self.commit("document change", "docs")
        self.git("checkout", "-q", main_branch)
        self.git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
                 "merge", "--no-ff", "-qm", "merge feature", "feature")
        merge = self.git("rev-parse", "HEAD")
        self.assertEqual(select(self.repo, self.base, merge)["domains"], ["docs"])

    def test_hnsw_harness_selects_bounded_contract_without_product(self):
        self.put("scripts/performance/phase_rss.py", "print('sample')\n")
        head = self.commit("harness", "harness")
        result = select(self.repo, self.base, head)
        self.assertTrue(result["hnsw_contract"])
        self.assertFalse(result["product"])


if __name__ == "__main__":
    unittest.main()
