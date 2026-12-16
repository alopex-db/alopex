"""Domain declarations are checked against real Git diffs, including renames."""

from pathlib import Path
import subprocess
import tempfile
import unittest

from scripts.ci.select_verification_domains import select


class DomainSelectionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = Path(self.temp.name)
        self.git("init", "-q")
        self.put("crates/example/Cargo.toml", '[package]\nname = "example"\nversion = "0.1.0"\n')
        self.put("crates/private/Cargo.toml", '[package]\nname = "private"\nversion = "0.1.0"\npublish = false\n')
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

    def test_published_package_selects_owner_without_full_build(self):
        self.put("crates/example/src/lib.rs", "pub fn value() {}\n")
        head = self.commit("change package", "crate:example")
        self.assertEqual(select(self.repo, self.base, head), {
            "domains": ["crate:example"], "packages": ["example"],
            "product": True, "security": False, "hnsw_contract": False,
        })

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
        head = self.commit("unknown", "crate:example")
        with self.assertRaisesRegex(ValueError, "owner missing"):
            select(self.repo, self.base, head)

    def test_rename_checks_both_owners(self):
        self.git("mv", "docs/guide.md", "crates/example/guide.md")
        head = self.commit("move file", "crate:example,docs")
        self.assertEqual(select(self.repo, self.base, head)["domains"], ["crate:example", "docs"])

    def test_manifest_change_requires_build_domain(self):
        self.put("crates/example/Cargo.toml", '[package]\nname = "example"\nversion = "0.2.0"\n')
        head = self.commit("manifest", "build,crate:example,security")
        self.assertEqual(select(self.repo, self.base, head)["domains"], ["build", "crate:example", "security"])

    def test_disabling_publication_preserves_previous_product_owner(self):
        self.put("crates/example/Cargo.toml", '[package]\nname = "example"\nversion = "0.2.0"\npublish = false\n')
        head = self.commit("make package private", "build,crate:example,harness,security")
        self.assertEqual(select(self.repo, self.base, head)["domains"],
                         ["build", "crate:example", "harness", "security"])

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
