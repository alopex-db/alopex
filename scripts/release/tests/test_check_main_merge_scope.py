from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from check_main_merge_scope import is_product, unreleased_product_paths

LIB = "crates/alopex-core/src/lib.rs"
OTHER = "crates/alopex-core/src/other.rs"


class MainMergeScopeTests(unittest.TestCase):
    """main = published v0.1.0; candidate holds unreleased product work."""

    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.repo = Path(directory.name)
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "test")
        self.git("config", "user.email", "test@example.invalid")
        self.git("config", "commit.gpgsign", "false")
        self.git("config", "tag.gpgsign", "false")
        self.base = self.commit({LIB: "one\n", OTHER: "one\n", "README.md": "a\n"})
        self.git("tag", "-a", "v0.1.0", "-m", "v0.1.0")

    def git(self, *args: str) -> str:
        return subprocess.check_output(
            ["git", "-C", str(self.repo), *args], text=True
        ).strip()

    def commit(self, files: dict[str, str]) -> str:
        for name, content in files.items():
            path = self.repo / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")
        self.git("add", "-A")
        self.git("commit", "-q", "-m", "change")
        return self.git("rev-parse", "HEAD")

    def branch(self, name: str, start: str, files: dict[str, str]) -> str:
        self.git("checkout", "-q", "-b", name, start)
        return self.commit(files)

    def check(self, base: str, head: str, published: list[str]) -> list[str]:
        return unreleased_product_paths(self.repo, base, head, published)

    def test_unreleased_product_change_is_rejected(self) -> None:
        head = self.branch("fix", self.base, {LIB: "two\n"})
        self.assertEqual(self.check(self.base, head, ["v0.1.0"]), [LIB])

    def test_documents_and_ci_are_separate_from_shipped_package_inputs(self) -> None:
        head = self.branch(
            "docs",
            self.base,
            {
                "README.md": "b\n",
                ".github/workflows/ci.yml": "x\n",
                "scripts/release/tool.py": "x\n",
            },
        )
        self.assertEqual(self.check(self.base, head, ["v0.1.0"]), [])
        shipped = self.branch("shipped", self.base, {
            "crates/alopex-core/tests/it.rs": "x\n",
            "crates/alopex-core/Cargo.toml": "x\n",
            "Cargo.lock": "x\n",
        })
        self.assertEqual(self.check(self.base, shipped, ["v0.1.0"]),
                         ["Cargo.lock", "crates/alopex-core/Cargo.toml",
                          "crates/alopex-core/tests/it.rs"])

    def test_integration_requires_a_published_release_not_only_a_tag(self) -> None:
        released = self.branch("candidate", self.base, {LIB: "two\n"})
        self.git("tag", "-a", "v0.2.0", "-m", "v0.2.0")
        self.assertEqual(self.check(self.base, released, ["v0.1.0"]), [LIB])
        self.assertEqual(self.check(self.base, released, ["v0.1.0", "v0.2.0"]), [])

    def test_integration_keeps_main_side_fixes(self) -> None:
        released = self.branch("candidate", self.base, {LIB: "two\n"})
        self.git("tag", "-a", "v0.2.0", "-m", "v0.2.0")
        self.git("checkout", "-q", "main")
        main = self.commit({OTHER: "dependency fix\n"})
        self.git("checkout", "-q", "candidate")
        self.git("merge", "-q", "--no-edit", "main")
        head = self.git("rev-parse", "HEAD")
        self.assertNotEqual(head, released)
        self.assertEqual(self.check(main, head, ["v0.1.0", "v0.2.0"]), [])

    def test_released_add_add_resolution_and_unreleased_mutation(self) -> None:
        conflict = "crates/alopex-core/src/new.rs"
        self.branch("candidate-conflict", self.base, {conflict: "released addition\n"})
        self.git("tag", "-a", "v0.2.0", "-m", "v0.2.0")
        self.git("checkout", "-q", "main")
        main = self.commit({conflict: "main addition\n"})
        self.git("checkout", "-q", "candidate-conflict")
        subprocess.run(
            ["git", "-C", str(self.repo), "merge", "--no-edit", "main"],
            capture_output=True, check=False,
        )
        head = self.commit({conflict: "released addition\n"})
        self.assertEqual(self.check(main, head, ["v0.1.0", "v0.2.0"]), [])
        mutated = self.commit({conflict: "unreleased mutation\n"})
        self.assertEqual(self.check(main, mutated, ["v0.1.0", "v0.2.0"]), [conflict])

    def test_change_added_after_the_published_commit_is_rejected(self) -> None:
        self.branch("candidate", self.base, {LIB: "two\n"})
        self.git("tag", "-a", "v0.2.0", "-m", "v0.2.0")
        head = self.commit({OTHER: "not released\n"})
        self.assertEqual(self.check(self.base, head, ["v0.1.0", "v0.2.0"]), [OTHER])

    def test_integration_cannot_mix_in_a_rollback_to_the_old_release(self) -> None:
        main = self.commit({OTHER: "main fix\n"})
        self.branch("candidate", main, {LIB: "two\n"})
        self.git("tag", "-a", "v0.2.0", "-m", "v0.2.0")
        head = self.commit({OTHER: "one\n"})
        self.assertEqual(self.check(main, head, ["v0.1.0", "v0.2.0"]), [OTHER])

    def test_revert_to_published_state_is_accepted(self) -> None:
        accidental = self.commit({LIB: "two\n", "crates/alopex-core/src/new.rs": "x\n"})
        self.git("checkout", "-q", "-b", "revert")
        self.git("revert", "--no-edit", "HEAD")
        head = self.git("rev-parse", "HEAD")
        self.assertEqual(self.check(accidental, head, ["v0.1.0"]), [])

    def test_without_published_releases_product_changes_are_rejected(self) -> None:
        head = self.branch("fix", self.base, {LIB: "two\n"})
        self.assertEqual(self.check(self.base, head, []), [LIB])

    def test_published_package_input_boundary(self) -> None:
        for path in (
            LIB,
            "crates/alopex-sql/build.rs",
            "crates/alopex-sql/nim-sql-parser/src/parser.nim",
            "crates/alopex-server/proto/alopex.proto",
            "crates/alopex-py/python/alopex/__init__.py",
            "vendor/ratatui-testlib/src/lib.rs",
            "crates/alopex-sql/nim-sql-parser/tests/t.nim",
            "crates/alopex-core/benches/b.rs",
            "crates/alopex-core/README.md",
            "Cargo.lock",
            "plugins/alopex-fts-japanese/src/lib.rs",
        ):
            self.assertTrue(is_product(path), path)
        for path in (
            "docs/a.md",
            "crates/alopex-tools/src/bin/demo.rs",
            "deny.toml",
        ):
            self.assertFalse(is_product(path), path)


if __name__ == "__main__":
    unittest.main()
