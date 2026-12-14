#!/usr/bin/env python3
"""Non-mocked git tests for select_trusted_deny_config.py."""

from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT_PATH = Path(__file__).resolve().parents[1] / "select_trusted_deny_config.py"


def _git(repo: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def _commit(repo: Path, message: str) -> str:
    _git(repo, "add", "-A")
    _git(
        repo,
        "-c",
        "user.name=Audit Test",
        "-c",
        "user.email=audit@example.invalid",
        "commit",
        "-qm",
        message,
    )
    return _git(repo, "rev-parse", "HEAD")


def _run_selector(
    repo: Path, base: str, head: str, stable_tags: list[str], lock: Path | None = None
) -> tuple[str, bytes]:
    stable_file = repo / ".stable-tags.tmp"
    output_file = repo / ".selected-deny.tmp"
    stable_file.write_text("\n".join(stable_tags) + "\n", encoding="utf-8")
    proc = subprocess.run(
        [
            sys.executable,
            str(SCRIPT_PATH),
            "--repo",
            str(repo),
            "--base",
            base,
            "--head",
            head,
            "--stable-releases",
            str(stable_file),
            "--output",
            str(output_file),
            *(["--staged-lock", str(lock)] if lock is not None else []),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip(), output_file.read_bytes()


class SelectTrustedDenyConfigTests(unittest.TestCase):
    def _init_repo(self, root: Path) -> str:
        _git(root, "init", "-q", "-b", "main")
        _git(root, "config", "user.name", "Audit Test")
        _git(root, "config", "user.email", "audit@example.invalid")
        (root / "deny.toml").write_text("# base policy\nskip = []\n", encoding="utf-8")
        return _commit(root, "base main")

    def test_width_retirement_only_removes_the_reviewed_entry(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            self._init_repo(repo)
            entry = (b'    { crate = "unicode-width@0.1.14", reason = "TUI test-stack '
                     b'convergence is tracked by #196; remove this exact exception after migration." },\n')
            policy = b'[bans]\nskip = [\n' + entry + b'    { crate = "other@1.0.0" },\n]\n'
            (repo / "deny.toml").write_bytes(policy)
            base = _commit(repo, "trusted width policy")
            lock = repo / "Cargo.lock"
            for version, expected in (("0.1.14", policy), ("0.2.2", policy.replace(entry, b""))):
                with self.subTest(version=version):
                    lock.write_text(f'[[package]]\nname="unicode-width"\nversion="{version}"\n')
                    _, selected = _run_selector(repo, base, base, [], lock)
                    self.assertEqual(selected, expected)

    def test_normal_pr_tampering_deny_toml_is_ignored(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            base = self._init_repo(repo)
            _git(repo, "checkout", "-qb", "pr-untrusted")
            (repo / "deny.toml").write_text(
                '# tampered by PR\nskip = [{ crate = "evil@1.0.0" }]\n',
                encoding="utf-8",
            )
            head = _commit(repo, "untrusted deny.toml bypass")
            _git(repo, "checkout", "-q", "main")

            stdout, selected = _run_selector(repo, base, head, ["v0.8.16"])
            self.assertIn(f"selected_trusted_deny_source=base:{base[:12]}", stdout)
            self.assertEqual(selected, b"# base policy\nskip = []\n")

    def test_prerelease_and_non_semver_tags_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            base = self._init_repo(repo)
            _git(repo, "checkout", "-qb", "candidate")
            (repo / "deny.toml").write_text("# rc policy\nskip = ['rc']\n", encoding="utf-8")
            rc_commit = _commit(repo, "rc candidate")
            _git(repo, "tag", "-a", "v0.8.17-rc.3", "-m", "rc.3", rc_commit)
            _git(repo, "tag", "-a", "alopex-py-v0.8.17", "-m", "py", rc_commit)
            _git(repo, "checkout", "-q", "main")

            stdout, selected = _run_selector(
                repo, base, rc_commit, ["v0.8.17-rc.3", "alopex-py-v0.8.17"]
            )
            self.assertIn(f"selected_trusted_deny_source=base:{base[:12]}", stdout)
            self.assertEqual(selected, b"# base policy\nskip = []\n")

    def test_published_tag_not_in_pr_history_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            base = self._init_repo(repo)
            _git(repo, "checkout", "-qb", "release")
            (repo / "deny.toml").write_text("# v0.8.17 policy\n", encoding="utf-8")
            rel_commit = _commit(repo, "release v0.8.17")
            _git(repo, "tag", "-a", "v0.8.17", "-m", "v0.8.17", rel_commit)

            _git(repo, "checkout", "-qb", "unrelated-pr", base)
            (repo / "deny.toml").write_text("# tampered\n", encoding="utf-8")
            pr_head = _commit(repo, "unrelated pr")
            _git(repo, "checkout", "-q", "main")

            stdout, selected = _run_selector(repo, base, pr_head, ["v0.8.17"])
            self.assertIn(f"selected_trusted_deny_source=base:{base[:12]}", stdout)
            self.assertEqual(selected, b"# base policy\nskip = []\n")

    def test_already_integrated_tag_does_not_regress_main_policy(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            v0816 = self._init_repo(repo)
            _git(repo, "tag", "-a", "v0.8.16", "-m", "v0.8.16", v0816)
            (repo / "deny.toml").write_text("# stricter main policy\n", encoding="utf-8")
            base = _commit(repo, "tighten main deny.toml")
            _git(repo, "checkout", "-qb", "pr-change")
            (repo / "deny.toml").write_text("# weakened by PR\n", encoding="utf-8")
            head = _commit(repo, "weaken")
            _git(repo, "checkout", "-q", "main")

            stdout, selected = _run_selector(repo, base, head, ["v0.8.16"])
            self.assertIn(f"selected_trusted_deny_source=base:{base[:12]}", stdout)
            self.assertEqual(selected, b"# stricter main policy\n")

    def test_post_release_integration_uses_tag_policy_and_ignores_pr_tampering(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            base = self._init_repo(repo)
            _git(repo, "checkout", "-qb", "integration/v0.8.17-candidate")
            (repo / "deny.toml").write_text(
                '# published v0.8.17 policy\nskip = [{ crate = "bincode@2.0.1" }]\n',
                encoding="utf-8",
            )
            rel_commit = _commit(repo, "v0.8.17 release")
            _git(repo, "tag", "-a", "v0.8.17", "-m", "v0.8.17", rel_commit)

            _git(repo, "checkout", "-qb", "merge/v0.8.17-to-main", base)
            _git(repo, "merge", "--no-ff", "-m", "merge v0.8.17", rel_commit)
            # Even if the merge PR tries to tamper with deny.toml after merging
            # the published tag, selector MUST read refs/tags/v0.8.17:deny.toml.
            (repo / "deny.toml").write_text(
                '# tampered after merge\nskip = [{ crate = "evil@9.9.9" }]\n',
                encoding="utf-8",
            )
            pr_head = _commit(repo, "tamper after merge")
            _git(repo, "checkout", "-q", "main")

            stdout, selected = _run_selector(repo, base, pr_head, ["v0.8.17"])
            self.assertIn(f"selected_trusted_deny_source=tag:v0.8.17 ({rel_commit[:12]})", stdout)
            self.assertEqual(
                selected,
                b'# published v0.8.17 policy\nskip = [{ crate = "bincode@2.0.1" }]\n',
            )


if __name__ == "__main__":
    unittest.main()
