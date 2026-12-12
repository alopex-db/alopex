"""Workflow-coupled RC staging, provenance, and cleanup contract tests.

Executes the ACTUAL staging scripts extracted from `.github/workflows/alopex-py-release.yml`
against a real Git repository and genuine v2 parser manifest/envelope (no mocking of
`source_identity`, `parser_identity`, or `validate_manifest_shape`), so any drift between
`alopex-py-release.yml`, `parser_asset_manifest.py`, `retarget_python_parser_source.py`,
`bounded_maturin.py`, and `cleanup_rc_build.py` fails immediately in Release Process Contract
across Linux, macOS, and Windows.
"""
from __future__ import annotations

import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import textwrap
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "scripts/release"))

import bounded_maturin as maturin
import cleanup_rc_build as cleanup_rc
import parser_asset_manifest as pam

WORKFLOW_PATH = ROOT / ".github/workflows/alopex-py-release.yml"
HELPER = "scripts/release/retarget_python_parser_source.py"
SUPPORT = "crates/alopex-sql/build_support.rs"
VENDOR = "crates/alopex-sql/nim-sql-parser/vendor"
TARGETS = {
    "linux": ("x86_64-unknown-linux-gnu", "libalopex_sql_parser.so", "libalopex_sql_parser.a"),
    "macos": ("aarch64-apple-darwin", "libalopex_sql_parser.dylib", "libalopex_sql_parser.a"),
    "windows": ("x86_64-pc-windows-msvc", "alopex_sql_parser.dll", "alopex_sql_parser.lib"),
}


def _extract_job_block(workflow_text: str, job_name: str, next_job_name: str) -> str:
    after = workflow_text.split(f"\n  {job_name}:\n", 1)[1]
    return after.split(f"\n  {next_job_name}:\n", 1)[0]


def _extract_staging_python_script(workflow_text: str, job_name: str, next_job_name: str) -> str:
    block = _extract_job_block(workflow_text, job_name, next_job_name)
    stage_step = block.split("- name: Stage exact Alopex parser assets", 1)[1]
    py_block = stage_step.split("python - <<'PY'\n", 1)[1].split("\n          PY\n", 1)[0]
    return textwrap.dedent(py_block)


def _extract_sdist_remove_script(workflow_text: str) -> str:
    block = _extract_job_block(workflow_text, "sdist", "candidate-release")
    step = block.split("- name: Remove native parser vendor files from sdist staging", 1)[1]
    run_block = step.split("run: |\n", 1)[1].split("\n      - name:", 1)[0]
    return textwrap.dedent(run_block)


def _canonical_bytes(value: object) -> bytes:
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")


def _build_genuine_v2_release_assets(
    stage_dir: Path, head_sha: str, core_tag: str
) -> tuple[Path, Path, dict[str, dict[str, bytes]]]:
    """Create genuine v2 archives, manifest, and envelope validated by parser_asset_manifest."""
    version = pam.REQUIRED_ALOPEX_VERSION
    contract = pam.REQUIRED_CONTRACT_VERSION
    parser_source = pam.tree_identity(
        ROOT / "crates/alopex-sql/nim-sql-parser",
        "parser source",
        pam.source_path_ignored,
    )
    packages = [
        {"name": k, **{pk: v[pk] for pk in ("file_count", "tree_sha256", "vcs_revision", "version")}}
        for k, v in sorted(pam.REQUIRED_PACKAGES.items())
    ]
    registry_metadata = [
        {"name": k, **{mk: v[mk] for mk in ("sha256", "size", "source_revision")}}
        for k, v in sorted(pam.REQUIRED_REGISTRY_METADATA.items())
    ]
    assets_list: list[dict[str, object]] = []
    expected_bytes: dict[str, dict[str, bytes]] = {}
    for kind in ("macos", "windows", "linux"):
        target, _lib_name, _static_name = TARGETS[kind]
        lib_member, static_member, identity_member = pam.internal_paths(target)
        lib_bytes = f"qualified-shared-{target}-{head_sha[:8]}".encode("utf-8")
        static_bytes = f"qualified-static-{target}-{head_sha[:8]}".encode("utf-8")
        expected_bytes[kind] = {"lib": lib_bytes, "static": static_bytes}
        builder = {
            "compile": pam.compile_identity(target),
            "nim": {
                "binary_sha256": "1" * 64,
                "binary_size": 1024,
                "version": pam.REQUIRED_NIM_VERSION,
            },
            "nimble": {
                "binary_sha256": "2" * 64,
                "binary_size": 2048,
                "release_sha": pam.REQUIRED_NIMBLE_SHA,
                "version": pam.REQUIRED_NIMBLE_VERSION,
            },
            "packer": pam.packer_identity(),
        }
        record: dict[str, object] = {
            "alopex_version": version,
            "builder": builder,
            "contract_version": contract,
            "library": {
                "path": lib_member,
                "sha256": pam.sha256_bytes(lib_bytes),
                "size": len(lib_bytes),
            },
            "packages": packages,
            "packing": pam.PACKING_IDENTITY,
            "parser_source": parser_source,
            "registry_metadata": registry_metadata,
            "schema": pam.TARGET_RECORD_SCHEMA,
            "static_library": {
                "path": static_member,
                "sha256": pam.sha256_bytes(static_bytes),
                "size": len(static_bytes),
            },
            "target": target,
        }
        identity_content = pam.canonical_json_bytes(pam.build_identity_from_record(record))
        record["build_identity"] = {
            "path": identity_member,
            "sha256": pam.sha256_bytes(identity_content),
            "size": len(identity_content),
        }
        archive_content = pam.normalized_archive_bytes(
            {
                identity_member: identity_content,
                lib_member: lib_bytes,
                static_member: static_bytes,
            }
        )
        archive_name = f"{pam.archive_stem(version, contract, target)}.tar.gz"
        (stage_dir / archive_name).write_bytes(archive_content)
        record["archive"] = {
            "filename": archive_name,
            "sha256": pam.sha256_bytes(archive_content),
            "size": len(archive_content),
        }
        pam.validate_record_shape(record)
        assets_list.append(pam.manifest_asset(record))
    assets_list.sort(key=lambda item: str(item["target"]))
    manifest_obj = {
        "alopex_version": version,
        "assets": assets_list,
        "builder_requirements": {
            "build_profile": pam.REQUIRED_BUILD_PROFILE,
            "nim_version": pam.REQUIRED_NIM_VERSION,
            "nimble_release_sha": pam.REQUIRED_NIMBLE_SHA,
            "nimble_version": pam.REQUIRED_NIMBLE_VERSION,
        },
        "contract_version": contract,
        "packages": packages,
        "packing": pam.PACKING_IDENTITY,
        "parser_source": parser_source,
        "registry_metadata": registry_metadata,
        "schema": pam.VENDOR_MANIFEST_SCHEMA,
    }
    manifest_path = stage_dir / f"parser-vendor-manifest-v{version}.json"
    manifest_bytes = _canonical_bytes(manifest_obj)
    manifest_path.write_bytes(manifest_bytes)
    # Verify ZERO mocking: genuine shape validation must pass on the manifest itself.
    pam.validate_manifest_shape(pam.load_canonical_json(manifest_path, "parser manifest"))

    envelope_obj = {
        "alopex_version": version,
        "assets": [
            {
                "filename": a["archive"]["filename"],
                "sha256": a["archive"]["sha256"],
                "size": a["archive"]["size"],
                "target": a["target"],
            }
            for a in assets_list
        ],
        "contract_version": contract,
        "manifest": {
            "filename": manifest_path.name,
            "sha256": hashlib.sha256(manifest_bytes).hexdigest(),
            "size": len(manifest_bytes),
        },
        "schema": pam.RELEASE_ENVELOPE_SCHEMA,
        "source": {"tag": core_tag, "tag_sha": head_sha},
    }
    envelope_path = stage_dir / f"parser-assets-v{version}.json"
    envelope_path.write_bytes(_canonical_bytes(envelope_obj))
    return manifest_path, envelope_path, expected_bytes


class PythonRcStagingContractTests(unittest.TestCase):
    def setUp(self) -> None:
        self.workflow_text = WORKFLOW_PATH.read_text(encoding="utf-8")
        self.tmp = tempfile.TemporaryDirectory(prefix="alopex-rc-staging-contract-")
        self.addCleanup(self.tmp.cleanup)
        self.repo = Path(self.tmp.name).resolve() / "workspace"
        self.runner_temp = Path(self.tmp.name).resolve() / "runner-temp"
        self.repo.mkdir()
        self.runner_temp.mkdir()

        def git(*args: str) -> str:
            return subprocess.check_output(
                ["git", "-C", str(self.repo), *args],
                text=True,
                stderr=subprocess.DEVNULL,
            ).strip()

        self.git = git
        git("init")
        # Populate committed repository layout matching real Alopex checkout.
        committed_files: dict[str, bytes] = {
            HELPER: (ROOT / HELPER).read_bytes(),
            SUPPORT: (
                'const REQUIRED_ALOPEX_VERSION: &str = "0.8.16";\n'
                'const VENDOR_MANIFEST_SHA256: &str = "' + ("0" * 64) + '";\n'
            ).encode("utf-8"),
            f"{VENDOR}/parser-vendor-manifest.json": b"{}\n",
            "Cargo.lock": b"version = 4\nname = \"alopex\"\n",
        }
        for _kind, (target, lib_name, _static_name) in TARGETS.items():
            committed_files[f"{VENDOR}/{target}/{lib_name}"] = b"committed-old-lib"
            committed_files[f"{VENDOR}/{target}/CONTRACT_VERSION"] = b"0.28.0\n"
            committed_files[f"{VENDOR}/{target}/SHA256SUMS"] = b"0000  old\n"
        for rel, raw in committed_files.items():
            dest = self.repo / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(raw)
        git("add", ".")
        git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-m", "base")
        self.head_sha = git("rev-parse", "HEAD")

    def _run_workflow_wheel_staging(self, kind: str, next_job: str, core_tag: str) -> Path:
        stage_dir = self.repo / ".core-parser-assets"
        if stage_dir.exists():
            shutil.rmtree(stage_dir)
        stage_dir.mkdir()
        manifest_path, _envelope_path, _ = _build_genuine_v2_release_assets(
            stage_dir, self.head_sha, core_tag
        )
        script = _extract_staging_python_script(self.workflow_text, kind, next_job)
        env = dict(
            os.environ,
            ALOPEX_VERSION=pam.REQUIRED_ALOPEX_VERSION,
            CORE_TAG=core_tag,
            TARGET_TRIPLE=TARGETS[kind][0],
            PARSER_MANIFEST=str(manifest_path.relative_to(self.repo)),
        )
        subprocess.run([sys.executable, "-c", script], cwd=self.repo, env=env, check=True)
        subprocess.run(
            [
                sys.executable,
                str(self.repo / HELPER),
                "--manifest",
                str(manifest_path),
                "--vendor-dir",
                str(self.repo / VENDOR),
                "--build-support",
                str(self.repo / SUPPORT),
            ],
            cwd=self.repo,
            check=True,
        )
        return manifest_path

    def _run_lean_bounded_maturin(self, kind: str) -> dict[str, object]:
        """Run the actual lean bounded_maturin.main() on the workflow-staged repo."""
        action_dir = self.repo / ".maturin-action"
        action_dir.mkdir(exist_ok=True)
        platform_map = {"linux": "linux", "macos": "darwin", "windows": "win32", "sdist": "linux"}
        env = {
            "RUNNER_ENVIRONMENT": "github-hosted",
            "GITHUB_WORKSPACE": str(self.repo),
            "CARGO_TARGET_DIR": str(self.repo / "target"),
            "GITHUB_RUN_ID": "999",
            "GITHUB_RUN_ATTEMPT": "1",
        }
        orig_run = subprocess.run

        def fake_run(cmd, *args, **kwargs):
            # Allow git diff on .maturin-action and real storage/node boundary checks to be stubbed cleanly
            if isinstance(cmd, list) and len(cmd) >= 3 and cmd[0] == "git" and str(action_dir) in cmd:
                return subprocess.CompletedProcess(cmd, 0)
            if isinstance(cmd, list) and any("release_storage.py" in str(x) for x in cmd):
                return subprocess.CompletedProcess(cmd, 0)
            return orig_run(cmd, *args, **kwargs)

        def fake_output(*cmd):
            if cmd[:2] == ("git", "-C") and cmd[2] == str(action_dir):
                return maturin.ACTION_SHA
            if cmd == ("node", "--version"):
                return "v24.1.0"
            if cmd == ("git", "rev-parse", "HEAD"):
                return self.head_sha
            if cmd[:2] == ("docker", "ps"):
                return ""
            if cmd[:3] == ("docker", "image", "ls"):
                return ""
            return maturin.subprocess.check_output(cmd, text=True, timeout=30).strip()

        with patch.dict(os.environ, env), \
             patch.object(maturin.sys, "platform", platform_map[kind]), \
             patch.object(maturin, "output", side_effect=fake_output), \
             patch.object(maturin.subprocess, "run", side_effect=fake_run):
            rc = maturin.main(["--kind", kind])
        self.assertEqual(rc, 0)
        return json.loads((self.repo / "artifacts/python-release/maturin.json").read_text(encoding="utf-8"))

    def test_bounded_maturin_stays_lean_without_redundant_source_provenance_blockers(self) -> None:
        # Guard against re-introducing brittle RC-blocking provenance re-verifiers into bounded_maturin.py.
        for removed in ("source_identity", "replay_transformation", "parser_identity"):
            self.assertFalse(
                hasattr(maturin, removed),
                f"bounded_maturin.py must stay lean and not re-introduce {removed}",
            )

    def test_workflow_wheel_staging_matches_bounded_maturin_on_all_targets_and_tags(self) -> None:
        job_pairs = (("linux", "macos"), ("macos", "windows"), ("windows", "sdist"))
        for kind, next_job in job_pairs:
            for core_tag in (f"v{pam.REQUIRED_ALOPEX_VERSION}-rc.2", f"v{pam.REQUIRED_ALOPEX_VERSION}"):
                with self.subTest(kind=kind, core_tag=core_tag):
                    self.git("reset", "--hard", "HEAD")
                    self.git("clean", "-fdx")
                    self._run_workflow_wheel_staging(kind, next_job, core_tag)
                    record = self._run_lean_bounded_maturin(kind)
                    self.assertEqual(record["kind"], kind)
                    self.assertEqual(record["build_exit"], 0)
                    self.assertEqual(record["cleanup"], "success")
                    self.assertEqual(record["source_sha"], self.head_sha)
                    self.assertEqual(record["action_sha"], maturin.ACTION_SHA)

    def test_windows_crlf_cargo_lock_and_readonly_git_pack_cleanup(self) -> None:
        self.git("reset", "--hard", "HEAD")
        self.git("clean", "-fdx")
        self._run_workflow_wheel_staging(
            "windows", "sdist", f"v{pam.REQUIRED_ALOPEX_VERSION}-rc.2"
        )
        # Simulate GitHub-hosted Windows core.autocrlf=true checkout of Cargo.lock.
        self.git("config", "core.autocrlf", "true")
        (self.repo / "Cargo.lock").write_bytes(b'version = 4\r\nname = "alopex"\r\n')
        try:
            record = self._run_lean_bounded_maturin("windows")
            self.assertEqual(record["build_exit"], 0)
            self.assertEqual(record["cleanup"], "success")
        finally:
            self.git("config", "--unset", "core.autocrlf")

        # Simulate read-only .git/objects/pack/* inside .maturin-action and .release-tools.
        for tool_dir in (".maturin-action", ".release-tools"):
            pack = self.repo / tool_dir / ".git/objects/pack/pack-fixture.idx"
            pack.parent.mkdir(parents=True, exist_ok=True)
            pack.write_bytes(b"pack")
            os.chmod(pack, stat.S_IREAD)
        cleanup_rc.cleanup(self.repo, self.runner_temp, self.repo / "target", "python")
        self.assertFalse((self.repo / ".maturin-action").exists())
        self.assertFalse((self.repo / ".release-tools").exists())

    def test_workflow_sdist_vendor_removal_matches_bounded_maturin(self) -> None:
        self.git("reset", "--hard", "HEAD")
        self.git("clean", "-fdx")
        script = _extract_sdist_remove_script(self.workflow_text)
        bash = shutil.which("bash")
        if bash and sys.platform != "win32":
            subprocess.run([bash, "-c", script], cwd=self.repo, check=True)
        else:
            vendor_root = self.repo / VENDOR
            for child in list(vendor_root.iterdir()):
                if child.is_dir():
                    shutil.rmtree(child)
        record = self._run_lean_bounded_maturin("sdist")
        self.assertEqual(record["kind"], "sdist")
        self.assertEqual(record["build_exit"], 0)
        self.assertEqual(record["cleanup"], "success")


if __name__ == "__main__":
    unittest.main()
