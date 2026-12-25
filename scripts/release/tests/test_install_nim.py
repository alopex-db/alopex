#!/usr/bin/env python3
"""Behavior contracts for the origin-independent exact Nim installer."""

from __future__ import annotations

import hashlib
import importlib.util
import io
import os
from pathlib import Path
import stat
import subprocess
import tarfile
import tempfile
import unittest
from unittest import mock


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
ACTION_DIR = REPOSITORY_ROOT / ".github/actions/setup-nim-parser-toolchain"
SCRIPT = ACTION_DIR / "install_nim.sh"
LINUX_X64_SHA = "0a3a38752e97e9d44aa479b3a7b37336dfe0176daf22ee5b5218ad0991ecd211"
ASSET = "nim-2.2.10-linux_x64.tar.xz"
MIRROR_HOST = "github.com/nim-lang/nightlies/releases/download/"
ORIGIN_HOST = "nim-lang.org/download/"

# Stand-in for curl. Each request is appended to CALLS; MIRROR/ORIGIN name the
# local file served for that source, or are unset/"fail" to simulate an outage.
CURL_SHIM = """#!/bin/bash
url=""
output=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --output) output="$2"; shift 2 ;;
    --) url="$2"; shift 2 ;;
    *) shift ;;
  esac
done
echo "$url" >> "$CALLS"
case "$url" in
  *github.com/nim-lang/nightlies*) source="${MIRROR:-fail}" ;;
  *nim-lang.org/download*) source="${ORIGIN:-fail}" ;;
  *) source=fail ;;
esac
[ "$source" != fail ] || exit 22
cp "$source" "$output"
"""


def archive_bytes(members: list[tuple[str, bytes, int]]) -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:xz") as archive:
        for name, data, mode in members:
            info = tarfile.TarInfo(name)
            info.size = len(data)
            info.mode = mode
            archive.addfile(info, io.BytesIO(data))
    return buffer.getvalue()


def nim_script(version: str = "2.2.10") -> bytes:
    return (
        "#!/bin/bash\n"
        f'echo "Nim Compiler Version {version} [Linux: amd64]"\n'
    ).encode()


@unittest.skipIf(os.name == "nt", "the installer is a POSIX shell script")
class InstallNimTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory(prefix="alopex-install-nim-")
        self.addCleanup(self._temp.cleanup)
        self.root = Path(self._temp.name)
        self.tool_cache = self.root / "tool"
        self.tool_cache.mkdir()
        self.bin = self.root / "bin"
        self.bin.mkdir()
        shim = self.bin / "curl"
        shim.write_text(CURL_SHIM, encoding="utf-8")
        shim.chmod(shim.stat().st_mode | stat.S_IXUSR)
        self.calls = self.root / "calls.log"
        self.calls.write_text("", encoding="utf-8")
        self.github_path = self.root / "github-path"
        self.github_path.write_text("", encoding="utf-8")
        self.good = self.write_archive(
            "good.tar.xz", [("nim-2.2.10/bin/nim", nim_script(), 0o755)]
        )
        self.install_dir = (
            self.tool_cache / "alopex-nim" / f"2.2.10-linux_x64-{LINUX_X64_SHA[:12]}"
        )

    def write_archive(self, name: str, members) -> Path:
        path = self.root / name
        path.write_bytes(archive_bytes(members))
        return path

    def script_for(self, archive: Path) -> Path:
        """Copy the script, pinning the synthetic archive's digest."""
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        text = SCRIPT.read_text(encoding="utf-8")
        self.assertIn(LINUX_X64_SHA, text)
        copy = self.root / "install_nim.sh"
        copy.write_text(text.replace(LINUX_X64_SHA, digest), encoding="utf-8")
        self.install_dir = (
            self.tool_cache / "alopex-nim" / f"2.2.10-linux_x64-{digest[:12]}"
        )
        return copy

    def run_script(self, script: Path, *, mirror=None, origin=None,
                   arch: str = "X64") -> subprocess.CompletedProcess:
        env = {
            "PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}",
            "RUNNER_OS": "Linux",
            "RUNNER_ARCH": arch,
            "RUNNER_TOOL_CACHE": str(self.tool_cache),
            "GITHUB_PATH": str(self.github_path),
            "CALLS": str(self.calls),
            "MIRROR": str(mirror) if mirror else "fail",
            "ORIGIN": str(origin) if origin else "fail",
        }
        return subprocess.run(
            ["bash", str(script)], env=env, capture_output=True, text=True,
            timeout=60,
        )

    def requests(self) -> list[str]:
        return self.calls.read_text(encoding="utf-8").split()

    def test_pins_cover_every_supported_platform_and_match_the_release_assets(self) -> None:
        text = SCRIPT.read_text(encoding="utf-8")
        for platform, digest in {
            "linux_x64": LINUX_X64_SHA,
            "linux_arm64": "cd86a6e2bcbf029c4870aa51df5c0169345dbf9959889112fd15d403c13ae33a",
            "macosx_arm64": "9a3b012d0680d11d6163dd2f145470b090c1045f5e634f42daf119bea1cb2b5e",
            "macosx_x64": "35df59b9bbe9f5dfcdf40a82b41037e6ac499e2ec0be6688cd3dd0e55c8bc851",
        }.items():
            self.assertIn(f"platform='{platform}'", text)
            self.assertIn(f"expected_sha256='{digest}'", text)
        self.assertIn(
            "2026-04-24-version-2-2-bfeb3146d1638b39f69007a4ae5a23e23ae4e5ef", text
        )

    def test_cold_install_uses_the_github_release_and_never_touches_the_origin(self) -> None:
        script = self.script_for(self.good)
        result = self.run_script(script, mirror=self.good, origin=None)
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        requests = self.requests()
        self.assertEqual(len(requests), 1, requests)
        self.assertIn(MIRROR_HOST, requests[0])
        self.assertTrue(requests[0].endswith(ASSET))
        self.assertEqual(
            self.github_path.read_text(encoding="utf-8").splitlines(),
            [str(self.install_dir / "bin")],
        )
        self.assertTrue((self.install_dir / "bin/nim").is_file())
        leftovers = [p.name for p in (self.tool_cache / "alopex-nim").iterdir()]
        self.assertEqual(leftovers, [self.install_dir.name])

    def test_warm_tool_cache_makes_no_network_request(self) -> None:
        script = self.script_for(self.good)
        self.assertEqual(self.run_script(script, mirror=self.good).returncode, 0)
        self.calls.write_text("", encoding="utf-8")
        self.github_path.write_text("", encoding="utf-8")
        result = self.run_script(script, mirror=None, origin=None)
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        self.assertEqual(self.requests(), [])
        self.assertEqual(
            self.github_path.read_text(encoding="utf-8").splitlines(),
            [str(self.install_dir / "bin")],
        )

    def test_origin_is_the_fallback_when_the_github_release_is_unavailable(self) -> None:
        script = self.script_for(self.good)
        result = self.run_script(script, mirror=None, origin=self.good)
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        requests = self.requests()
        self.assertEqual(len(requests), 2, requests)
        self.assertIn(MIRROR_HOST, requests[0])
        self.assertIn(ORIGIN_HOST, requests[1])

    def test_origin_outage_does_not_matter_when_the_release_serves_the_archive(self) -> None:
        script = self.script_for(self.good)
        result = self.run_script(script, mirror=self.good, origin=None)
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        self.assertFalse([r for r in self.requests() if ORIGIN_HOST in r])

    def test_every_source_failing_is_an_error_and_leaves_no_install(self) -> None:
        script = self.script_for(self.good)
        result = self.run_script(script, mirror=None, origin=None)
        self.assertEqual(result.returncode, 1)
        self.assertIn("could not obtain a verified", result.stderr)
        self.assertFalse(self.install_dir.exists())
        self.assertEqual(
            list((self.tool_cache / "alopex-nim").iterdir()), []
        )
        self.assertEqual(self.github_path.read_text(encoding="utf-8"), "")

    def test_wrong_digest_is_rejected_from_both_sources(self) -> None:
        script = self.script_for(self.good)
        other = self.write_archive(
            "other.tar.xz", [("nim-2.2.10/bin/nim", nim_script() + b"# x\n", 0o755)]
        )
        result = self.run_script(script, mirror=other, origin=other)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(len(self.requests()), 2)
        self.assertFalse(self.install_dir.exists())

    def test_wrong_digest_from_the_release_falls_back_to_the_origin(self) -> None:
        script = self.script_for(self.good)
        other = self.write_archive(
            "other.tar.xz", [("nim-2.2.10/bin/nim", nim_script() + b"# x\n", 0o755)]
        )
        result = self.run_script(script, mirror=other, origin=self.good)
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        self.assertEqual(len(self.requests()), 2)

    def test_archive_members_outside_the_nim_root_are_rejected(self) -> None:
        for name in ("evil/bin/nim", "nim-2.2.10/../escape", "/abs/path"):
            with self.subTest(member=name):
                archive = self.write_archive(
                    "unsafe.tar.xz",
                    [("nim-2.2.10/bin/nim", nim_script(), 0o755), (name, b"x", 0o644)],
                )
                script = self.script_for(archive)
                result = self.run_script(script, mirror=archive)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertFalse(self.install_dir.exists())
                self.assertFalse((self.root / "escape").exists())

    def test_compiler_reporting_another_version_is_rejected(self) -> None:
        archive = self.write_archive(
            "wrong-version.tar.xz",
            [("nim-2.2.10/bin/nim", nim_script("2.2.9"), 0o755)],
        )
        script = self.script_for(archive)
        result = self.run_script(script, mirror=archive)
        self.assertEqual(result.returncode, 1)
        self.assertFalse(self.install_dir.exists())

    def test_tampered_installation_is_replaced_instead_of_trusted(self) -> None:
        script = self.script_for(self.good)
        self.assertEqual(self.run_script(script, mirror=self.good).returncode, 0)
        marker = self.install_dir / ".alopex-archive-sha256"
        marker.write_text("0" * 64 + "\n", encoding="utf-8")
        self.calls.write_text("", encoding="utf-8")
        result = self.run_script(script, mirror=self.good)
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        self.assertEqual(len(self.requests()), 1)

    def test_unsupported_platform_is_an_error(self) -> None:
        script = self.script_for(self.good)
        result = self.run_script(script, mirror=self.good, arch="X86")
        self.assertEqual(result.returncode, 2)
        self.assertEqual(self.requests(), [])


class _FakeResponse:
    def __init__(self, url: str, body: bytes) -> None:
        self._url, self._stream = url, io.BytesIO(body)

    def __enter__(self):
        return self

    def __exit__(self, *exc) -> bool:
        return False

    def geturl(self) -> str:
        return self._url

    def read(self, size: int = -1) -> bytes:
        return self._stream.read(size)


class WindowsBootstrapSourceTests(unittest.TestCase):
    """The Windows archive has the same two-source, digest-gated shape."""

    def setUp(self) -> None:
        spec = importlib.util.spec_from_file_location(
            "windows_bootstrap_under_test", ACTION_DIR / "windows_bootstrap.py"
        )
        self.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.module)
        self.body = b"pinned archive bytes"
        self._temp = tempfile.TemporaryDirectory(prefix="alopex-win-bootstrap-")
        self.addCleanup(self._temp.cleanup)
        self.archive = Path(self._temp.name) / "nim.zip"
        patcher = mock.patch.object(
            self.module, "SHA256", hashlib.sha256(self.body).hexdigest()
        )
        patcher.start()
        self.addCleanup(patcher.stop)

    def download(self, behaviour: dict) -> list[str]:
        requested: list[str] = []

        def fake_urlopen(request, timeout=None):
            url = request.full_url
            requested.append(url)
            outcome = behaviour[url]
            if isinstance(outcome, Exception):
                raise outcome
            return outcome

        with mock.patch.object(self.module.urllib.request, "urlopen", fake_urlopen):
            self.module.download(self.archive)
        return requested

    def test_the_pinned_digest_is_the_release_asset_digest(self) -> None:
        text = (ACTION_DIR / "windows_bootstrap.py").read_text(encoding="utf-8")
        self.assertIn(
            'SHA256 = "fe0686a9b298e5b13d0a983df37e002a8c6320f8b16cc45a51d15cf4046a109f"',
            text,
        )
        self.assertIn("nim-2.2.10-windows_x64.zip", self.module.MIRROR_URL)

    def test_origin_outage_is_not_reached_when_the_release_serves_the_archive(self) -> None:
        mirror = self.module.MIRROR_URL
        final = "https://release-assets.githubusercontent.com/github-production-release-asset/x"
        requested = self.download({mirror: _FakeResponse(final, self.body)})
        self.assertEqual(requested, [mirror])
        self.assertEqual(self.archive.read_bytes(), self.body)

    def test_origin_is_used_when_the_release_is_unavailable(self) -> None:
        requested = self.download({
            self.module.MIRROR_URL: OSError("unreachable"),
            self.module.URL: _FakeResponse(self.module.URL, self.body),
        })
        self.assertEqual(requested, [self.module.MIRROR_URL, self.module.URL])
        self.assertEqual(self.archive.read_bytes(), self.body)

    def test_wrong_bytes_and_foreign_redirects_are_not_accepted(self) -> None:
        for mirror_outcome in (
            _FakeResponse(self.module.MIRROR_URL, b"tampered"),
            _FakeResponse("https://evil.example/nim.zip", self.body),
        ):
            with self.subTest(outcome=mirror_outcome.geturl()):
                self.archive.unlink(missing_ok=True)
                requested = self.download({
                    self.module.MIRROR_URL: mirror_outcome,
                    self.module.URL: _FakeResponse(self.module.URL, self.body),
                })
                self.assertEqual(requested, [self.module.MIRROR_URL, self.module.URL])
                self.assertEqual(self.archive.read_bytes(), self.body)

    def test_no_source_means_failure(self) -> None:
        with self.assertRaises(self.module.BootstrapError):
            self.download({
                self.module.MIRROR_URL: OSError("down"),
                self.module.URL: OSError("down"),
            })
        self.assertFalse(self.archive.exists())


if __name__ == "__main__":
    unittest.main()
