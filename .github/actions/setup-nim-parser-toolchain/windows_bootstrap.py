#!/usr/bin/env python3
"""Download and safely extract the pinned Windows Nim distribution."""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
import stat
import sys
import tempfile
import urllib.parse
import urllib.request
import zipfile


URL = "https://nim-lang.org/download/nim-2.2.10_x64.zip"
# The same archive is published as an asset of the nim-lang/nightlies release,
# so a nim-lang.org outage must not stop the job. The pinned digest below still
# decides whether the bytes are accepted, whichever source served them.
MIRROR_URL = (
    "https://github.com/nim-lang/nightlies/releases/download/"
    "2026-04-24-version-2-2-bfeb3146d1638b39f69007a4ae5a23e23ae4e5ef/"
    "nim-2.2.10-windows_x64.zip"
)
MIRROR_ASSET_HOSTS = frozenset({"release-assets.githubusercontent.com", "objects.githubusercontent.com"})
SHA256 = "fe0686a9b298e5b13d0a983df37e002a8c6320f8b16cc45a51d15cf4046a109f"
MAX_DOWNLOAD = 40_000_000
MAX_MEMBER = 128_000_000
MAX_EXTRACTED = 512_000_000
MAX_MEMBERS = 10_000
NIM_ROOT = "nim-2.2.10"


class BootstrapError(Exception):
    pass


def _fetch(url: str, archive: Path, allowed_hosts: frozenset[str]) -> None:
    digest = hashlib.sha256()
    size = 0
    request = urllib.request.Request(url, headers={"User-Agent": "alopex-windows-nim-bootstrap/1.0"})
    with urllib.request.urlopen(request, timeout=60) as response, archive.open("xb") as output:
        final = urllib.parse.urlsplit(response.geturl())
        if response.geturl() != url and (final.scheme != "https" or final.hostname not in allowed_hosts):
            raise BootstrapError("unexpected Nim archive URL")
        while chunk := response.read(1024 * 1024):
            size += len(chunk)
            if size > MAX_DOWNLOAD:
                raise BootstrapError("Nim archive exceeds compressed size limit")
            digest.update(chunk)
            output.write(chunk)
    if digest.hexdigest() != SHA256:
        raise BootstrapError("Nim archive SHA-256 mismatch")


def download(archive: Path) -> None:
    """Fetch the pinned archive, preferring the GitHub release over the origin."""
    failure: Exception | None = None
    for url, hosts in ((MIRROR_URL, MIRROR_ASSET_HOSTS), (URL, frozenset())):
        try:
            _fetch(url, archive, hosts)
            return
        except (BootstrapError, OSError) as error:
            failure = error
            archive.unlink(missing_ok=True)
    raise BootstrapError("no source served the pinned Nim archive") from failure


def _parts(info: zipfile.ZipInfo) -> tuple[str, ...]:
    name = info.filename
    original = getattr(info, "orig_filename", name)
    if (not isinstance(original, str) or original != name or not name
            or name.startswith("/") or "\\" in name or ":" in name
            or "\x00" in name):
        raise BootstrapError("unsafe Nim archive entry")
    parts = name.rstrip("/").split("/")
    mode = (info.external_attr >> 16) & 0o170000
    if (not parts or parts[0] != NIM_ROOT
            or any(part in ("", ".", "..") for part in parts)
            or info.flag_bits & 1 or mode not in (0, stat.S_IFREG, stat.S_IFDIR)
            or (info.is_dir() and mode == stat.S_IFREG)
            or (not info.is_dir() and mode == stat.S_IFDIR)):
        raise BootstrapError("unsafe Nim archive entry")
    return tuple(parts)


def extract(archive: Path, destination: Path) -> Path:
    """Validate every ZIP member before writing any archive content."""
    try:
        with zipfile.ZipFile(archive) as source:
            infos = source.infolist()
            if not infos or len(infos) > MAX_MEMBERS:
                raise BootstrapError("invalid Nim archive member count")
            seen: set[str] = set()
            files: set[str] = set()
            entries: list[tuple[zipfile.ZipInfo, tuple[str, ...]]] = []
            total = 0
            for info in infos:
                parts = _parts(info)
                key = "/".join(parts).casefold()
                if key in seen or info.file_size > MAX_MEMBER:
                    raise BootstrapError("duplicate or oversized Nim archive entry")
                seen.add(key)
                if not info.is_dir():
                    files.add(key)
                total += info.file_size
                if total > MAX_EXTRACTED:
                    raise BootstrapError("Nim archive exceeds expanded size limit")
                entries.append((info, parts))
            for _, parts in entries:
                if any("/".join(parts[:index]).casefold() in files
                       for index in range(1, len(parts))):
                    raise BootstrapError("Nim archive file-directory collision")
            for info, parts in entries:
                target = destination.joinpath(*parts)
                if info.is_dir():
                    target.mkdir(parents=True, exist_ok=True)
                    continue
                target.parent.mkdir(parents=True, exist_ok=True)
                copied = 0
                with source.open(info) as input_stream, target.open("xb") as output:
                    while chunk := input_stream.read(1024 * 1024):
                        copied += len(chunk)
                        if copied > info.file_size or copied > MAX_MEMBER:
                            raise BootstrapError("Nim archive entry expanded beyond its limit")
                        output.write(chunk)
                if copied != info.file_size:
                    raise BootstrapError("truncated Nim archive entry")
    except BootstrapError:
        raise
    except (OSError, ValueError, RuntimeError, zipfile.BadZipFile) as error:
        raise BootstrapError("invalid Nim archive") from error
    nim = destination / NIM_ROOT / "bin/nim.exe"
    if not nim.is_file():
        raise BootstrapError("Nim executable missing from archive")
    return nim


def main() -> int:
    runner_temp = os.environ.get("RUNNER_TEMP")
    github_path = os.environ.get("GITHUB_PATH")
    if not runner_temp or not github_path:
        raise BootstrapError("RUNNER_TEMP and GITHUB_PATH are required")
    root = Path(runner_temp) / "alopex-nim-2.2.10"
    if root.exists():
        raise BootstrapError("Nim extraction directory already exists")
    with tempfile.TemporaryDirectory(prefix="alopex-nim-download-", dir=runner_temp) as temp:
        staging = Path(temp)
        archive = staging / "nim.zip"
        download(archive)
        nim = extract(archive, staging / "unpacked")
        # Keep only Nim in the stable runner-temp directory. Publish its bin
        # directory through GITHUB_PATH for the following composite step.
        os.replace(nim.parents[1], root)
    with open(github_path, "a", encoding="utf-8", newline="\n") as output:
        output.write(str(root / "bin") + "\n")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception:
        print("Windows Nim bootstrap failed", file=sys.stderr)
        raise SystemExit(1)
