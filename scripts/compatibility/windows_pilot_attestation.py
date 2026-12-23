"""Validate GitHub provenance for the Windows acceptance pilot."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import subprocess
import urllib.parse
import urllib.request


WORKFLOW = ".github/workflows/compatibility.yml"
MAX_ARCHIVE = 32_768
REPO_ROOT = Path(__file__).resolve().parents[2]


class AdmissionError(Exception):
    """A fixed public failure code; underlying API and file errors stay private."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def require(value: bool, code: str) -> None:
    if not value:
        raise AdmissionError(code)


def sha256_file(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def canonical_source_sha256(rel_path: str, *, repo_root: Path = REPO_ROOT) -> str:
    """Hash a tracked text source using canonical LF bytes matching HEAD:<path>."""
    target = repo_root / rel_path
    require(not target.is_symlink() and target.is_file(), "SOURCE")
    working = target.read_bytes().replace(b"\r\n", b"\n")
    try:
        blob = subprocess.check_output(
            ["git", "-C", str(repo_root), "cat-file", "blob", f"HEAD:{rel_path}"],
            stderr=subprocess.DEVNULL,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        raise AdmissionError("SOURCE") from None
    require(working == blob, "SOURCE")
    return hashlib.sha256(blob).hexdigest()


def _hex(value: object, length: int) -> bool:
    return isinstance(value, str) and re.fullmatch(rf"[0-9a-f]{{{length}}}", value) is not None


def _exact_int(value: object, expected: int) -> bool:
    return type(value) is int and value == expected


def validate_run(run: dict, workflow: dict, *,
                      repository: str, source_sha: str, source_tree: str,
                      workflow_sha256: str, driver_sha256: str,
                      run_id: int, run_attempt: int) -> None:
    """Validate REST provenance before any artifact download."""
    require(bool(re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository)), "INPUT")
    require(all(_hex(v, n) for v, n in ((source_sha, 40), (source_tree, 40),
                                         (workflow_sha256, 64), (driver_sha256, 64)))
            and run_id > 0 and run_attempt > 0, "INPUT")
    require(isinstance(run, dict) and _exact_int(run.get("id"), run_id)
            and _exact_int(run.get("run_attempt"), run_attempt)
            and run.get("event") == "workflow_dispatch"
            and run.get("status") == "completed" and run.get("conclusion") == "success"
            and run.get("head_sha") == source_sha
            and isinstance(run.get("path"), str)
            and run["path"].split("@", 1)[0] == WORKFLOW
            and isinstance(run.get("head_branch"), str) and bool(run["head_branch"])
            and ("@" not in run["path"] or run["path"].split("@", 1)[1]
                 in (run["head_branch"], "refs/heads/" + run["head_branch"]))
            and isinstance(run.get("repository"), dict)
            and run["repository"].get("full_name") == repository
            and isinstance(run.get("head_repository"), dict)
            and run["head_repository"].get("full_name") == repository
            and _exact_int(run.get("workflow_id"), workflow.get("id") if isinstance(workflow, dict) else -1),
            "RUN")
    require(isinstance(workflow, dict) and workflow.get("path") == WORKFLOW
            and _exact_int(workflow.get("id"), run.get("workflow_id")), "WORKFLOW")


def validate_metadata(run: dict, workflow: dict, artifacts: dict, *,
                      repository: str, source_sha: str, source_tree: str,
                      workflow_sha256: str, driver_sha256: str,
                      run_id: int, run_attempt: int) -> dict:
    validate_run(run, workflow, repository=repository, source_sha=source_sha, source_tree=source_tree,
                 workflow_sha256=workflow_sha256, driver_sha256=driver_sha256, run_id=run_id, run_attempt=run_attempt)
    require(isinstance(artifacts, dict) and isinstance(artifacts.get("artifacts"), list)
            and _exact_int(artifacts.get("total_count"), len(artifacts["artifacts"])),
            "ARTIFACT")
    expected_name = f"windows-overflow-pilot-{source_sha}-{run_id}-{run_attempt}"
    matches = [a for a in artifacts["artifacts"] if isinstance(a, dict)
               and a.get("name") == expected_name]
    require(len(matches) == 1, "ARTIFACT")
    artifact = matches[0]
    digest = artifact.get("digest")
    require(artifact.get("expired") is False
            and type(artifact.get("size_in_bytes")) is int
            and 0 < artifact["size_in_bytes"] <= MAX_ARCHIVE
            and isinstance(artifact.get("workflow_run"), dict)
            and _exact_int(artifact["workflow_run"].get("id"), run_id)
            and artifact["workflow_run"].get("head_sha") == source_sha
            and _hex(digest[7:] if isinstance(digest, str) and digest.startswith("sha256:") else None, 64),
            "ARTIFACT")
    artifact_id = artifact.get("id")
    expected_url = f"https://api.github.com/repos/{repository}/actions/artifacts/{artifact_id}/zip"
    require(type(artifact_id) is int and artifact_id > 0
            and artifact.get("archive_download_url") == expected_url, "ARTIFACT")
    return artifact


def github_json(url: str, token: str) -> dict:
    request = urllib.request.Request(url, headers={
        "Accept": "application/vnd.github+json", "Authorization": f"Bearer {token}",
        "X-GitHub-Api-Version": "2022-11-28"})
    with urllib.request.build_opener(_NoRedirect).open(request, timeout=20) as response:
        require(response.status == 200, "API")
        data = response.read(2_000_001)
    require(len(data) <= 2_000_000, "API")
    return json.loads(data)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, msg, headers, newurl):
        return None


def _signed_artifact_url(value: str) -> bool:
    parsed = urllib.parse.urlsplit(value)
    host = (parsed.hostname or "").lower()
    query = urllib.parse.parse_qs(parsed.query)
    github_signed = host.endswith(".actions.githubusercontent.com") and bool(parsed.query)
    azure_signed = (host.endswith(".blob.core.windows.net")
                    and all(query.get(key) for key in ("sig", "se", "sp"))
                    and "r" in query["sp"][0])
    return (parsed.scheme == "https" and parsed.username is None
            and parsed.password is None and parsed.port in (None, 443)
            and (github_signed or azure_signed) and parsed.fragment == "")
