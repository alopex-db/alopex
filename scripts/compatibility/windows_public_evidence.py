"""Validate and admit the plaintext-only Windows public acceptance artifact."""
from __future__ import annotations

import hashlib
import io
import json
import os
import re
from pathlib import Path
import stat
import subprocess
import sys
import urllib.error
import urllib.request
import zipfile

from windows_pilot_attestation import (
    AdmissionError, MAX_ARCHIVE, REPO_ROOT, WORKFLOW, _NoRedirect, _signed_artifact_url, github_json, require,
    sha256_file, validate_metadata,
)

PILOT = "windows-overflow-pilot"
FULL = "windows-overflow"
CASES = {PILOT: "WINDOWS_OVERFLOW_PILOT", FULL: "WINDOWS_OVERFLOW_PUBLIC"}
SCHEMAS = {PILOT: "alopex.windows-overflow-pilot/v2", FULL: "alopex.windows-overflow-public/v2"}
ADMISSION = "alopex.windows-overflow-pilot-admission/v2"
ERRORS = frozenset("PREPARE TOOLCHAIN PARSER NORMAL INSTRUMENTED LEGACY VERIFY CLEANUP PILOT "
                   "STORAGE TIME_BUDGET SOURCE CASE EVIDENCE PHYSICAL_SPACE VOLUME_COVERAGE "
                   "STOP_FAILURE OLD_WHEEL".split())
MAX_JSON = 16_384


def decimal(value):
    return isinstance(value, str) and value.isascii() and value.isdigit() and 0 < len(value) <= 19 and value[0] != "0"


def checkout_identity():
    def git(ref):
        return subprocess.check_output(["git", "-C", str(REPO_ROOT), "rev-parse", ref],
                                       text=True, stderr=subprocess.DEVNULL, timeout=10).strip()
    sha = git("HEAD")
    require(sha == os.environ["GITHUB_SHA"], "SOURCE")
    return {"source_sha": sha, "source_tree": git("HEAD^{tree}"),
            "workflow_sha256": sha256_file(REPO_ROOT / WORKFLOW),
            "driver_sha256": sha256_file(REPO_ROOT / "scripts/compatibility/windows_overflow_public.py")}


def decode(raw):
    def unique(pairs):
        obj = dict(pairs)
        require(len(obj) == len(pairs), "PUBLIC")
        return obj
    require(0 < len(raw) <= MAX_JSON, "PUBLIC")
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique)


def result(suite, passed, code, identity, run_id, attempt):
    require(suite in CASES and type(passed) is bool and decimal(run_id) and decimal(attempt), "PUBLIC")
    require((passed and code is None) or (not passed and code in ERRORS), "PUBLIC")
    return {"schema": SCHEMAS[suite], "case": CASES[suite], "outcome": "passed" if passed else "failed",
            "error_code": code, **identity, "run_id": run_id, "run_attempt": attempt}


def validate_report(raw, suite, identity, run_id, attempt):
    obj = decode(raw)
    require(isinstance(obj, dict), "PUBLIC")
    expected = result(suite, obj.get("outcome") == "passed", obj.get("error_code"), identity, run_id, attempt)
    require(obj == expected, "PUBLIC")
    return obj


def write_result(directory, suite, passed, error_code=None):
    directory = Path(directory)
    directory.mkdir(exist_ok=True, parents=True)
    require(not directory.is_symlink() and not any(directory.iterdir()), "EXPORT")
    obj = result(suite, passed, error_code, checkout_identity(), os.environ["GITHUB_RUN_ID"],
                 os.environ["GITHUB_RUN_ATTEMPT"])
    with (directory / "public.json").open("x", encoding="utf-8") as stream:
        json.dump(obj, stream, sort_keys=True)
        stream.write("\n")


def audit(directory):
    path = directory / "public.json"
    require(not directory.is_symlink() and set(directory.iterdir()) == {path} and
            not path.is_symlink() and path.is_file() and path.stat().st_size <= MAX_JSON, "EXPORT")
    validate_report(path.read_bytes(), os.environ["ALOPEX_ACCEPTANCE_SUITE"], checkout_identity(),
                    os.environ["GITHUB_RUN_ID"], os.environ["GITHUB_RUN_ATTEMPT"])


def download_public_zip(artifact, token):
    """Keep the bounded pilot ZIP in memory until its contents have been admitted."""
    opener = urllib.request.build_opener(_NoRedirect)
    request = urllib.request.Request(artifact["archive_download_url"], headers={
        "Accept": "application/vnd.github+json", "Authorization": f"Bearer {token}",
        "X-GitHub-Api-Version": "2022-11-28"})
    try:
        with opener.open(request, timeout=20):
            raise AdmissionError("DOWNLOAD")
    except urllib.error.HTTPError as error:
        require(error.code == 302, "DOWNLOAD")
        location = error.headers.get("Location", "")
        error.close()
    require(_signed_artifact_url(location), "DOWNLOAD_REDIRECT")
    request = urllib.request.Request(location, headers={"Accept": "application/zip"})
    with opener.open(request, timeout=60) as response:
        require(response.status == 200, "DOWNLOAD")
        data = response.read(MAX_ARCHIVE + 1)
        require(0 < len(data) <= MAX_ARCHIVE, "DOWNLOAD_SIZE")
        return data


def verify_zip(data, artifact, identity, run_id, attempt):
    require(len(data) == artifact["size_in_bytes"] <= MAX_ARCHIVE, "ARCHIVE")
    require(hashlib.sha256(data).hexdigest() == artifact["digest"][7:], "ARTIFACT_DIGEST")
    archive = io.BytesIO(data)
    with zipfile.ZipFile(archive) as bundle:
        require(bundle.namelist() == ["public.json"], "ARCHIVE")
        entry = bundle.infolist()[0]
        require(0 < entry.file_size <= MAX_JSON and not entry.is_dir() and
                stat.S_IFMT(entry.external_attr >> 16) in (0, stat.S_IFREG), "ARCHIVE")
        report = validate_report(bundle.read(entry), PILOT, identity, run_id, attempt)
        require(report["outcome"] == "passed", "PILOT")


def admit(output):
    repo = os.environ["GITHUB_REPOSITORY"]
    require(re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo) is not None, "INPUT")
    token = os.environ["GITHUB_TOKEN"]
    run_id = os.environ["ALOPEX_PILOT_RUN_ID"]
    attempt = os.environ["ALOPEX_PILOT_RUN_ATTEMPT"]
    require(token and decimal(run_id) and decimal(attempt), "INPUT")
    identity = checkout_identity()
    base = f"https://api.github.com/repos/{repo}/actions"
    run = github_json(f"{base}/runs/{run_id}", token)
    workflow_id = run.get("workflow_id")
    require(type(workflow_id) is int and workflow_id > 0, "RUN")
    workflow = github_json(f"{base}/workflows/{workflow_id}", token)
    artifacts = github_json(f"{base}/runs/{run_id}/artifacts?per_page=100", token)
    artifact = validate_metadata(run, workflow, artifacts, repository=repo, **identity,
                                 run_id=int(run_id), run_attempt=int(attempt))
    require(artifacts["total_count"] == 1 and artifact["size_in_bytes"] <= MAX_ARCHIVE, "ARTIFACT")
    verify_zip(download_public_zip(artifact, token), artifact, identity, run_id, attempt)
    receipt = {"schema": ADMISSION, **identity, "pilot_run_id": run_id, "pilot_run_attempt": attempt,
               "artifact_sha256": artifact["digest"][7:], "admitted": True}
    with output.open("x", encoding="utf-8") as stream:
        json.dump(receipt, stream, sort_keys=True)


def validate_admission(path):
    path = Path(path)
    require(not path.is_symlink() and path.is_file() and path.stat().st_size <= MAX_JSON, "PILOT")
    receipt = decode(path.read_bytes())
    identity = checkout_identity()
    require(isinstance(receipt, dict) and set(receipt) == set(identity) | {
        "schema", "pilot_run_id", "pilot_run_attempt", "artifact_sha256", "admitted"}, "PILOT")
    require(receipt["schema"] == ADMISSION and receipt["admitted"] is True and
            all(receipt[k] == v for k, v in identity.items()) and decimal(receipt["pilot_run_id"]) and
            decimal(receipt["pilot_run_attempt"]) and isinstance(receipt["artifact_sha256"], str) and
            re.fullmatch(r"[a-f0-9]{64}", receipt["artifact_sha256"]), "PILOT")
    return receipt


def main(argv=None):
    try:
        if argv is None:
            argv = sys.argv[1:]
        require(len(argv) == 2 and argv[0] in ("audit", "admit"), "INPUT")
        if argv[0] == "audit":
            audit(Path(argv[1]))
        else:
            admit(Path(argv[1]))
    except AdmissionError as exc:
        print("WINDOWS_PUBLIC_" + exc.code, file=sys.stderr)
        return 1
    except Exception:
        print("WINDOWS_PUBLIC_EVIDENCE", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
