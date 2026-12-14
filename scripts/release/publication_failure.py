#!/usr/bin/env python3
"""Create, retain, verify and clean up an independent publication-failure bundle."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import os

import publication_record as contract


def source_commit(run_id: str, fallback: str) -> str:
    token = os.environ.get("GITHUB_TOKEN", "")
    if not token:
        return fallback
    request = urllib.request.Request(
        f"https://api.github.com/repos/alopex-db/alopex/actions/runs/{run_id}",
        headers={"Accept": "application/vnd.github+json",
                 "Authorization": f"Bearer {token}",
                 "X-GitHub-Api-Version": "2022-11-28"},
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        run = json.load(response)
    if run.get("head_repository", {}).get("full_name") != "alopex-db/alopex":
        raise ValueError("source run repository mismatch")
    commit = run.get("head_sha", "")
    if len(commit) != 40 or any(c not in "0123456789abcdef" for c in commit):
        raise ValueError("source run commit is invalid")
    return commit


def public_pair(reporter: Path, json_path: Path, payload: dict,
                raw_json: bytes, raw_md: bytes) -> dict[str, bytes]:
    """Keep a valid public pair byte-identical, or render an allowlisted copy."""
    try:
        if (set(payload) != {"schema", "version", "started_at", "completed_at",
                            "outcome", "failure_stage", "environment", "identity",
                            "suite", "verifier_commit", "steps"}
                or not isinstance(payload.get("steps"), list)
                or any(not isinstance(step, dict) or set(step) != {
                    "name", "status", "description", "duration_ms",
                    "log_excerpt", "diagnostics",
                } for step in payload["steps"])):
            raise ValueError("report fields are not in the public allowlist")
        subprocess.run(["python3", str(reporter), "validate-report",
                        "--results", str(json_path)], check=True, capture_output=True)
        with tempfile.TemporaryDirectory(prefix="issue431-check-") as temp:
            subprocess.run(["python3", str(reporter), "render", "--results",
                            str(json_path), "--output-dir", temp],
                           check=True, capture_output=True)
            if Path(temp, json_path.with_suffix(".md").name).read_bytes() == raw_md:
                return {"json": raw_json, "md": raw_md}
    except (OSError, ValueError, subprocess.CalledProcessError):
        pass

    public_fields = {"schema", "version", "started_at", "completed_at", "outcome",
                     "failure_stage", "environment", "identity", "suite",
                     "verifier_commit", "steps"}
    environment_fields = {"package_source", "rust", "nim", "python"}
    identity_fields = {"commit", "tag", "run_id", "run_attempt", "run_url",
                       "responsibility"}
    step_fields = {"name", "status", "description", "duration_ms",
                   "log_excerpt", "diagnostics"}
    safe = {k: v for k, v in payload.items() if k in public_fields}
    safe["environment"] = {k: v for k, v in payload["environment"].items()
                           if k in environment_fields}
    safe["identity"] = {k: v for k, v in payload["identity"].items()
                        if k in identity_fields}
    safe["steps"] = [
        {**{k: v for k, v in step.items() if k in step_fields},
         "log_excerpt": [], "diagnostics": []}
        for step in payload["steps"]
    ]
    with tempfile.TemporaryDirectory(prefix="issue431-public-") as temp:
        safe_path = Path(temp) / json_path.name
        safe_path.write_text(json.dumps(safe, ensure_ascii=False, indent=2) + "\n",
                             encoding="utf-8")
        subprocess.run(["python3", str(reporter), "render", "--results",
                        str(safe_path), "--output-dir", temp],
                       check=True, capture_output=True)
        subprocess.run(["python3", str(reporter), "validate-report", "--results",
                        str(safe_path)], check=True, capture_output=True)
        return {"json": safe_path.read_bytes(),
                "md": safe_path.with_suffix(".md").read_bytes()}


def prepare(root: Path, run_id: str, attempt: int, version: str,
            publisher_commit: str, stage: str, output: Path) -> dict:
    publisher_commit = source_commit(run_id, publisher_commit)
    report_candidates = list(root.glob("v*.json"))
    if version in {"", "unknown"} and len(report_candidates) == 1:
        try:
            candidate_version = json.loads(report_candidates[0].read_text(encoding="utf-8"))["version"]
            if isinstance(candidate_version, str):
                version = candidate_version
        except (OSError, ValueError, KeyError, TypeError):
            version = "unknown"
    record = {
        "schema": contract.SCHEMA, "repository": "alopex-db/alopex",
        "version": version, "run_id": run_id, "publication_attempt": attempt,
        "publisher_commit": publisher_commit, "outcome": "failure",
        "stage": stage, "source_artifact": f"release-verification-{run_id}-{attempt}",
        "verification": None,
    }
    contract.validate(record)
    originals = None
    reports = report_candidates
    if len(reports) == 1:
        json_path = reports[0]
        md_path = json_path.with_suffix(".md")
        try:
            payload = json.loads(json_path.read_text(encoding="utf-8"))
            if (md_path.is_file() and payload["version"] == version
                    and payload["identity"]["run_id"] == run_id
                    and payload["identity"]["run_attempt"] == attempt
                    and payload["verifier_commit"] == publisher_commit):
                reporter = Path(__file__).parent / "verify-release/report.py"
                raw_json, raw_md = json_path.read_bytes(), md_path.read_bytes()
                originals = public_pair(reporter, json_path, payload, raw_json, raw_md)
                record["verification"] = {
                    "producing_attempt": attempt, "outcome": payload["outcome"],
                    "sha256": {ext: hashlib.sha256(data).hexdigest()
                               for ext, data in originals.items()},
                }
        except (OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError):
            # Unsafe or malformed original evidence stays in the run artifact.
            # It is never copied into a public failure branch.
            originals = None
            record["verification"] = None
    if record["verification"] is None:
        record["source_artifact"] = f"release-verification-{run_id}-{attempt}"
    blobs = {}
    if originals:
        record["version"] = version
        prefix = contract.original_stem(record)
        blobs.update({prefix + "." + ext: data for ext, data in originals.items()})
    prefix = contract.stem(record)
    blobs[prefix + ".json"] = (json.dumps(record, ensure_ascii=False, indent=2) + "\n").encode()
    blobs[prefix + ".md"] = contract.render(record)
    contract.verify_bundle(record, blobs)
    output.mkdir(parents=True, exist_ok=False)
    for name, data in blobs.items():
        target = output / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    return record


def load_bundle(root: Path):
    files = [p for p in root.rglob("*") if p.is_file()]
    records = [p for p in files if p.name.endswith("-publication-failure.json")]
    if len(records) != 1 or any(p.is_symlink() for p in root.rglob("*")):
        raise ValueError("invalid publication failure bundle inventory")
    record = json.loads(records[0].read_text(encoding="utf-8"))
    blobs = {p.relative_to(root).as_posix(): p.read_bytes() for p in files}
    contract.verify_bundle(record, blobs)
    return record, blobs


def git(*args, check=True):
    return subprocess.run(["git", *args], check=check, capture_output=True)


def retain(root: Path, projection=False) -> str:
    record, blobs = load_bundle(root)
    branch = (f"report/verify-release-failure-v{record['version']}-"
              f"{record['run_id']}-{record['publication_attempt']}")
    if projection:
        branch += "-public-" + contract.bundle_digest(blobs)
    remote = git("ls-remote", "--exit-code", "--heads", "origin", branch, check=False)
    if remote.returncode == 0:
        ref = "refs/remotes/origin/" + branch
        git("fetch", "origin", f"refs/heads/{branch}:{ref}")
        for path, data in blobs.items():
            if git("show", f"{ref}:{path}").stdout != data:
                raise ValueError("refusing to overwrite immutable publication evidence")
        return branch
    if remote.returncode != 2:
        raise RuntimeError("cannot determine existing publication branch")
    git("fetch", "origin", record["publisher_commit"])
    git("switch", "-c", branch, record["publisher_commit"])
    for path, data in blobs.items():
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    git("add", "--", *sorted(blobs))
    git("-c", "user.name=github-actions[bot]", "-c",
        "user.email=41898282+github-actions[bot]@users.noreply.github.com",
        "commit", "-m", "docs(release): retain publication failure evidence")
    git("push", "origin", f"HEAD:refs/heads/{branch}")
    return branch


def confirm(root: Path, attempts=20, interval=15, branch="", projection=False):
    record, blobs = load_bundle(root)
    repository = os.environ.get("DOCS_REPOSITORY", "alopex-db/docs")
    if repository != "alopex-db/docs":
        raise ValueError("invalid docs repository")
    if branch and branch != "fix/431-report-failure-ingest":
        raise ValueError("invalid docs branch")
    ref = branch or "main"
    failure_prefix = contract.stem(record)
    projected_prefix = contract.projection_failure_stem(record, contract.bundle_digest(blobs)) if projection else failure_prefix
    original = contract.original_stem(record)
    original_paths = ({f"{original}.{ext}" for ext in ("json", "md")}
                      if original else set())
    snapshot = contract.original_snapshot_stem(record) if original else None

    def public_bytes(path, expected, attempt):
        url = (f"https://raw.githubusercontent.com/{repository}/{ref}/{path}"
               f"?publication={attempt}-{hashlib.sha256(expected).hexdigest()[:12]}")
        with urllib.request.urlopen(url, timeout=15) as response:
            return response.read(contract.MAX_BYTES + 1)

    for attempt in range(attempts):
        try:
            for path, expected in blobs.items():
                if path in original_paths:
                    continue
                destination = projected_prefix + path[len(failure_prefix):]
                if public_bytes(destination, expected, attempt) != expected:
                    raise ValueError("public bytes differ")
            if original:
                canonical = {f"{original}.{ext}": blobs[f"{original}.{ext}"]
                             for ext in ("json", "md")}
                try:
                    canonical_matches = all(public_bytes(path, expected, attempt) == expected
                                            for path, expected in canonical.items())
                except urllib.error.HTTPError as error:
                    if error.code != 404:
                        raise
                    canonical_matches = False
                if not canonical_matches:
                    snapshot_pair = {f"{snapshot}.{ext}": canonical[f"{original}.{ext}"]
                                     for ext in ("json", "md")}
                    if not all(public_bytes(path, expected, attempt) == expected
                               for path, expected in snapshot_pair.items()):
                        raise ValueError("public original verification bytes differ")
            return
        except (urllib.error.URLError, TimeoutError, ValueError):
            if attempt + 1 < attempts:
                time.sleep(interval)
    raise RuntimeError("docs did not publish the exact publication evidence bundle")


def cleanup(root: Path, projection=False, source_ref_inventory=None):
    record, blobs = load_bundle(root)
    if projection:
        return cleanup_projection(record, blobs, source_ref_inventory)
    branches = [f"report/verify-release-failure-v{record['version']}-{record['run_id']}-{record['publication_attempt']}"]
    if record.get("verification"):
        branches.append(f"report/verify-release-v{record['version']}-{record['run_id']}-{record['verification']['producing_attempt']}")
    for branch in branches:
        remote = git("ls-remote", "--exit-code", "--heads", "origin", branch, check=False)
        if remote.returncode == 0:
            git("push", "origin", "--delete", branch)
        elif remote.returncode != 2:
            raise RuntimeError("cannot confirm report branch state")


def cleanup_projection(record, blobs, inventory_path):
    """Delete only pinned old owners and the exact public projection, atomically."""
    if inventory_path is None:
        raise ValueError("source ref ownership inventory required")
    inventory = {row["ref"]: row["sha"] for row in json.loads(Path(inventory_path).read_text())}
    base = f"report/verify-release-failure-v{record['version']}-{record['run_id']}-{record['publication_attempt']}"
    projection = base + "-public-" + contract.bundle_digest(blobs)
    branches = [projection, base]
    if record.get("verification"):
        branches.append(f"report/verify-release-v{record['version']}-{record['run_id']}-{record['verification']['producing_attempt']}")
    snapshots = []
    for branch in branches:
        ref = "refs/heads/" + branch
        remote = git("ls-remote", "--exit-code", "--heads", "origin", branch, check=False)
        if remote.returncode == 2:
            continue
        if remote.returncode != 0:
            raise RuntimeError("cannot confirm report ref ownership")
        oid = remote.stdout.decode().split()[0]
        if branch == projection:
            local = "refs/remotes/origin/" + branch
            git("fetch", "origin", f"{ref}:{local}")
            if git("rev-parse", local).stdout.decode().strip() != oid:
                raise ValueError("projection ref moved during cleanup")
            if any(git("show", f"{local}:{path}").stdout != data for path, data in blobs.items()):
                raise ValueError("projection ref bytes mismatch")
        elif inventory.get(ref) != oid:
            raise ValueError("source ref ownership mismatch")
        snapshots.append((ref, oid))
    if snapshots:
        git("push", "--atomic", *(f"--force-with-lease={ref}:{oid}" for ref, oid in snapshots),
            "origin", *(":" + ref for ref, oid in snapshots))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("prepare")
    p.add_argument("--root", type=Path, required=True)
    p.add_argument("--run-id", required=True)
    p.add_argument("--attempt", type=int, required=True)
    p.add_argument("--version", required=True)
    p.add_argument("--publisher-commit", required=True)
    p.add_argument("--stage", choices=sorted(contract.STAGES), required=True)
    p.add_argument("--output", type=Path, required=True)
    for name in ("retain", "confirm", "cleanup"):
        command = sub.add_parser(name)
        command.add_argument("--root", type=Path, required=True)
        command.add_argument("--projection", action="store_true")
        if name == "cleanup":
            command.add_argument("--source-ref-inventory", type=Path)
        if name == "confirm":
            command.add_argument("--branch", default="")
    args = parser.parse_args()
    if args.command == "prepare":
        prepare(args.root, args.run_id, args.attempt, args.version,
                args.publisher_commit, args.stage, args.output)
    elif args.command == "retain":
        print(retain(args.root, projection=args.projection))
    elif args.command == "confirm":
        confirm(args.root, branch=args.branch, projection=args.projection)
    else:
        cleanup(args.root, projection=args.projection, source_ref_inventory=args.source_ref_inventory)


if __name__ == "__main__":
    main()
