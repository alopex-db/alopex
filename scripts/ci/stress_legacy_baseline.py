"""Install the reviewed Git-tracked performance reference before measurement."""
from datetime import date, datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess

from stress_public_case import BASELINE, PERF_METRICS

WORKSPACE = Path(__file__).resolve().parents[2]
SHA40 = re.compile(r"[0-9a-f]{40}\Z")
BASELINES = frozenset(PERF_METRICS)


def check_expiration(today: date, expires_on: str) -> None:
    if today >= date.fromisoformat(expires_on):
        raise SystemExit("STRESS_PERF_REFERENCE_EXPIRED")


def read_reference(path: Path, digest: str) -> dict[str, bytes]:
    body = path.read_bytes()
    if hashlib.sha256(body).hexdigest() != digest:
        raise ValueError("REFERENCE")
    metrics = json.loads(body)
    if set(metrics) != BASELINES:
        raise ValueError("REFERENCE")
    files = {}
    for name, values in metrics.items():
        if set(values) != PERF_METRICS[name]:
            raise ValueError("REFERENCE")
        payload = json.dumps({"metrics": values}, allow_nan=False).encode()
        if not all(type(v) in (int, float) and math.isfinite(v) and v >= 0 for v in values.values()):
            raise ValueError("REFERENCE")
        files[name] = payload
    return files


def write_baselines(workspace: Path, files: dict[str, bytes]) -> None:
    target = workspace / "target"
    if target.is_symlink():
        raise ValueError("OUTPUT")
    target.mkdir(mode=0o700, exist_ok=True)
    destination = target / "stress-baselines"
    if destination.exists() or destination.is_symlink():
        raise ValueError("OUTPUT")
    destination.mkdir(mode=0o700)
    created = []
    try:
        for name in sorted(BASELINES):
            output = destination / name
            descriptor = os.open(output, os.O_WRONLY | os.O_CREAT | os.O_EXCL |
                                 os.O_NOFOLLOW, 0o600)
            created.append(output)
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(files[name])
    except OSError:
        for output in created:
            output.unlink(missing_ok=True)
        raise ValueError("OUTPUT") from None


def main() -> None:
    os.umask(0o077)
    source = os.environ.get("GITHUB_SHA", "")
    if (not SHA40.fullmatch(source)
            or os.environ.get("GITHUB_WORKSPACE") != str(WORKSPACE)
            or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted"):
        raise ValueError("SOURCE")
    head = subprocess.check_output(
        ["git", "-C", str(WORKSPACE), "rev-parse", "HEAD"],
        text=True, timeout=15).strip()
    if head != source:
        raise ValueError("SOURCE")
    # Read from the exact checkout. Actions artifact retention applies only to
    # the calibration evidence, never to the reference used by later runs.
    check_expiration(datetime.now(timezone.utc).date(), BASELINE["expires_on"])
    files = read_reference(WORKSPACE / "scripts/ci/stress-perf-reference.json", BASELINE["reference_sha256"])
    write_baselines(WORKSPACE, files)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, TypeError, KeyError,
            subprocess.CalledProcessError, subprocess.TimeoutExpired):
        raise SystemExit("STRESS_LEGACY_BASELINE_REJECTED") from None
