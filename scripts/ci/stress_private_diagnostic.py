"""Seal bounded stress failure markers before the hosted runner is discarded."""
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/ops"))
from check_evidence_certificate import check, reviewed_pin

CASES = {"stress", "asan", "lsan", "msan", "tsan", "perf", "sql_parser", "dataframe_conversion"}
RECEIPT = set("local_output input run_metadata artifact_metadata identity artifact_identity artifact_digest artifact_size archive_url artifact_run download zip_digest zip_contents local_recheck receipt_write receipt_complete transport_error http_error".split())
SUITE = {"smoke_cargo_failed", "nightly_cargo_failed", "nightly_log_failed", "nightly_count_failed"}


def markers(path, allowed, http=False):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return []
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
            raise ValueError("invalid marker file")
        data = stream.read(513)
    if len(data) > 512:
        raise ValueError("oversized markers")
    lines = data.decode("ascii").splitlines()
    if len(lines) > 24 or any(value not in allowed and not (
            http and re.fullmatch(r"http_[1-5][0-9]{2}", value)) for value in lines):
        raise ValueError("invalid markers")
    return lines


def seal(private, cases, source, run, cert, pin):
    if private.is_symlink() or not private.is_dir() or private.stat().st_uid != os.getuid() or stat.S_IMODE(private.stat().st_mode) != 0o700:
        raise ValueError("invalid directory")
    if not re.fullmatch("[a-f0-9]{40}", source) or not re.fullmatch("[1-9][0-9]{0,19}", run):
        raise ValueError("invalid identity")
    if not (len(cases) == 1 and cases[0] in CASES or cases == ["sql_parser", "dataframe_conversion"]):
        raise ValueError("invalid cases")
    records = {}
    for case in cases:
        records[case] = markers(private / f"{case}-receipt-stages.private", RECEIPT, http=True)
    if cases == ["lsan"]:
        for field, allowed in {
            "build": set("setup validate_output validate_target prepare_outputs docker_launch dependencies shared_library static_library verify_outputs identity".split()),
            "result": {"build_passed", "build_failed"},
            "guard": {"guard_passed", "guard_failed"},
        }.items():
            records["parser_" + field] = markers(private / f"lsan-parser-{field}.private", allowed)
    if cases == ["stress"]:
        records["suite"] = markers(private / "suite-stages.private", SUITE)
    payload = json.dumps(dict(source=source, run=run, stages=records), sort_keys=True).encode()
    check(cert, pin, minimum_seconds=86400)
    cipher = subprocess.run(["openssl", "cms", "-encrypt", "-binary", "-aes-256-cbc",
                             "-outform", "DER", str(cert)], input=payload, capture_output=True,
                            timeout=15, check=True).stdout
    if not 0 < len(cipher) <= 16384:
        raise ValueError("ciphertext size")
    directory = private.parent / "stress-diagnostic-export"
    directory.mkdir(mode=0o700)
    with (directory / "evidence.cms").open("xb") as output:
        output.write(cipher)


if __name__ == "__main__":
    os.umask(0o077)
    try:
        seal(Path(os.environ["RUNNER_TEMP"]) / "stress-private", sys.argv[1:],
             os.environ["GITHUB_SHA"], os.environ["GITHUB_RUN_ID"],
             ROOT / ".github/ops/native-evidence-cert.pem",
             reviewed_pin(ROOT / "scripts/ops/s04_inspect_seal.py"))
    except Exception:
        raise SystemExit("STRESS_DIAGNOSTIC_SEAL_FAILED") from None
