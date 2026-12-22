"""Retain only the parser watchdog category and stage in a sealed diagnostic record."""
import base64
import os
from pathlib import Path
import re
import subprocess


def verdict(lines):
    allowed = {
        "budget": {"initial", "reservation", "running", "final"},
        "storage_check": {"initial", "running", "final"},
        "child": {"start", "exit"},
    }
    found = []
    for line in lines:
        match = re.fullmatch(
            rb"watchdog_reason=(\w+) stage=(\w+)( status=-?\d+)?\n", line
        )
        if match:
            reason, stage = (word.decode("ascii") for word in match.groups()[:2])
            if stage in allowed.get(reason, ()) and bool(match[3]) == (stage == "exit"):
                found.append((reason, stage))
    if len(found) != 1:
        raise ValueError
    return found[0]


def seal_failure(directory, case):
    guard = (directory / f"{case}-parser-guard.private").read_bytes()
    if guard == b"guard_failed\n":
        with (directory / f"{case}-parser.output.private.log").open("rb") as stream:
            reason, stage = verdict(stream)
    elif guard == b"guard_passed\n" and (
        directory / f"{case}-parser-result.private"
    ).read_bytes() == b"build_failed\n":
        reason = "build"
        stages = (directory / f"{case}-parser-build.private").read_text().splitlines()
        stage = stages[-1] if stages else "start"
        if stage not in {"start", "setup", "docker_launch", "dependencies", "shared_library",
                         "static_library", "validate_output", "validate_target",
                         "prepare_outputs", "verify_outputs", "identity"}:
            raise ValueError
    else:
        raise ValueError
    public_key = Path(__file__).with_name("stress_verdict_public.pem")
    sealed = subprocess.check_output(
        ["openssl", "pkeyutl", "-encrypt", "-pubin", "-inkey", str(public_key),
         "-pkeyopt", "rsa_padding_mode:oaep", "-pkeyopt", "rsa_oaep_md:sha256",
         "-pkeyopt", "rsa_mgf1_md:sha256"],
        input=f"{reason} {stage}".encode("ascii"), stderr=subprocess.DEVNULL,
    )
    if len(sealed) != 384:
        raise ValueError
    print("STRESS_SEALED_VERDICT_V1=" + base64.b64encode(sealed).decode("ascii"))


if __name__ == "__main__":
    try:
        from stress_guarded_command import CASES
        case = os.environ["STRESS_CASE_ID"]
        if case not in CASES:
            raise ValueError
        seal_failure(Path(os.environ["RUNNER_TEMP"]) / "stress-private", case)
    except Exception:
        raise SystemExit("STRESS_PRIVATE_RECEIPT_FAILED") from None
