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


def main():
    directory = Path(os.environ["RUNNER_TEMP"]) / "stress-private"
    case = os.environ.get("STRESS_CASE_ID", "tsan")
    if case not in {"tsan", "msan"}:
        raise ValueError
    marker = directory / f"{case}-parser-guard.private"
    if marker.read_bytes() == b"guard_passed\n":
        return
    if marker.read_bytes() != b"guard_failed\n":
        raise ValueError
    with (directory / f"{case}-parser.output.private.log").open("rb") as stream:
        reason, stage = verdict(stream)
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
        main()
    except Exception:
        raise SystemExit("STRESS_PRIVATE_RECEIPT_FAILED") from None
