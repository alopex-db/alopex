"""Produce and validate the public Rustfmt receipt. Raw logs stay local."""

import argparse
import hashlib
import json
import platform
import re
import subprocess
from pathlib import Path

MARKER = "<!-- alopex-rustfmt-v1 -->"
COMMAND = ["cargo", "fmt", "--all", "--", "--check"]
# Update alongside the Rustfmt job when adopting a newer formatter.
FORMATTER = "rustfmt 1.12.0-stable (4fe83d837d 2026-12-22)"
SYSTEMS = {"Darwin", "Linux", "Windows"}
ARCHES = {"arm64", "aarch64", "x86_64", "AMD64"}


def valid(receipt, head, base):
    if not isinstance(receipt, dict) or set(receipt) != {
        "head", "base", "command", "exit_code", "environment", "log_sha256"
    }:
        return False
    env = receipt["environment"]
    return (
        receipt["head"] == head and receipt["base"] == base
        and receipt["command"] == COMMAND and type(receipt["exit_code"]) is int
        and receipt["exit_code"] == 0 and isinstance(env, dict)
        and set(env) == {"os", "arch", "formatter"}
        and env["os"] in SYSTEMS and env["arch"] in ARCHES
        and env["formatter"] == FORMATTER
        and isinstance(receipt["log_sha256"], str)
        and re.fullmatch("[0-9a-f]{64}", receipt["log_sha256"]) is not None
    )


def produce(base, log):
    def git(*args):
        return subprocess.check_output(["git", *args], text=True).strip()

    head = git("rev-parse", "HEAD")
    base = git("rev-parse", "--verify", base + "^{commit}")
    if git("status", "--porcelain", "--untracked-files=all"):
        raise SystemExit("Commit changes and use a clean checkout before attesting")
    subprocess.run(["git", "merge-base", "--is-ancestor", base, head], check=True)
    root = Path(git("rev-parse", "--show-toplevel")).resolve()
    if Path.cwd() != root or root in log.resolve().parents:
        raise SystemExit("Run at repository root and keep the private log outside the checkout")
    formatter = subprocess.check_output(["cargo", "fmt", "--version"], text=True).strip()
    if formatter != FORMATTER:
        raise SystemExit("Select the documented formatter toolchain")
    with log.open("xb") as output:
        result = subprocess.run(COMMAND, stdout=output, stderr=subprocess.STDOUT)
    if result.returncode:
        raise SystemExit(result.returncode)
    receipt = dict(head=head, base=base, command=COMMAND, exit_code=result.returncode,
                   environment=dict(os=platform.system(), arch=platform.machine(), formatter=formatter),
                   log_sha256=hashlib.sha256(log.read_bytes()).hexdigest())
    if git("rev-parse", "HEAD") != head or git("status", "--porcelain", "--untracked-files=all"):
        raise SystemExit("Checkout changed during verification")
    if not valid(receipt, head, base):
        raise SystemExit("Unsupported environment")
    print(MARKER)
    print(json.dumps(receipt, sort_keys=True))


def select(repo, number, head, base):
    # All API requests are read-only. No comment text is executed or logged.
    def api(path):
        return json.loads(subprocess.check_output(
            ["gh", "api", f"repos/{repo}/{path}"], stderr=subprocess.DEVNULL
        ))

    if subprocess.run(["git", "merge-base", "--is-ancestor", base, head]).returncode:
        return "base-changed"
    bucket = hashlib.sha256(f"{repo}/{number}/{base}".encode()).digest()[0]
    if bucket < 52:
        return "sample-audit"
    comments = api(f"issues/{number}/comments?per_page=100&sort=created&direction=desc")
    for comment in comments:
        body = comment.get("body") or ""
        if not body.startswith(MARKER + "\n") or len(body) > 2048:
            continue
        try:
            if not valid(json.loads(body.split("\n", 1)[1]), head, base):
                continue
        except (ValueError, TypeError):
            continue
        author = comment["user"]["login"]
        if not re.fullmatch("[a-zA-Z0-9-]+", author):
            continue
        if api(f"collaborators/{author}/permission")["permission"] in {"admin", "write", "maintain"}:
            return "attested"
    return "no-eligible-receipt"


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="mode", required=True)
    make = sub.add_parser("produce")
    make.add_argument("base")
    make.add_argument("log", type=Path)
    check = sub.add_parser("select")
    for field in ("repo", "number", "head", "base"):
        check.add_argument(field)
    args = p.parse_args()
    if args.mode == "produce":
        produce(args.base, args.log)
    else:
        try:
            print(select(args.repo, args.number, args.head, args.base))
        except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
            print("receipt-unavailable")
