#!/usr/bin/env python3
"""Run the committed PR contract command before a hosted CI push."""

import argparse
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from scripts.ci.select_verification_domains import select


COMMAND = "bash scripts/ci/run-verification.sh contracts"
PROBE = r'''set -eu
for directory in /opt/homebrew/opt/grep/libexec/gnubin /opt/homebrew/opt/coreutils/libexec/gnubin; do
  if test -d "$directory"; then PATH="$directory:$PATH"; fi
done
export PATH
command -v bash >/dev/null
command -v git >/dev/null
command -v tar >/dev/null
printf 'P\n' | grep -P 'P' >/dev/null
stat -c %a /dev/null >/dev/null
py="$(command -v python3 || true)"
if ! { test -n "$py" && "$py" -c 'import sys; sys.exit(sys.version_info < (3, 11))'; }; then
  uv="$(command -v uv || true)"
  for candidate in /opt/homebrew/bin/uv /usr/local/bin/uv; do
    if test -z "$uv" && test -x "$candidate"; then uv="$candidate"; fi
  done
  test -n "$uv"
  py="$("$uv" python find --no-python-downloads 3.11)"
fi
"$py" -c 'import sys; sys.exit(sys.version_info < (3, 11))'
printf '%s\n' "$py"
'''
RUN = r'''set -eu
for directory in /opt/homebrew/opt/grep/libexec/gnubin /opt/homebrew/opt/coreutils/libexec/gnubin; do
  if test -d "$directory"; then PATH="$directory:$PATH"; fi
done
export PATH
tmp="$(mktemp -d "${TMPDIR:-/tmp}/alopex-pr-preflight.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/repo" "$tmp/bin"
tar -xf - -C "$tmp/repo"
ln -s "$1" "$tmp/bin/python"
ln -s "$1" "$tmp/bin/python3"
export PATH="$tmp/bin:$PATH"
cd "$tmp/repo"
# Git exports repository variables to hooks. The archive must become an
# independent snapshot before its committed verification commands run.
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_PREFIX GIT_COMMON_DIR
unset GIT_OBJECT_DIRECTORY GIT_ALTERNATE_OBJECT_DIRECTORIES
git init -q
git add -A
git -c user.name=Preflight -c user.email=preflight@localhost \
  -c core.hooksPath=/dev/null commit -qm snapshot
test "$(git show HEAD:.github/workflows/release-process.yml | grep -Fc 'run: bash scripts/ci/run-verification.sh contracts')" -eq 1
if [[ "$4" == *'"release"'* || "$4" == *'"ci"'* ]]; then
  bash scripts/ci/run-verification.sh contracts
fi
if [[ "$4" == *'"docs"'* || "$4" == *'"harness"'* ||
      "$4" == *'"release"'* || "$4" == *'"ci"'* ||
      "$4" == *'"security"'* ]]; then
  python3 scripts/ci/check_process_docs.py
  python3 -m unittest scripts.ci.test_check_process_docs \
    scripts.parity.runner.test_report scripts.parity.runner.test_surfaces \
    scripts.parity.test_compat_fixture_contract
fi
if test "$2" = owner || [[ "$4" == *':nim-parser"'* ]]; then
  source scripts/ci/prepare-pr-owner-preflight.sh "$tmp" "$1" "$3" "$4"
fi
if test "$2" = owner; then
  test "$(git show HEAD:.github/workflows/ci.yml | grep -Fc 'run: bash scripts/ci/run-pr-owner.sh')" -eq 1
  bash scripts/ci/run-pr-owner.sh "$3" "$4"
fi
if [[ "$4" == *':nim-parser"'* ]]; then
  bash scripts/test-nim-parser.sh --backend host
fi
'''


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def ssh_hosts():
    config = Path.home() / ".ssh/config"
    if not config.is_file():
        return []
    hosts = []
    for line in config.read_text(encoding="utf-8").splitlines():
        match = re.match(r"\s*Host\s+(.+)", line, re.IGNORECASE)
        if match:
            for host in match.group(1).split():
                if not any(char in host for char in "*?!") and host not in hosts:
                    hosts.append(host)
    return hosts


def probe(prefix, required=()):
    try:
        script = PROBE + "\n" + "\n".join(f"command -v {tool} >/dev/null" for tool in required)
        command = [*prefix, f"sh -c {shlex.quote(script)}"] if prefix else ["sh", "-c", script]
        result = subprocess.run(command, text=True, errors="replace",
                                capture_output=True, timeout=10, check=True)
        return result.stdout.strip().splitlines()[-1]
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired, IndexError):
        return None


def choose_runner(explicit, required=()):
    local = probe([], required)
    if local and not explicit:
        return [], local
    configured = explicit or os.environ.get("ALOPEX_PR_PREFLIGHT_SSH") or \
        subprocess.run(["git", "config", "--get", "alopex.preflightHost"],
                       text=True, capture_output=True).stdout.strip()
    candidates = [configured] if configured else ssh_hosts()
    for host in candidates:
        if not host or host.startswith("-"):
            continue
        prefix = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=4",
                  "-o", "StrictHostKeyChecking=yes", host]
        py = probe(prefix, required)
        if py:
            return prefix, py
    raise RuntimeError(f"no local or configured SSH host has Python 3.11+ and {', '.join(required) or 'base tools'}")


def required_tools(ownership):
    domains = set(ownership["domains"])
    required = set()
    if domains & {"release", "ci"}:
        required.add("ruby")
    if ownership["rust_owner"] or ownership["python_owner"]:
        required.add("cargo")
    if ownership["nim_owner"] or ownership["rust_owner"] or ownership["python_owner"]:
        required.update({"nim", "nimble"})
    return tuple(sorted(required))


def check_workflow(sha):
    workflow = git("show", f"{sha}:.github/workflows/release-process.yml")
    if workflow.count(f"run: {COMMAND}") != 1:
        raise RuntimeError("release contract workflow no longer calls the shared command")
    git("cat-file", "-e", f"{sha}:scripts/ci/run-verification.sh")


def valid_receipt(fields, sha):
    return (
        fields.get("reuse") == "true" and fields.get("source_sha") == sha
        and re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", fields.get("release_tag", "")) is not None
        and re.fullmatch(r"[0-9a-f]{40}", fields.get("release_sha", "")) is not None
        and re.fullmatch(r"[1-9][0-9]*", fields.get("qualification_run", "")) is not None
        and re.fullmatch(r"run-[0-9]+-[0-9]+\.json", fields.get("report", "")) is not None
    )


def route(target_ref, before, sha):
    if target_ref == "refs/heads/main":
        if re.fullmatch(r"[0-9a-f]{40}", before or "") and before != "0" * 40:
            proof = subprocess.run(
                [sys.executable, "scripts/release/check_published_main_reuse.py", before, sha],
                text=True, capture_output=True, check=False,
            )
            fields = dict(line.split("=", 1) for line in proof.stdout.splitlines() if "=" in line)
            if proof.returncode == 0 and valid_receipt(fields, sha):
                return "published-reuse"
    return "product"


def run(sha, runner, python, selected_route, packages=None, domains=None):
    common = Path(git("rev-parse", "--git-common-dir")).resolve()
    logdir = common / "preflight-logs"
    logdir.mkdir(mode=0o700, exist_ok=True)
    log = logdir / f"{sha}.log"
    archive = subprocess.Popen(["git", "archive", "--format=tar", sha],
                               stdout=subprocess.PIPE)
    packages_json = json.dumps(packages or [], separators=(",", ":"))
    domains_json = json.dumps(domains or [], separators=(",", ":"))
    command = ([*runner, f"bash -c {shlex.quote(RUN)} preflight {shlex.quote(python)} {shlex.quote(selected_route)} {shlex.quote(packages_json)} {shlex.quote(domains_json)}"]
               if runner else ["bash", "-c", RUN, "preflight", python, selected_route, packages_json, domains_json])
    try:
        with log.open("wb") as output:
            result = subprocess.run(command, stdin=archive.stdout, stdout=output,
                                    stderr=subprocess.STDOUT, check=False)
    finally:
        archive.stdout.close()
    archive_status = archive.wait()
    if archive_status or result.returncode:
        lines = log.read_text(encoding="utf-8", errors="replace").splitlines()
        print("\n".join(lines[-35:]), file=sys.stderr)
        raise RuntimeError(f"preflight failed (archive={archive_status}, test={result.returncode}); log: {log}")
    print(f"PR preflight passed for {sha} (route={selected_route}); log: {log}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sha", default="HEAD", help="exact commit to test")
    parser.add_argument("--ssh", help="use this trusted SSH alias")
    parser.add_argument("--before", help="remote SHA before this push")
    parser.add_argument("--target-ref", help="remote branch ref being updated")
    args = parser.parse_args()
    try:
        sha = git("rev-parse", "--verify", f"{args.sha}^{{commit}}")
        check_workflow(sha)
        selected_route = route(args.target_ref, args.before, sha)
        ownership = {"packages": [], "domains": [], "owner": False,
                     "rust_owner": False, "python_owner": False, "nim_owner": False}
        if selected_route != "published-reuse":
            base = git("merge-base", "refs/remotes/origin/main", sha)
            ownership = select(Path.cwd(), base, sha)
            selected_route = "owner" if ownership["owner"] else "process"
            print(f"Verified domains: {', '.join(ownership['domains'])}")
        runner, python = choose_runner(args.ssh, required_tools(ownership))
        run(sha, runner, python, selected_route, ownership["packages"], ownership["domains"])
    except (OSError, ValueError, subprocess.CalledProcessError, RuntimeError) as error:
        print(f"PR contract preflight blocked: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
