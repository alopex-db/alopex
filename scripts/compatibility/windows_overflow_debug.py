"""Run Windows WAL debugging locally and retain private diagnostics."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
import traceback
import xml.etree.ElementTree as ET

import storage
from windows_overflow_common import (
    FULL_CLEANUP_RESERVE_SECONDS, FULL_EARLY_STOP_SECONDS,
    OLD_WHEEL_NAME, OLD_WHEEL_SHA256, PHYSICAL_CLEANUP_RESERVE_BYTES,
    PHYSICAL_START_FREE_BYTES, PILOT_JOB_EARLY_STOP_SECONDS, PILOT_MAX_SECONDS,
    TOOLCHAIN_MAX_SECONDS, EvidenceError, native_git_bash, pilot_projected_seconds,
    projected_full_time, require, retry_readonly, stop_process_tree,
)

REPO = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
STAGES = ("spool_write", "spool_sync", "spool_publish", "before_reference",
          "reference_append_sync", "reference_force_sync")
PHASES = ("prepare", "toolchain", "parser", "normal", "instrumented", "legacy", "verify", "cleanup")
PILOT_PHASES = ("prepare", "toolchain", "parser", "pilot", "cleanup")
MAX_PRIVATE_BYTES = 268_435_456


def require_runner(platform, env):
    require(platform == "win32" and not env.get("GITHUB_ACTIONS"),
            "Windows debugging requires a local Windows checkout")
    require(not sys.flags.optimize, "Python assertions must be enabled")


def digest(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def canonical_text_digest(path):
    """Hash a text source file using canonical LF line endings across CRLF/LF checkouts."""
    return hashlib.sha256(Path(path).read_bytes().replace(b"\r\n", b"\n")).hexdigest()


def write(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def validate_python_report(report, native_sha):
    expected = {f"{surface}-{mode}-{stage}" for surface in ("kv", "sql")
                for mode in ("error", "exit") for stage in STAGES}
    cases = report["cases"]
    require(report["status"] == "passed" and report["native_sha256"] == native_sha,
            "instrumented extension identity/result mismatch")
    require(len(cases) == len(expected) and {c["case"] for c in cases} == expected,
            "missing or duplicate Python boundary cases")
    require(all(c["status"] == "passed" and c["reopen_cycles"] == 2
                and 0 < c["fixture_bytes"] <= 1_048_576 for c in cases),
            "boundary result, reopen count or fixture bound mismatch")


def validate_rust_log(contents):
    expected = {f"{surface}::{mode}_{stage}" for surface in ("kv", "sql")
                for mode in ("error", "exit") for stage in STAGES}
    actual = re.findall(r"^test (\S+) \.\.\. ok\s*$", contents, re.MULTILINE)
    require(len(actual) == 24 and set(actual) == expected
            and "24 passed; 0 failed; 0 ignored" in contents,
            "Rust boundary suite did not execute exactly the 24 parents")


def validate_pytest(path):
    cases = list(ET.parse(path).getroot().iter("testcase"))
    require(len(cases) == 15 and all(not list(c) for c in cases),
            "expected 15 successful ordinary Python overflow cases, no skips")


def validate_container_receipts(phases):
    """Audit the four phase receipts, including old-reader byte preservation."""
    expected = ("legacy-write", "upgrade", "legacy-reject", "reopen")
    require(isinstance(phases, dict) and set(phases) == set(expected),
            "incomplete container acceptance receipts")
    for name in expected:
        receipt = phases[name]
        require(isinstance(receipt, dict) and receipt.get("phase") == name
                and receipt.get("result") == "pass",
                "incomplete container acceptance")
    refusal = phases["legacy-reject"]
    require(isinstance(refusal.get("error"), str)
            and "incompatible version:" in refusal["error"].lower(),
            "legacy reader did not report incompatible version")
    files = phases["upgrade"].get("files")
    require(isinstance(files, dict) and "legacy.alopex" in files,
            "missing upgraded database inventory")
    for entry in files.values():
        require(isinstance(entry, dict) and type(entry.get("bytes")) is int
                and entry["bytes"] >= 0 and isinstance(entry.get("sha256"), str)
                and re.fullmatch(r"[0-9a-f]{64}", entry["sha256"]),
                "invalid upgraded database inventory")
    require(files["legacy.alopex"]["bytes"] > 0 and refusal.get("files") == files,
            "legacy refusal changed upgraded database bytes")


def pilot_peak_allocated_bytes(path):
    """Parse storage.jsonl and return peak allocated_bytes, failing closed on errors."""
    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeError):
        raise EvidenceError("STORAGE") from None
    allocated = []
    for line in lines:
        if not line.strip():
            raise EvidenceError("STORAGE")
        try:
            sample = json.loads(line)
        except ValueError:
            raise EvidenceError("STORAGE") from None
        if not isinstance(sample, dict) or "physical_error" in sample:
            raise EvidenceError("STORAGE")
        if "allocated_bytes" in sample:
            value = sample["allocated_bytes"]
            if type(value) is not int or value < 0:
                raise EvidenceError("STORAGE")
            allocated.append(value)
        elif "physical_volumes" in sample:
            if not isinstance(sample["physical_volumes"], list):
                raise EvidenceError("STORAGE")
        else:
            raise EvidenceError("STORAGE")
    if not allocated:
        raise EvidenceError("STORAGE")
    peak = max(allocated)
    if peak >= storage.STOP_BYTES:
        raise EvidenceError("STORAGE")
    return peak


class Acceptance:
    def __init__(self, phase, directory):
        require_runner(sys.platform, os.environ)
        self.suite = os.environ["ALOPEX_ACCEPTANCE_SUITE"]
        self.phase = phase
        self.phase_started = time.time()
        self.work = directory / "work"
        self.output = directory / "diagnostics"
        self.target = directory / "target"
        self.parser = REPO / "crates/alopex-sql/nim-sql-parser"
        self.python = self.work / "runtime/Scripts/python.exe"
        self.env = dict(os.environ, CARGO_TARGET_DIR=str(self.target), CARGO_INCREMENTAL="0",
                        CARGO_PROFILE_DEV_DEBUG="0", CARGO_PROFILE_TEST_DEBUG="0",
                        CARGO_PROFILE_TEST_OPT_LEVEL="0",
                        CARGO_BUILD_JOBS="2", RUSTFLAGS="-D warnings", CARGO_TERM_COLOR="never",
                        ALOPEX_NIM_PARSER_ALLOW_LOCAL_BUILD="1",
                        NIM_SQL_PARSER_LIB_DIR=str(self.parser), PYTHONUTF8="1",
                        PYTHONDONTWRITEBYTECODE="1", PIP_NO_CACHE_DIR="1",
                        TMP=str(self.work / "tmp"), TEMP=str(self.work / "tmp"),
                        TMPDIR=str(self.work / "tmp"), PYO3_PYTHON=str(self.python))
        self.env.pop("PYTHONPATH", None)
        self.env.pop("CARGO_ENCODED_RUSTFLAGS", None)
        self.env["PATH"] = str(self.parser) + os.pathsep + self.env["PATH"]

    def volume_roots(self):
        home = Path.home()
        roots = [self.output, self.target, self.work, home / ".cargo",
                 home / ".rustup", home / ".nimble", home / ".cache"]
        for name in ("RUNNER_TEMP", "GITHUB_WORKSPACE", "RUNNER_TOOL_CACHE",
                     "LOCALAPPDATA", "CARGO_HOME", "RUSTUP_HOME", "NIMBLE_DIR",
                     "UV_CACHE_DIR"):
            if os.environ.get(name):
                roots.append(Path(os.environ[name]))
        return roots

    def check_physical(self, minimum, receipt):
        try:
            volumes = storage.physical_volumes(self.volume_roots())
        except (OSError, ValueError, TypeError, storage.VolumeCoverageError):
            raise EvidenceError("VOLUME_COVERAGE") from None
        write(self.output / receipt, {"minimum_free_bytes": minimum,
                                      "volumes": volumes})
        if any(volume["free_bytes"] < minimum for volume in volumes):
            raise EvidenceError("PHYSICAL_SPACE")

    def run(self, name, command, *, env=None, additional=500_000_000,
            read_output=True, timing_output=None):
        log = self.output / f"{name}.log"
        plan = json.loads((self.output / "plan.json").read_text())
        self.check_time_budget(plan)
        current = storage.check(self.output / "storage.jsonl", [self.work])["allocated_bytes"]
        ceiling = plan["initial_allocated_bytes"] + plan["estimated_peak_additional_bytes"]
        additional = min(additional, ceiling - current)
        require(additional > 0, "suite growth allowance exhausted before starting command")
        self.check_physical(PHYSICAL_CLEANUP_RESERVE_BYTES + additional,
                            f"{name}-physical-before.private.json")
        # A single watchdog owns the command tree and stops on measurement errors,
        # the declared per-command growth, or the 40 GB host stop threshold.
        wrapper = [sys.executable, str(HERE / "storage.py"), "--log",
                   str(self.output / "storage.jsonl"), "--root", str(self.work),
                   "--additional-bytes", str(additional), "--physical-min-free-bytes",
                   str(PHYSICAL_CLEANUP_RESERVE_BYTES)]
        for root in self.volume_roots():
            wrapper.extend(("--volume-root", str(root)))
        if timing_output is not None:
            wrapper.extend(("--timing-output", str(timing_output)))
        wrapper.extend(("--", *map(str, command)))
        write(self.output / f"{name}-command.json", {
            "command": list(map(str, command)), "additional_bytes": additional,
            "output": log.name, "cleanup": "workflow always cleanup phase",
            "rustflags": (env or self.env)["RUSTFLAGS"],
            "pythonpath": (env or self.env).get("PYTHONPATH")})
        print(f"Starting {name}", flush=True)
        with log.open("w", encoding="utf-8") as stream:
            process = subprocess.Popen(wrapper, cwd=REPO, env=env or self.env,
                                       stdin=subprocess.DEVNULL, stdout=stream,
                                       stderr=subprocess.STDOUT)
            while True:
                try:
                    timeout = 15
                    if self.suite == "windows-overflow-pilot" and self.phase == "pilot":
                        timeout = min(timeout, max(0.1, PILOT_MAX_SECONDS -
                                                   (time.time() - self.phase_started)))
                    if self.phase == "toolchain":
                        timeout = min(timeout, max(0.1, TOOLCHAIN_MAX_SECONDS -
                                                   (time.time() - self.phase_started)))
                    returncode = process.wait(timeout=timeout)
                    break
                except subprocess.TimeoutExpired:
                    try:
                        if log.stat().st_size > MAX_PRIVATE_BYTES:
                            raise EvidenceError("EVIDENCE")
                        self.check_time_budget(plan)
                    except EvidenceError:
                        self.stop_process_tree(process)
                        raise
        self.check_time_budget(plan)
        if log.stat().st_size > MAX_PRIVATE_BYTES:
            raise EvidenceError("EVIDENCE")
        contents = log.read_text(encoding="utf-8", errors="replace") if read_output or returncode else ""
        if returncode and "STOP_FAILURE" in contents:
            raise EvidenceError("STOP_FAILURE")
        if returncode and "VOLUME_COVERAGE" in contents:
            raise EvidenceError("VOLUME_COVERAGE")
        if returncode and "PHYSICAL_SPACE" in contents:
            raise EvidenceError("PHYSICAL_SPACE")
        if returncode and ("Alopex host storage" in contents
                                  or "declared additional storage" in contents):
            raise EvidenceError("STORAGE")
        require(returncode == 0, f"{name} failed: {returncode}; see {log.name}")
        return contents if read_output else None

    def check_time_budget(self, plan=None):
        if self.suite == "windows-overflow-pilot":
            if plan is None:
                plan = json.loads((self.output / "plan.json").read_text())
            if time.time() - plan["job_started_unix"] >= PILOT_JOB_EARLY_STOP_SECONDS:
                raise EvidenceError("TIME_BUDGET")
            if self.phase == "toolchain" and time.time() - self.phase_started >= TOOLCHAIN_MAX_SECONDS:
                raise EvidenceError("TIME_BUDGET")
            if self.phase == "pilot" and time.time() - self.phase_started >= PILOT_MAX_SECONDS:
                raise EvidenceError("TIME_BUDGET")
            return
        if self.phase == "cleanup":
            return
        if plan is None:
            plan = json.loads((self.output / "plan.json").read_text())
        projected = projected_full_time(plan["job_started_unix"], time.time(),
                                        self.phase, self.phase_started)
        if projected >= FULL_EARLY_STOP_SECONDS:
            raise EvidenceError("TIME_BUDGET")

    stop_process_tree = staticmethod(stop_process_tree)

    def prepare(self):
        self.output.mkdir(parents=True, exist_ok=False)
        try:
            job_started = int(os.environ["ALOPEX_JOB_STARTED_UNIX"])
        except (KeyError, ValueError):
            raise EvidenceError("TIME_BUDGET") from None
        if not 0 <= time.time() - job_started < 600:
            raise EvidenceError("TIME_BUDGET")
        initial = storage.check(self.output / "storage.jsonl", [self.work])
        self.check_physical(PHYSICAL_START_FREE_BYTES,
                            "physical-admission.private.json")
        require(initial["allocated_bytes"] + 28_000_000_000 < storage.STOP_BYTES,
                "28 GB suite growth allowance does not fit below the host stop")
        self.work.mkdir(exist_ok=False)
        (self.work / "tmp").mkdir()
        source = {"sha": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO,
                                                  text=True, stderr=subprocess.STDOUT).strip(),
                  "tree": subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"],
                                                   cwd=REPO, text=True,
                                                   stderr=subprocess.STDOUT).strip(),
                  "runner_os": sys.platform,
                  "driver_sha256": canonical_text_digest(__file__),
                  "workflow_sha256": canonical_text_digest(REPO / ".github/workflows/compatibility.yml")}
        write(self.output / "source.json", source)
        write(self.output / "plan.json", {
            "unanswered": "Windows public API error/exit recovery and real 0.8.16 refusal",
            "phases": PILOT_PHASES if self.suite == "windows-overflow-pilot" else PHASES,
            "target": str(self.target), "work": str(self.work),
            "estimated_peak_additional_bytes": 28_000_000_000,
            "job_started_unix": job_started,
            "initial_allocated_bytes": initial["allocated_bytes"],
            "stop_bytes": storage.STOP_BYTES, "cleanup": "always, after compact receipts",
            "scope": "24 Rust + 24 Python boundaries, 15 ordinary cases, old container/live WAL",
            "excluded": "load/performance, hardware power loss, release-wheel qualification"})

    def parser_temp_dir(self):
        # Keep Git Bash /tmp on the runner's C: Temp volume during Nim MSVC
        # staticlib builds so vccexe.exe never builds >260-char relative paths
        # against a D: workspace (C1083 MAX_PATH). Both volumes are already
        # covered by self.volume_roots() and storage.py inventory.
        local_app_data = os.environ.get("LOCALAPPDATA")
        if local_app_data:
            candidate = Path(local_app_data) / "Temp"
            if candidate.is_dir() and not candidate.is_symlink():
                return candidate.resolve()
        host_temp = os.environ.get("TEMP") or os.environ.get("TMP")
        if host_temp:
            candidate = Path(host_temp)
            if candidate.is_dir() and not candidate.is_symlink():
                return candidate.resolve()
        return self.work / "tmp"

    def build_parser(self):
        started = time.monotonic()
        bash = native_git_bash(shutil.which("git"))
        parser_tmp = str(self.parser_temp_dir())
        parser_env = dict(self.env, TMP=parser_tmp, TEMP=parser_tmp, TMPDIR=parser_tmp)
        self.run("parser-build", [str(bash), "--noprofile", "--norc",
                                 "scripts/build-nim-parser.sh", "--backend", "host"],
                 env=parser_env, additional=2_000_000_000)
        write(self.output / "parser-identity.json", {
            "sha256": digest(self.parser / "alopex_sql_parser.dll"),
            "contract": (self.parser / "CONTRACT_VERSION").read_text().strip()})
        write(self.output / "parser-timing.json", {"seconds": max(0.001, time.monotonic() - started)})

    def toolchain(self):
        started = time.monotonic()
        self.check_physical(PHYSICAL_START_FREE_BYTES,
                            "physical-after-rust.private.json")
        bash = native_git_bash(shutil.which("git"))
        (self.work / "nim-bootstrap").mkdir(exist_ok=False)
        self.run("nim-toolchain", [sys.executable, HERE / "windows_nim_toolchain.py",
                                   "--work-dir", self.work / "nim-bootstrap",
                                   "--bash", bash], additional=2_000_000_000,
                 read_output=False)
        write(self.output / "toolchain-timing.json", {"seconds": max(0.001, time.monotonic() - started)})

    def package(self, name):
        root = self.work / name
        shutil.copytree(REPO / "crates/alopex-py/python/alopex", root / "alopex",
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
        suffix = subprocess.check_output([str(self.python), "-c",
                                          "import sysconfig; print(sysconfig.get_config_var('EXT_SUFFIX'))"],
                                         env=self.env, text=True,
                                         stderr=subprocess.STDOUT).strip()
        native = root / "alopex" / ("_alopex" + suffix)
        shutil.copy2(self.target / "debug/_alopex.dll", native)
        assets = root / "alopex/native"
        assets.mkdir(exist_ok=True)
        for file in ("alopex_sql_parser.dll", "CONTRACT_VERSION", "SHA256SUMS"):
            shutil.copy2(self.parser / file, assets / file)
        write(self.output / f"{name}-identity.json", {"native_sha256": digest(native),
                                                    "parser_sha256": digest(assets / "alopex_sql_parser.dll")})
        return dict(self.env, PYTHONPATH=str(root))

    def normal(self):
        self.run("runtime-venv", [sys.executable, "-m", "venv", str(self.work / "runtime")])
        self.run("pytest-install", [self.python, "-m", "pip", "install", "--no-cache-dir", "pytest==8.4.2"])
        self.run("normal-build", ["cargo", "build", "--locked", "-p", "alopex-py"],
                 additional=12_000_000_000)
        env = self.package("normal")
        self.run("normal-hook-absent", [self.python, "-c",
            "from alopex import _alopex, WalOverflowOptions; "
            "assert not hasattr(_alopex, '_arm_wal_test_fault'); "
            "assert WalOverflowOptions.writes_supported(); print('normal hook absent; writer supported')"], env=env)
        self.run("ordinary-python", [self.python, "-m", "pytest", "-q",
            "crates/alopex-py/tests/test_wal_overflow.py", "--basetemp", str(self.work / "pytest"),
            "--junitxml", str(self.output / "ordinary-python.xml")], env=env)
        validate_pytest(self.output / "ordinary-python.xml")

    def pilot(self):
        timings = {phase: json.loads((self.output / f"{phase}-timing.json").read_text())["seconds"]
                   for phase in ("toolchain", "parser")}
        started = time.monotonic()

        def timed(name, command, *, env=None, additional=500_000_000,
                  measure_child=False):
            before = time.monotonic()
            timing_file = (self.output / f"pilot-{name}-timing.private.json"
                           if measure_child else None)
            contents = self.run("pilot-" + name, command, env=env,
                                additional=additional,
                                timing_output=timing_file)
            elapsed = max(time.monotonic() - before, 0.001)
            if timing_file is not None and timing_file.is_file():
                try:
                    child_secs = json.loads(
                        timing_file.read_text(encoding="utf-8")
                    )["child_seconds"]
                    if isinstance(child_secs, (int, float)) and child_secs > 0:
                        elapsed = float(child_secs)
                except (OSError, ValueError, KeyError, TypeError):
                    pass
            timings[name] = elapsed
            if time.monotonic() - started >= PILOT_MAX_SECONDS:
                raise EvidenceError("TIME_BUDGET")
            return contents

        timed("runtime-venv", [sys.executable, "-m", "venv", self.work / "runtime"])
        timed("pytest-install", [self.python, "-m", "pip", "install", "--no-cache-dir",
                                 "pytest==8.4.2"])
        timed("normal-build", ["cargo", "build", "--locked", "-p", "alopex-py"],
              additional=12_000_000_000)
        before = time.monotonic()
        normal_env = self.package("pilot-normal")
        timings["normal-package"] = max(time.monotonic() - before, 0.001)
        timed("ordinary-case", [self.python, "-m", "pytest", "-q",
            "crates/alopex-py/tests/test_wal_overflow.py::test_sql_transaction_larger_than_ring_reopens_atomically",
            "--basetemp", self.work / "pilot-pytest", "--junitxml", self.output / "pilot-ordinary.xml"],
            env=normal_env, measure_child=True)
        ordinary = list(ET.parse(self.output / "pilot-ordinary.xml").getroot().iter("testcase"))
        if len(ordinary) != 1 or list(ordinary[0]):
            raise EvidenceError("CASE")
        instrumented_env = dict(self.env, RUSTFLAGS="-D warnings --cfg alopex_wal_test_hooks")
        rust = ["cargo", "test", "--locked", "-p", "alopex-embedded", "--test",
                "wal_publication"]
        timed("rust-build", [*rust, "--no-run"], env=instrumented_env,
              additional=10_000_000_000)
        rust_log = timed("rust-case", [*rust, "kv::error_spool_write", "--", "--exact",
                                       "--test-threads=1"], env=instrumented_env,
                         measure_child=True)
        if (re.findall(r"^test (\S+) \.\.\. ok\s*$", rust_log, re.MULTILINE)
                != ["kv::error_spool_write"] or "1 passed; 0 failed" not in rust_log):
            raise EvidenceError("CASE")
        timed("instrumented-build", ["cargo", "build", "--locked", "-p", "alopex-py"],
              env=instrumented_env, additional=8_000_000_000)
        before = time.monotonic()
        python_env = self.package("pilot-instrumented")
        timings["instrumented-package"] = max(time.monotonic() - before, 0.001)
        timed("python-case", [self.python, HERE / "publication_python.py", "--output",
                              self.output / "pilot-python", "--pilot-case"],
              env=python_env, measure_child=True)
        python_report = json.loads((self.output / "pilot-python/report.json").read_text())
        python_identity = json.loads((self.output / "pilot-instrumented-identity.json").read_text())
        if (python_report["status"] != "passed" or len(python_report["cases"]) != 1
                or python_report["cases"][0]["case"] != "kv-error-spool_write"
                or python_report["cases"][0]["status"] != "passed"
                or python_report["native_sha256"] != python_identity["native_sha256"]):
            raise EvidenceError("CASE")
        old = self.work / "pilot-legacy/Scripts/python.exe"
        timed("legacy-venv", [sys.executable, "-m", "venv", self.work / "pilot-legacy"])
        wheel_dir = self.work / "pilot-old-wheel"
        timed("legacy-download", [old, "-m", "pip", "download", "--no-deps",
              "--only-binary=:all:", "--dest", wheel_dir, "alopex==0.8.16"],
              additional=2_000_000_000)
        wheels = list(wheel_dir.iterdir())
        if len(wheels) != 1 or wheels[0].name != OLD_WHEEL_NAME or digest(wheels[0]) != OLD_WHEEL_SHA256:
            raise EvidenceError("OLD_WHEEL")
        timed("legacy-install", [old, "-m", "pip", "install", "--no-cache-dir",
              "--only-binary=:all:", wheels[0]])
        timed("legacy-import", [old, "-c",
              "import alopex, importlib.metadata as m, pathlib, sys; "
              "p=pathlib.Path(alopex.__file__).resolve(); "
              "sys.exit(0 if m.version('alopex') == '0.8.16' and "
              "p.is_relative_to(pathlib.Path(sys.prefix).resolve()) else 1)"])
        projected = pilot_projected_seconds(timings)
        if projected + FULL_CLEANUP_RESERVE_SECONDS >= FULL_EARLY_STOP_SECONDS:
            raise EvidenceError("TIME_BUDGET")
        peak_allocated = pilot_peak_allocated_bytes(self.output / "storage.jsonl")
        write(self.output / "pilot.json", {
            "source": json.loads((self.output / "source.json").read_text()),
            "probe_counts": {"ordinary": 1, "rust": 1, "python": 1, "old_wheel": 1},
            "timings_seconds": timings, "projected_full_seconds": projected,
            "peak_allocated_bytes": peak_allocated,
            "pilot_elapsed_seconds": time.monotonic() - started,
            "budget_admitted": True})

    def instrumented(self):
        env = dict(self.env, RUSTFLAGS="-D warnings --cfg alopex_wal_test_hooks")
        contents = self.run("rust-boundaries", ["cargo", "test", "--locked", "-p", "alopex-embedded",
            "--test", "wal_publication", "--", "--skip", "child", "--test-threads=1"],
            env=env, additional=10_000_000_000)
        validate_rust_log(contents)
        self.run("instrumented-build", ["cargo", "build", "--locked", "-p", "alopex-py"],
                 env=env, additional=8_000_000_000)
        package_env = self.package("instrumented")
        self.run("python-boundaries", [self.python, HERE / "publication_python.py", "--output",
                 self.output / "python-boundaries"], env=package_env)
        report = json.loads((self.output / "python-boundaries/report.json").read_text())
        identity = json.loads((self.output / "instrumented-identity.json").read_text())
        validate_python_report(report, identity["native_sha256"])

    def legacy(self):
        old = self.work / "legacy/Scripts/python.exe"
        self.run("legacy-venv", [sys.executable, "-m", "venv", self.work / "legacy"])
        wheel_dir = self.work / "old-wheel"
        self.run("legacy-download", [old, "-m", "pip", "download", "--no-deps",
            "--only-binary=:all:", "--dest", wheel_dir, "alopex==0.8.16"],
            additional=2_000_000_000)
        wheels = list(wheel_dir.iterdir())
        if len(wheels) != 1 or wheels[0].name != OLD_WHEEL_NAME or digest(wheels[0]) != OLD_WHEEL_SHA256:
            raise EvidenceError("OLD_WHEEL")
        write(self.output / "legacy-wheel-identity.json", {
            "filename": wheels[0].name, "sha256": OLD_WHEEL_SHA256})
        self.run("legacy-install", [old, "-m", "pip", "install", "--no-cache-dir",
            "--only-binary=:all:", "--report", self.output / "legacy-install.json",
            wheels[0]], additional=2_000_000_000)
        self.run("legacy-import-identity", [old, "-c",
            "import alopex, importlib.metadata as m, pathlib, sys; "
            "p=pathlib.Path(alopex.__file__).resolve(); "
            "root=pathlib.Path(sys.prefix).resolve(); "
            "sys.exit(0 if m.version('alopex') == '0.8.16' and p.is_relative_to(root) else 1)"])
        normal = json.loads((self.output / "normal-identity.json").read_text())
        current_env = dict(self.env, PYTHONPATH=str(self.work / "normal"))
        for phase in ("legacy-write", "upgrade", "legacy-reject", "reopen"):
            legacy = phase.startswith("legacy-")
            self.run("container-" + phase, [old if legacy else self.python, HERE / "wal_overflow.py",
                phase, "--db", self.work / "legacy.alopex", "--evidence", self.output / "container",
                "--candidate-native-sha256", normal["native_sha256"]], env=self.env if legacy else current_env)
        for name in ("wal-v0816", "wal-current"):
            self.run(name + "-build", ["cargo", "build", "--locked", "--manifest-path",
                HERE / name / "Cargo.toml"], additional=5_000_000_000)
        self.run("live-wal", [sys.executable, HERE / "live_wal.py", "--legacy",
            self.target / "debug/alopex-wal-v0816.exe", "--candidate",
            self.target / "debug/alopex-wal-current.exe", "--output", self.output / "live-wal"])
        # The receipt retains per-file hashes and sizes; do not upload raw DB data.
        shutil.rmtree(self.output / "live-wal/store")

    def verify(self):
        for phase in ("prepare", "toolchain", "parser", "normal", "instrumented", "legacy"):
            require(json.loads((self.output / f"phase-{phase}.json").read_text())["status"] == "passed",
                    f"missing successful phase: {phase}")
        source = json.loads((self.output / "source.json").read_text())
        if source["sha"] != subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO,
                                                    text=True,
                                                    stderr=subprocess.STDOUT).strip():
            raise EvidenceError("SOURCE")
        container = {phase: json.loads((self.output / f"container/{phase}.json").read_text())
                     for phase in ("legacy-write", "upgrade", "legacy-reject", "reopen")}
        validate_container_receipts(container)
        live = json.loads((self.output / "live-wal/receipt.json").read_text())
        if live["result"] != "pass" or len(live["phases"]) != 6:
            raise EvidenceError("CASE")
        old_wheel = json.loads((self.output / "legacy-wheel-identity.json").read_text())
        require(old_wheel == {"filename": OLD_WHEEL_NAME, "sha256": OLD_WHEEL_SHA256},
                "old wheel identity mismatch")
        write(self.output / "result.json", {"status": "passed", "source": source,
            "rust_boundary_cases": 24, "python_boundary_cases": 24, "ordinary_python_cases": 15,
            "legacy_container_processes": 4, "legacy_live_wal_processes": 6,
            "legacy_wheel_sha256": OLD_WHEEL_SHA256,
            "scope": "hosted Windows development acceptance; no hardware power-loss or wheel qualification"})

    def cleanup(self):
        self.output.mkdir(parents=True, exist_ok=True)
        # These paths are under the newly created run directory.
        for path in (self.target, self.work, self.output / "live-wal/store",
                     Path(os.environ["RUNNER_TEMP"]) / "alopex-nim-parser-toolchain"):
            if path.exists():
                shutil.rmtree(path, onerror=retry_readonly)
        final = storage.check(self.output / "storage.jsonl")
        write(self.output / "cleanup.json", {"allocated_bytes": final["allocated_bytes"],
                                             "target_removed": not self.target.exists(),
                                             "work_removed": not self.work.exists()})


def run_phase(phase, directory):
    owner = Acceptance(phase, directory)
    result = {"phase": phase, "status": "failed"}
    try:
        getattr(owner, "build_parser" if phase == "parser" else phase)()
        if phase != "cleanup":
            owner.check_time_budget()
        result["status"] = "passed"
        return True
    except Exception:
        owner.output.mkdir(exist_ok=True)
        (owner.output / f"phase-{phase}.private.log").write_text(traceback.format_exc(),
                                                                 encoding="utf-8")
        return False
    finally:
        write(owner.output / f"phase-{phase}.json", result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=("pilot", "full"))
    parser.add_argument("--directory", required=True, type=Path,
                        help="New local directory outside the checkout")
    args = parser.parse_args()
    require_runner(sys.platform, os.environ)
    directory = args.directory.resolve()
    if directory.is_relative_to(REPO):
        parser.error("select a new directory outside the checkout")
    directory.mkdir(mode=0o700, exist_ok=False)
    os.environ.update(RUNNER_TEMP=str(directory), RUNNER_OS="Windows",
                      ALOPEX_JOB_STARTED_UNIX=str(int(time.time())),
                      ALOPEX_ACCEPTANCE_SUITE=("windows-overflow-pilot" if args.suite == "pilot"
                                              else "windows-overflow"))
    for key in ("GITHUB_ENV", "GITHUB_PATH", "GITHUB_OUTPUT"):
        path = directory / key.lower()
        path.touch()
        os.environ[key] = str(path)
    phases = PILOT_PHASES if args.suite == "pilot" else PHASES
    passed = False
    try:
        for phase in phases[:-1]:
            if not run_phase(phase, directory):
                break
            if phase == "toolchain":
                for line in Path(os.environ["GITHUB_ENV"]).read_text().splitlines():
                    key, value = line.split("=", 1)
                    if key in {"ALOPEX_NIM_BIN", "ALOPEX_NIMBLE_DIR", "NIMBLE_DIR"}:
                        os.environ[key] = value
                paths = Path(os.environ["GITHUB_PATH"]).read_text().splitlines()
                os.environ["PATH"] = os.pathsep.join([*reversed(paths), os.environ["PATH"]])
        else:
            passed = True
    finally:
        cleaned = run_phase("cleanup", directory)
    return 0 if passed and cleaned else 1


if __name__ == "__main__":
    raise SystemExit(main())
