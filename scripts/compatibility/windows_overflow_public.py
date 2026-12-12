"""Hosted Windows acceptance using bounded operational state and plaintext output."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import sys
import subprocess
import time

import storage
import windows_public_cases as cases
import windows_public_evidence as evidence
from windows_overflow_common import (
    EvidenceError, FULL_EARLY_STOP_SECONDS, OLD_WHEEL_SHA256,
    PHYSICAL_CLEANUP_RESERVE_BYTES, PHYSICAL_START_FREE_BYTES,
    PILOT_JOB_EARLY_STOP_SECONDS, PILOT_MAX_SECONDS, TOOLCHAIN_MAX_SECONDS,
    native_git_bash, projected_full_time, quiet_command, retry_readonly,
)

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
GROWTH = 28_000_000_000
SUITES = evidence.PHASES


class PublicAcceptance:
    def __init__(self, phase, *, supplied_input=None, producer_request=None):
        self.supplied_input = supplied_input
        self.producer_request = producer_request
        if bool(supplied_input) != bool(producer_request):
            raise ValueError("both supplied inputs required")
        self.repo = REPO
        self.phase = phase
        self.suite = os.environ["ALOPEX_ACCEPTANCE_SUITE"]
        if (sys.platform != "win32" or sys.flags.optimize or self.suite not in SUITES
                or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted"
                or os.environ.get("GITHUB_EVENT_NAME") != "workflow_dispatch"
                or Path(os.environ["GITHUB_WORKSPACE"]).resolve() != REPO):
            raise EvidenceError("SOURCE")
        run_id, attempt = os.environ["GITHUB_RUN_ID"], os.environ["GITHUB_RUN_ATTEMPT"]
        if not evidence.decimal(run_id) or not evidence.decimal(attempt):
            raise EvidenceError("SOURCE")
        temp = Path(os.environ["RUNNER_TEMP"]).resolve(strict=True)
        self.work = temp / f"alopex-public-{run_id}-{attempt}"
        self.state_path = self.work.with_suffix(".json")
        self.output = REPO / "artifacts/windows-overflow-public"
        self.target = REPO / "target"
        self.parser = REPO / "crates/alopex-sql/nim-sql-parser"
        self.python = self.work / "runtime/Scripts/python.exe"
        self.phases = SUITES[self.suite]
        self.phase_started = time.time()
        self.job_started = int(os.environ["ALOPEX_JOB_STARTED_UNIX"])
        self.last_child_seconds = 0.0
        self.state = {
            "completed": [],
            "error": None,
            "durations": {},
            "initial": 0,
            "owned": False,
            "counts": {k: 0 for k in evidence.EXPECTED_COUNTS[self.suite]},
            "legacy_wheel_sha256": None,
            "pilot": None,
        }
        self.env = dict(os.environ, CARGO_TARGET_DIR=str(self.target), CARGO_INCREMENTAL="0",
                        CARGO_PROFILE_DEV_DEBUG="0", CARGO_PROFILE_TEST_DEBUG="0",
                        CARGO_PROFILE_TEST_OPT_LEVEL="0", CARGO_BUILD_JOBS="2",
                        RUSTFLAGS="-D warnings", CARGO_TERM_COLOR="never", RUST_BACKTRACE="0",
                        ALOPEX_NIM_PARSER_ALLOW_LOCAL_BUILD="1", NIM_SQL_PARSER_LIB_DIR=str(self.parser),
                        PYTHONUTF8="1", PYTHONDONTWRITEBYTECODE="1", PIP_NO_CACHE_DIR="1",
                        PYO3_PYTHON=str(self.python), TMP=str(self.work / "tmp"),
                        TEMP=str(self.work / "tmp"), TMPDIR=str(self.work / "tmp"))
        self.env.pop("CARGO_ENCODED_RUSTFLAGS", None)
        self.env.pop("PYTHONPATH", None)
        self.env["PATH"] = str(self.parser) + os.pathsep + self.env["PATH"]

    def save(self):
        temporary = self.state_path.with_suffix(".new")
        temporary.write_text(json.dumps(self.state), encoding="utf-8")
        temporary.replace(self.state_path)

    def volume_roots(self):
        roots = [self.work, self.output, self.target]
        roots.extend(Path.home() / name for name in (".cargo", ".rustup", ".nimble", ".cache"))
        roots.extend(Path(os.environ[name]) for name in
                     ("RUNNER_TEMP", "GITHUB_WORKSPACE", "RUNNER_TOOL_CACHE", "LOCALAPPDATA",
                      "CARGO_HOME", "RUSTUP_HOME", "NIMBLE_DIR", "UV_CACHE_DIR") if os.environ.get(name))
        return roots

    def allocated(self, reserve, limit=storage.STOP_BYTES):
        try:
            return storage.check(extra=[self.work], limit=limit, physical_min_free_bytes=reserve,
                                 volume_roots=self.volume_roots())["allocated_bytes"]
        except storage.VolumeCoverageError:
            raise EvidenceError("VOLUME_COVERAGE") from None
        except storage.PhysicalSpaceError:
            raise EvidenceError("PHYSICAL_SPACE") from None
        except (OSError, ValueError, RuntimeError):
            raise EvidenceError("STORAGE") from None

    def time_guard(self):
        now = time.time()
        if self.suite == evidence.PILOT:
            if (not 0 <= now - self.job_started < PILOT_JOB_EARLY_STOP_SECONDS or
                    (self.phase == "pilot" and now - self.phase_started >= PILOT_MAX_SECONDS) or
                    (self.phase == "toolchain" and now - self.phase_started >= TOOLCHAIN_MAX_SECONDS)):
                raise EvidenceError("TIME_BUDGET")
        elif projected_full_time(self.job_started, now, self.phase, self.phase_started) >= FULL_EARLY_STOP_SECONDS:
            raise EvidenceError("TIME_BUDGET")

    def run(self, command, *, env=None, additional=500_000_000, capture=False):
        self.time_guard()
        ceiling = min(self.state["initial"] + GROWTH, storage.STOP_BYTES)
        current = self.allocated(PHYSICAL_CLEANUP_RESERVE_BYTES, ceiling)
        additional = min(additional, ceiling - current)
        limit = current + additional
        if additional <= 0:
            raise EvidenceError("STORAGE")
        if any(v["free_bytes"] < PHYSICAL_CLEANUP_RESERVE_BYTES + additional
               for v in storage.physical_volumes(self.volume_roots())):
            raise EvidenceError("PHYSICAL_SPACE")

        def watchdog():
            self.time_guard()
            self.allocated(PHYSICAL_CLEANUP_RESERVE_BYTES, limit)

        def record_elapsed(seconds):
            self.last_child_seconds = seconds

        result = quiet_command(list(map(str, command)), cwd=REPO, env=env or self.env,
                               watchdog=watchdog, max_stdout=1_048_576 if capture else 0,
                               on_child_exit=record_elapsed)
        watchdog()
        return result

    def duration(self, phase):
        return self.state["durations"][phase]

    def record_count(self, key, value):
        expected = evidence.EXPECTED_COUNTS[self.suite]
        if key not in expected or type(value) is not int or not 0 <= value <= expected[key]:
            raise EvidenceError("CASE")
        self.state["counts"][key] = value

    def record_legacy_wheel(self, sha256):
        if sha256 != OLD_WHEEL_SHA256:
            raise EvidenceError("OLD_WHEEL")
        self.state["counts"]["legacy_wheel"] = 1
        self.state["legacy_wheel_sha256"] = sha256

    def record_legacy_compatibility_case(self, case, legacy_runtime_path,
                                         current_runtime_path):
        pair = cases.runtime_pair(legacy_runtime_path, current_runtime_path)
        legacy_runtime_sha256 = pair["legacy_sha256"]
        current_runtime_sha256 = pair["current_sha256"]
        asset = self.state.get("ordinary_asset")
        legacy_wheel = self.state.get("legacy_wheel_sha256")
        binding = self.state.get("supplied_binding")
        request = binding.get("request") if isinstance(binding, dict) else None
        source_sha = (asset.get("source_sha") if isinstance(asset, dict) else None)
        if source_sha is None and isinstance(request, dict):
            source_sha = request.get("source_sha")
        # Regular hosted runs do not have a supplied release asset. Bind their
        # receipt to the actual checkout; event metadata alone cannot establish
        # which source produced the tested binaries. Supplied runs remain bound
        # to the independently admitted request above.
        if source_sha is None:
            source_sha = subprocess.check_output(
                ["git", "rev-parse", "HEAD"], cwd=self.repo, text=True).strip()
        if isinstance(binding, dict) and (
                not isinstance(asset, dict) or not isinstance(request, dict)
                or asset.get("source_sha") != request.get("source_sha")):
            raise EvidenceError("CASE")
        if (legacy_wheel != OLD_WHEEL_SHA256
                or not re.fullmatch(r"[0-9a-f]{64}", str(legacy_runtime_sha256))
                or not re.fullmatch(r"[0-9a-f]{64}", str(current_runtime_sha256))):
            raise EvidenceError("CASE")
        receipts = self.state.setdefault("legacy_compatibility_cases", [])
        if (not isinstance(receipts, list)
                or any(not isinstance(item, dict) for item in receipts)
                or any(item.get("case") == case for item in receipts)):
            raise EvidenceError("CASE")
        group = "container" if case.startswith("container:") else "wal"
        identities = self.state.setdefault("legacy_runtime_identities", {})
        if group in identities and identities[group] != pair:
            raise EvidenceError("CASE")
        identities[group] = pair
        receipts.append({
            "case": case,
            "source_sha": source_sha,
            "legacy_wheel_sha256": legacy_wheel,
            "current_wheel_sha256": asset.get("wheel_sha256") if isinstance(asset, dict) else None,
            "legacy_runtime_sha256": legacy_runtime_sha256,
            "current_runtime_sha256": current_runtime_sha256,
            "result": "pass",
        })

    def prepare(self):
        evidence.checkout_identity()
        if not 0 <= self.phase_started - self.job_started < 600:
            raise EvidenceError("TIME_BUDGET")
        if self.suite == evidence.FULL:
            receipt = evidence.validate_admission(os.environ.get("ALOPEX_PILOT_ADMISSION_PATH", ""))
            self.state["pilot"] = {
                "run_id": receipt["pilot_run_id"],
                "run_attempt": receipt["pilot_run_attempt"],
                "artifact_sha256": receipt["artifact_sha256"],
            }
        self.state["initial"] = self.allocated(PHYSICAL_START_FREE_BYTES)
        if self.state["initial"] + GROWTH >= storage.STOP_BYTES:
            raise EvidenceError("STORAGE")
        if self.target.exists() or self.work.exists() or self.output.exists():
            raise EvidenceError("PREPARE")
        self.work.mkdir()
        self.state["owned"] = True
        (self.work / "tmp").mkdir()
        self.time_guard()

    def toolchain(self):
        self.allocated(PHYSICAL_START_FREE_BYTES)
        bootstrap = self.work / "nim-bootstrap"
        bootstrap.mkdir()
        bash = native_git_bash(shutil.which("git"))
        self.run([sys.executable, "-B", HERE / "windows_nim_toolchain.py",
                  "--work-dir", bootstrap, "--bash", bash], additional=2_000_000_000)

    def parser_build(self):
        bash = native_git_bash(shutil.which("git"))
        temporary = Path(os.environ["LOCALAPPDATA"]) / "Temp"
        if temporary.is_symlink() or not temporary.is_dir():
            raise EvidenceError("PARSER")
        parser_env = dict(self.env, TMP=str(temporary), TEMP=str(temporary), TMPDIR=str(temporary))
        self.run([bash, "--noprofile", "--norc", "scripts/build-nim-parser.sh", "--backend", "host"],
                 env=parser_env, additional=2_000_000_000)
        for filename in ("alopex_sql_parser.dll", "CONTRACT_VERSION", "SHA256SUMS"):
            if not (self.parser / filename).is_file():
                raise EvidenceError("PARSER")

    def package(self, name):
        root = self.work / name
        dest = root / "alopex"
        shutil.copytree(REPO / "crates/alopex-py/python/alopex", dest,
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
        suffix = self.run([self.python, "-c", "import sysconfig;print(sysconfig.get_config_var('EXT_SUFFIX'))"],
                          capture=True).strip()
        if not re.fullmatch(r"\.[A-Za-z0-9_.-]*pyd", suffix):
            raise EvidenceError("CASE")
        shutil.copy2(self.target / "debug/_alopex.dll", dest / ("_alopex" + suffix))
        assets = dest / "native"
        assets.mkdir(exist_ok=True)
        for filename in ("alopex_sql_parser.dll", "CONTRACT_VERSION", "SHA256SUMS"):
            shutil.copy2(self.parser / filename, assets / filename)
        return dict(self.env, PYTHONPATH=str(root))

    def cleanup(self):
        if not self.state["owned"]:
            return
        for path in (self.target, self.work, self.work.parent / "alopex-nim-parser-toolchain"):
            if path.exists():
                shutil.rmtree(path, onerror=retry_readonly)
        tracked = quiet_command(["git", "ls-files", "--", self.parser.relative_to(REPO).as_posix()],
                                cwd=REPO, max_stdout=65536, deadline=time.monotonic() + 30)
        files = set(tracked.splitlines())
        for path in self.parser.iterdir():
            if (path.suffix.lower() in (".dll", ".a", ".lib", ".pdb") and
                    path.relative_to(REPO).as_posix() not in files):
                path.unlink()
        self.allocated(PHYSICAL_CLEANUP_RESERVE_BYTES)

    def execute(self):
        if self.phase != "prepare" and self.state_path.is_file():
            self.state = json.loads(self.state_path.read_text(encoding="utf-8"))
        supplied = self.supplied_input is not None
        if supplied or "supplied_binding" in self.state:
            try:
                import supplied_phase
                if not supplied or self.suite != evidence.FULL:
                    raise ValueError("supplied mode binding required")
                request = supplied_phase.admit(self, self.supplied_input, self.producer_request)
                if Path(request["source_repo"]).resolve() != self.repo.resolve():
                    raise ValueError("supplied execution checkout mismatch")
            except Exception:
                self.state["error"] = "SOURCE"
                if self.state["owned"] and self.work.exists():
                    shutil.rmtree(self.work, onerror=retry_readonly)
                self.save()
                raise
        if self.phase == "publish":
            if supplied:
                supplied_phase.publish(self)
                self.state_path.unlink(missing_ok=True)
                return
            code = self.state["error"]
            if self.state["completed"] != list(self.phases):
                code = code or "EVIDENCE"
            if code is None and self.state["counts"] != evidence.EXPECTED_COUNTS[self.suite]:
                code = "CASE"
            evidence.write_result(
                self.output,
                self.suite,
                code is None,
                code,
                completed_phases=self.state["completed"],
                counts=self.state["counts"],
                legacy_wheel_sha256=self.state["legacy_wheel_sha256"],
                pilot=self.state["pilot"] if self.suite == evidence.FULL else None,
            )
            self.state_path.unlink(missing_ok=True)
            return
        try:
            if self.phase == "cleanup":
                self.cleanup()
            else:
                if self.state["error"] is not None:
                    raise EvidenceError("EVIDENCE")
                if self.phase not in self.phases or self.state["completed"] != list(self.phases[:self.phases.index(self.phase)]):
                    raise EvidenceError("EVIDENCE")
                if self.phase == "prepare":
                    if self.state_path.exists():
                        raise EvidenceError("PREPARE")
                    self.prepare()
                elif self.phase == "parser":
                    if supplied:
                        supplied_phase.stage_parser(self, request)
                    else:
                        self.parser_build()
                elif self.phase == "toolchain":
                    if not supplied:
                        self.toolchain()
                elif self.phase == "verify":
                    evidence.checkout_identity()
                    receipt = evidence.validate_admission(os.environ.get("ALOPEX_PILOT_ADMISSION_PATH", ""))
                    expected_pilot = {
                        "run_id": receipt["pilot_run_id"],
                        "run_attempt": receipt["pilot_run_attempt"],
                        "artifact_sha256": receipt["artifact_sha256"],
                    }
                    if self.state["pilot"] != expected_pilot:
                        raise EvidenceError("PILOT")
                    if (self.state["counts"] != evidence.EXPECTED_COUNTS[evidence.FULL]
                            or self.state["legacy_wheel_sha256"] != OLD_WHEEL_SHA256):
                        raise EvidenceError("CASE")
                else:
                    if supplied and self.phase == "normal":
                        import release_runtime
                        release_runtime.ordinary(self, request, retain_runtime=True)
                    elif supplied and self.phase == "legacy":
                        cases.legacy(self, current_env=supplied_phase.current_env(self, request))
                    else:
                        getattr(cases, self.phase)(self)
                        if supplied and self.phase == "instrumented":
                            import hashlib
                            self.state["diagnostic_asset"] = dict(kind="debug-test-hooks",
                                source_sha=request["source_sha"],
                                sha256=hashlib.sha256((self.target / "debug/_alopex.dll").read_bytes()).hexdigest(),
                                parser=request["parser_input"]["manifest_sha256"])
                self.time_guard()
            if self.phase in ("toolchain", "parser"):
                self.state["durations"][self.phase] = max(.001, time.time() - self.phase_started)
            self.state["completed"].append(self.phase)
        except Exception as exc:
            code = getattr(exc, "code", None)
            self.state["error"] = self.state["error"] or (code if code in evidence.ERRORS else self.phase.upper())
            if supplied and self.state["owned"] and self.work.exists():
                shutil.rmtree(self.work, onerror=retry_readonly)
            raise
        finally:
            self.save()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=tuple(dict.fromkeys((*SUITES[evidence.FULL], "pilot", "publish"))))
    parser.add_argument("--supplied-input")
    parser.add_argument("--producer-request")
    args = parser.parse_args()
    phase = args.phase
    try:
        PublicAcceptance(phase, supplied_input=args.supplied_input, producer_request=args.producer_request).execute()
    except Exception:
        print("WINDOWS_OVERFLOW_PUBLIC_" + phase.upper() + "_FAILED", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
