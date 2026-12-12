"""Execution limits and platform helpers shared by Windows acceptance drivers."""
import os
from pathlib import Path
import stat
import subprocess
import threading
import time

OLD_WHEEL_NAME = "alopex-0.8.16-cp38-abi3-win_amd64.whl"
OLD_WHEEL_SHA256 = "194401d71e5c41ab8e976330f6007529961aeeb1773aa9162a321725f079a0be"
PILOT_MAX_SECONDS = 1_200
PILOT_JOB_EARLY_STOP_SECONDS = 1_500
TOOLCHAIN_MAX_SECONDS = 720
FULL_EARLY_STOP_SECONDS = 6_600
FULL_CLEANUP_RESERVE_SECONDS = 600
PHYSICAL_START_FREE_BYTES = 8_000_000_000
PHYSICAL_CLEANUP_RESERVE_BYTES = 2_000_000_000
EXPECTED_STAGE_SECONDS = {"toolchain": 600, "parser": 240, "normal": 960, "instrumented": 1_920,
                          "legacy": 1_200, "verify": 240}


class EvidenceError(Exception):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def native_git_bash(git_executable):
    # PowerShell's PATH can resolve plain `bash` to System32's WSL launcher.
    # Anchor this native parser build to the Git for Windows installation.
    require(git_executable is not None, "Git for Windows executable is required")
    git = Path(git_executable).resolve()
    require(git.name.lower() == "git.exe", "expected native Git for Windows")
    for bash in (git.parent / "bash.exe", git.parent.parent / "bin/bash.exe"):
        if bash.is_file():
            return bash
    raise RuntimeError("Git for Windows bash.exe not found; do not fall back to WSL")


def retry_readonly(function, path, error_info):
    # Git pack files in the job-owned Nimble cache can carry FILE_ATTRIBUTE_READONLY.
    # Retry only that known case; keep sharing/ACL/other IO failures visible.
    error = error_info[1]
    entry = Path(path)
    if (not isinstance(error, PermissionError) or function not in (os.unlink, os.remove, os.rmdir)
            or entry.is_symlink() or entry.stat().st_mode & stat.S_IWRITE):
        raise error
    entry.chmod(entry.stat().st_mode | stat.S_IWRITE)
    function(path)


def pilot_projected_seconds(timings):
    """Conservative full-workload forecast; unmeasured legacy work keeps its reserve."""
    required = ("toolchain", "parser", "runtime-venv", "pytest-install", "normal-build", "normal-package",
                "ordinary-case", "rust-build", "rust-case", "instrumented-build",
                "instrumented-package", "python-case",
                "legacy-venv", "legacy-download", "legacy-install", "legacy-import")
    if set(timings) != set(required) or any(not isinstance(timings[key], (int, float))
                                            or timings[key] <= 0 for key in required):
        raise EvidenceError("PILOT")
    case_cost = (15 * timings["ordinary-case"] + 24 * timings["rust-case"]
                 + 24 * timings["python-case"])
    setup_cost = sum(timings[key] for key in required
                     if key not in ("ordinary-case", "rust-case", "python-case"))
    return 2 * (setup_cost + case_cost) + 25 * 60 + 5 * 60 + 5 * 60


def projected_full_time(job_started, now, phase, phase_started):
    stages = tuple(EXPECTED_STAGE_SECONDS)
    if phase not in ("prepare", *stages) or not (0 <= job_started <= phase_started <= now):
        raise EvidenceError("TIME_BUDGET")
    remaining = sum(EXPECTED_STAGE_SECONDS[name] for name in stages)
    if phase != "prepare":
        index = stages.index(phase)
        stage_elapsed = now - phase_started
        remaining = (max(EXPECTED_STAGE_SECONDS[phase] - stage_elapsed, stage_elapsed)
                     + sum(EXPECTED_STAGE_SECONDS[name] for name in stages[index + 1:]))
    return now - job_started + remaining + FULL_CLEANUP_RESERVE_SECONDS


def stop_process_tree(process):
    if process.poll() is not None:
        return
    # taskkill /T /F returns exit code 128 if any descendant exited between
    # tree enumeration and termination; verify termination via process.wait().
    try:
        subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"],
                       stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                       timeout=30, check=False)
    except (OSError, subprocess.TimeoutExpired):
        if process.poll() is None:
            raise EvidenceError("STOP_FAILURE") from None
        return
    try:
        process.wait(timeout=20)
    except subprocess.TimeoutExpired:
        raise EvidenceError("STOP_FAILURE") from None


def quiet_command(command, *, env=None, cwd=None, max_stdout=0, watchdog=None, deadline=None,
                  on_child_exit=None):
    """Run with no log sink. Only commands with a result parser receive bounded stdout."""
    buffer = bytearray()
    excess = threading.Event()

    def collect(pipe):
        with pipe:
            while chunk := pipe.read(65536):
                space = max_stdout - len(buffer)
                buffer.extend(chunk[:space])
                if len(chunk) > space:
                    excess.set()

    with subprocess.Popen(command, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE if max_stdout else subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL) as process:
        reader = None
        if max_stdout:
            reader = threading.Thread(target=collect, args=(process.stdout,), daemon=True)
            reader.start()
        # Timestamp child exit independently: a host allocation scan may still
        # be walking the filesystem after a short benchmark case has finished.
        ended = threading.Event()
        started = time.monotonic()

        def wait_for_child():
            process.wait()
            if on_child_exit is not None:
                on_child_exit(max(.001, time.monotonic() - started))
            ended.set()

        waiter = threading.Thread(target=wait_for_child, daemon=True)
        waiter.start()
        try:
            while True:
                timeout = 15
                if deadline is not None:
                    timeout = min(timeout, deadline - time.monotonic())
                    if timeout <= 0:
                        raise EvidenceError("TIME_BUDGET")
                if ended.wait(timeout=timeout):
                    break
                if watchdog is not None:
                    watchdog()
                if excess.is_set():
                    raise EvidenceError("CASE")
        except BaseException:
            if os.name == "nt":
                stop_process_tree(process)
            else:
                process.kill()
            raise
        finally:
            if reader is not None:
                reader.join(timeout=5)
        if process.returncode or excess.is_set() or (reader is not None and reader.is_alive()):
            raise EvidenceError("CASE")
    return buffer.decode("utf-8", errors="replace")
