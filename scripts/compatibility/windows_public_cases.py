"""Windows public acceptance cases. Persist only the disposable database/build fixtures."""
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

import windows_overflow_common as contract

HERE = Path(__file__).resolve().parent
SCRIPT = Path(__file__).resolve()
RUST = ["cargo", "test", "--locked", "-p", "alopex-embedded", "--test", "wal_publication"]


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def runtime_pair(legacy_path, current_path):
    """Read both runtime identities from the exact files selected for the case."""
    return {"legacy_sha256": digest(Path(legacy_path)),
            "current_sha256": digest(Path(current_path))}


def runtime_module(r, python, env=None):
    """Resolve the native extension imported by a runtime executable."""
    output = r.run([python, "-c", "from alopex import _alopex;print(_alopex.__file__)"],
                   env=env, capture=True).strip()
    path = Path(output).resolve(strict=True)
    require(path.is_file())
    return path


def require(ok):
    if not ok:
        raise ValueError("CASE")


def ordinary(r, env, *, single=False):
    selector = "crates/alopex-py/tests/test_wal_overflow.py"
    if single:
        selector += "::test_sql_transaction_larger_than_ring_reopens_atomically"
    # No pytest capture files, cache, JUnit XML, traceback, or failure report.
    output = r.run([r.python, "-m", "pytest", "-q", "-s", "--tb=no",
                    "-p", "no:cacheprovider", "-p", "no:faulthandler", selector,
                    "--basetemp", r.work / "pytest"], env=env, capture=True)
    count = 1 if single else 15
    require(re.search(rf"^{count} passed(?:, \d+ warnings?)? in [^\n]+$", output, re.M) is not None)
    require(re.search(r"\b(?:failed|skipped|errors?|xfailed|xpassed|deselected)\b", output, re.I) is None)
    r.record_count("ordinary_python", count)


def package_digest(env):
    native, = (Path(env["PYTHONPATH"]) / "alopex").glob("_alopex*.pyd")
    return digest(native)


def python_boundaries(r, env, *, single=False):
    output = r.run([r.python, SCRIPT, "boundaries", r.work, package_digest(env),
                    "pilot" if single else "all"], env=env, capture=True)
    data = json.loads(output)
    expected = 1 if single else 24
    require(isinstance(data, dict) and data == {"cases": expected})
    r.record_count("python_boundary", expected)


def setup_runtime(r):
    r.run([sys.executable, "-m", "venv", r.work / "runtime"])


def install_pytest(r):
    r.run([r.python, "-m", "pip", "install", "--no-cache-dir", "pytest==8.4.2"])


def build_extension(r, env, reserve):
    r.run(["cargo", "build", "--locked", "-p", "alopex-py"], env=env, additional=reserve)


def normal(r, *, release_input=None):
    if release_input is not None:
        import release_runtime
        return release_runtime.ordinary(r, release_input)
    setup_runtime(r)
    install_pytest(r)
    build_extension(r, r.env, 12_000_000_000)
    env = r.package("normal")
    r.run([r.python, "-c", "from alopex import _alopex, WalOverflowOptions; "
           "assert not hasattr(_alopex,'_arm_wal_test_fault') and WalOverflowOptions.writes_supported()"],
          env=env)
    ordinary(r, env)


def instrumented_env(r):
    return dict(r.env, RUSTFLAGS="-D warnings --cfg alopex_wal_test_hooks",
                ALOPEX_WAL_PUBLIC_CASES="1", RUST_BACKTRACE="0")


def instrumented(r):
    env = instrumented_env(r)
    output = r.run([*RUST, "--", "--skip", "child", "--test-threads=1"],
                   env=env, additional=10_000_000_000, capture=True)
    stages = ("spool_write", "spool_sync", "spool_publish", "before_reference",
              "reference_append_sync", "reference_force_sync")
    expected = {f"{surface}::{mode}_{stage}" for surface in ("kv", "sql")
                for mode in ("error", "exit") for stage in stages}
    passed = re.findall(r"^test (\S+) \.\.\. ok\s*$", output, re.M)
    require(len(passed) == len(expected) and set(passed) == expected and
            "24 passed; 0 failed; 0 ignored" in output)
    r.record_count("rust_boundary", len(passed))
    build_extension(r, env, 8_000_000_000)
    python_boundaries(r, r.package("instrumented"))


def load_legacy(r, timed):
    old = r.work / "legacy/Scripts/python.exe"
    timed("legacy-venv", lambda: r.run([sys.executable, "-m", "venv", r.work / "legacy"]))
    wheel_dir = r.work / "old-wheel"
    timed("legacy-download", lambda: r.run([old, "-m", "pip", "download", "--no-cache-dir",
          "--no-deps", "--only-binary=:all:", "--dest", wheel_dir, "alopex==0.8.16"],
          additional=2_000_000_000))
    wheel, = wheel_dir.iterdir()
    require(wheel.name == contract.OLD_WHEEL_NAME and digest(wheel) == contract.OLD_WHEEL_SHA256)
    timed("legacy-install", lambda: r.run([old, "-m", "pip", "install", "--no-cache-dir",
          "--only-binary=:all:", wheel], additional=2_000_000_000))
    timed("legacy-import", lambda: r.run([old, "-c", "import alopex,importlib.metadata,pathlib,sys; "
          "assert importlib.metadata.version('alopex')=='0.8.16' and "
          "pathlib.Path(alopex.__file__).resolve().is_relative_to(pathlib.Path(sys.prefix).resolve())"]))
    r.record_legacy_wheel(contract.OLD_WHEEL_SHA256)
    return old


def pilot(r):
    times = {key: r.duration(key) for key in ("toolchain", "parser")}
    started = time.monotonic()

    def timed(name, fn, *, child=False):
        before = time.monotonic()
        value = fn()
        times[name] = max(0.001, r.last_child_seconds if child else time.monotonic() - before)
        if time.monotonic() - started >= contract.PILOT_MAX_SECONDS:
            raise contract.EvidenceError("TIME_BUDGET")
        return value

    timed("runtime-venv", lambda: setup_runtime(r))
    timed("pytest-install", lambda: install_pytest(r))
    timed("normal-build", lambda: build_extension(r, r.env, 12_000_000_000))
    env = timed("normal-package", lambda: r.package("normal"))
    timed("ordinary-case", lambda: ordinary(r, env, single=True), child=True)
    env = instrumented_env(r)
    timed("rust-build", lambda: r.run([*RUST, "--no-run"], env=env, additional=10_000_000_000))
    stdout = timed("rust-case", lambda: r.run([*RUST, "kv::error_spool_write", "--", "--exact",
                   "--test-threads=1"], env=env, capture=True), child=True)
    require(re.findall(r"^test (\S+) \.\.\. ok\s*$", stdout, re.M) == ["kv::error_spool_write"]
            and "1 passed; 0 failed; 0 ignored" in stdout)
    r.record_count("rust_boundary", 1)
    timed("instrumented-build", lambda: build_extension(r, env, 8_000_000_000))
    env = timed("instrumented-package", lambda: r.package("instrumented"))
    timed("python-case", lambda: python_boundaries(r, env, single=True), child=True)
    load_legacy(r, timed)
    if contract.pilot_projected_seconds(times) + contract.FULL_CLEANUP_RESERVE_SECONDS >= contract.FULL_EARLY_STOP_SECONDS:
        raise contract.EvidenceError("TIME_BUDGET")


def legacy(r, *, current_env=None):
    old = load_legacy(r, lambda _name, fn: fn())
    if current_env is None:
        current_env = dict(r.env, PYTHONPATH=str(r.work / "normal"))
    legacy_runtime = runtime_module(r, old, r.env)
    current_runtime = runtime_module(r, r.python, current_env)
    runtimes = runtime_pair(legacy_runtime, current_runtime)
    legacy_native, native = runtimes["legacy_sha256"], runtimes["current_sha256"]
    require(all(re.fullmatch("[0-9a-f]{64}", value) for value in runtimes.values()))
    db = r.work / "legacy.alopex"
    fingerprint = ""
    done = 0
    for phase in ("legacy-write", "upgrade", "legacy-reject", "reopen"):
        is_old = phase.startswith("legacy-")
        value = r.run([old if is_old else r.python, SCRIPT, "container", phase, db, native, fingerprint],
                      env=r.env if is_old else current_env, capture=phase == "legacy-write")
        if phase == "legacy-write":
            fingerprint = value.strip()
            require(re.fullmatch("[0-9a-f]{64}", fingerprint))
        done += 1
        r.record_legacy_compatibility_case(
            f"container:{phase}", legacy_runtime, current_runtime)
        r.record_count("legacy_container", done)
    require(done == 4)
    for name in ("wal-v0816", "wal-current"):
        r.run(["cargo", "build", "--locked", "--manifest-path", HERE / name / "Cargo.toml"],
              additional=5_000_000_000)
    live_cases(r)


def live_cases(r):
    import live_wal
    live_wal.legacy_crate()
    old = r.target / "debug/alopex-wal-v0816.exe"
    current = r.target / "debug/alopex-wal-current.exe"
    executed = 0

    def invoke(binary, phase, data, index):
        return json.loads(r.run([binary, phase, data], capture=True))

    def on_phase(*_args):
        nonlocal executed
        phase = ("legacy-write", "current-read", "upgrade", "legacy-reject", "reopen", "reopen")[executed]
        r.record_legacy_compatibility_case(
            f"wal:{executed}:{phase}", old, current)
        executed += 1
        r.record_count("legacy_live_wal", executed)

    live_wal.exercise(old, current, r.work / "live-store", invoke, record=on_phase)
    require(executed == 6)


def container_case(phase, path, native, original):
    import wal_overflow as wal

    def fingerprint(files):
        return hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()

    def check_original(files):
        require(fingerprint(files) == original)

    files = wal.exercise(phase, path, "0.8.16", native, check_original)
    if phase == "legacy-write":
        print(fingerprint(files))


def boundary_matrix(work, native, single):
    import publication_python as probe
    require(digest(Path(probe._alopex.__file__)) == native)
    cases = (("kv", "error", 1),) if single else tuple(
        (surface, mode, stage) for surface in ("kv", "sql")
        for mode in ("error", "exit") for stage in probe.STAGES)
    def run_fault(path, surface, mode, stage):
        child = subprocess.run([sys.executable, SCRIPT, "fault", path, surface, mode, str(stage)], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                               timeout=30, text=True, check=False)
        return child.returncode, child.stdout.splitlines()

    executed = 0
    for surface, mode, stage in cases:
        with tempfile.TemporaryDirectory(dir=work) as tmp:
            probe.exercise(Path(tmp), surface, mode, stage, run_fault)
        executed += 1
    require(executed == len(cases))
    print(json.dumps({"cases": executed}, sort_keys=True))


if __name__ == "__main__":
    try:
        require(not sys.flags.optimize)
        cmd, *args = sys.argv[1:]
        if cmd == "container":
            container_case(args[0], Path(args[1]), args[2], args[3])
        elif cmd == "boundaries":
            boundary_matrix(Path(args[0]), args[1], args[2] == "pilot")
        elif cmd == "fault":
            from publication_python import child
            child(Path(args[0]), args[1], args[2], int(args[3]))
        else:
            raise ValueError("CASE")
    except Exception:
        sys.exit(1)
