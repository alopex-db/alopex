#!/usr/bin/env python3
"""One-sample preliminary measurement for #712 and #684.

This is not the formal 52-run SQL comparison or the formal 54-cell audit.
It uses the same public operation boundary, then applies the unrounded
two-times gate. Nested stage timings are reported separately and are never
added into the outer sample.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time
import urllib.request
import zipfile

SCHEMA = "alopex.performance-pilot/v1"
TARGET_MULTIPLIER = 1
STOP_AFTER = 2
CANDIDATE_COMMIT = "f1ea765df3b7b5ddcfa03668f441d13ba8a114d4"
CANDIDATE_TREE = "6a260edc4c9d41082b589d1650248c569f9af3fe"
CANDIDATE_VERSION = "0.8.18"
CANDIDATE_ASSETS_DIGEST = "78a0d77cce32a5ac405a216dc7c7c3b3a72d346ced8507cdca82cb603fce026c"
CANDIDATE_ASSET_RUN = "50633570666"
CANDIDATE_RECEIPT_SHA256 = "a221d42519992454e7d548ca3d312d3ba0c9881fd5462fd6215e1543a6d651a0"
BEFORE_COMMIT = "b5ad28540edcd8aacb91ff0d2d3dae8f4fd873bf"
BEFORE_ASSETS_DIGEST = "bac11edf712aeb7960c28b081b50b088223deb9f5a34ca1053945cd1d9a66b4e"
BEFORE_ASSET_RUN = "49257184228"
REPOSITORY = "alopex-db/alopex"
ASSET_NAME = "native-product-assets"
PG_VERSION = "16.14-1.pgdg24.04+1"
PGDG_KEY_URL = "https://www.postgresql.org/media/keys/ACCC4CF8.asc"
PGDG_KEY_SHA256 = "0144068502a1eddd2a0280ede10ef607d1ec592ce819940991203941564e8e76"
SQL_CASES = ("aggregate", "ordered", "select-all", "insert-rollback")
SQL = {
    "aggregate": "SELECT COUNT(*) AS count FROM bench WHERE enabled = true",
    "ordered": "SELECT id, COALESCE(value, 0) AS value FROM bench WHERE id >= 0 ORDER BY id LIMIT 16",
    "select-all": "SELECT id, value FROM bench WHERE enabled = true",
    "insert-rollback": "INSERT INTO perf_items VALUES (3, 'returning') RETURNING id",
}
CLIENT_FIELDS = ("bind_ns", "transport_ns", "parse_ns", "rows_ns", "residual_ns")
WARMUPS = 3


class PilotFailure(RuntimeError):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def judge_ns(candidate_ns, reference_ns, target_multiplier=TARGET_MULTIPLIER):
    """Return the unrounded gate. Ratio 2 is allowed; the next integer stops."""
    if (type(candidate_ns) is not int or type(reference_ns) is not int or
            type(target_multiplier) is not int or candidate_ns <= 0 or
            reference_ns <= 0 or target_multiplier <= 0):
        return {"decision": "hold", "candidate_ns": candidate_ns,
                "reference_ns": reference_ns}
    allowance = reference_ns * target_multiplier
    decision = "stop" if candidate_ns > allowance * STOP_AFTER else "start"
    return {"decision": decision, "candidate_ns": candidate_ns,
            "reference_ns": reference_ns, "allowance_ns": allowance,
            "ratio_numerator": candidate_ns, "ratio_denominator": allowance,
            "target_multiplier": target_multiplier}


def rollup(decisions):
    # A generator is truthy and can be read only once. Materialize first.
    items = list(decisions)
    if not items or any(item == "hold" for item in items):
        return "hold"
    if any(item == "stop" for item in items):
        return "stop"
    return "start"


def components_fit(outer_ns, parts):
    """Nested parts stay inside the outer sample and are not added to it."""
    if type(outer_ns) is not int or outer_ns <= 0:
        return False
    if any(type(part) is not int or part < 0 for part in parts):
        return False
    return sum(parts) <= outer_ns


def client_stages(timing):
    if not isinstance(timing, dict):
        raise PilotFailure("STAGE")
    if any(type(timing.get(key)) is not int or timing[key] < 0 for key in CLIENT_FIELDS):
        raise PilotFailure("STAGE")
    total = sum(timing[key] for key in CLIENT_FIELDS)
    if timing.get("total_ns") != total:
        raise PilotFailure("STAGE")
    return {key: timing[key] for key in CLIENT_FIELDS}


def expected_rows(case):
    if case == "aggregate":
        return [{"count": 17125}]
    if case == "ordered":
        return [{"id": index, "value": float(index)} for index in range(16)]
    if case == "select-all":
        return [{"id": index, "value": float(index)} for index in range(0, 34250, 2)]
    if case == "insert-rollback":
        return [{"id": 3}]
    raise PilotFailure("CASE")


def normalize_rows(rows):
    if type(rows) is not list:
        return None
    normalized = []
    for row in rows:
        if type(row) is not dict:
            return None
        item = {}
        for key, value in row.items():
            if type(value) is bool:
                return None
            if key == "value" and type(value) in (int, float):
                item[key] = float(value)
            elif key in ("id", "count") and type(value) is int:
                item[key] = value
            else:
                item[key] = value
        normalized.append(item)
    return normalized


def rows_match(case, rows):
    return normalize_rows(rows) == expected_rows(case)


def pilot_samples(formal_samples):
    """One cold sample and one warmed sample. Formal repeats stay single."""
    if formal_samples == 6:
        return 2
    if formal_samples == 1:
        return 1
    raise PilotFailure("SAMPLES")


def begin_grid():
    from native_begin_matrix import plan
    from native_begin_supervisor import probes
    cells = []
    for cell in plan():
        operations = []
        for spec in probes(cell["rows"]):
            operations.append({"mode": spec["mode"], "operation": spec["operation"],
                               "repeat": spec["repeat"], "samples": pilot_samples(spec["samples"])})
        cells.append({**cell, "operations": operations})
    return cells


def verify_tree(root, *, source_commit, assets_digest, version=None, tree=None):
    root = Path(root)
    manifest_path = root / "assets" / "assets.json"
    if sha256(manifest_path) != assets_digest:
        raise PilotFailure("ASSET")
    manifest = json.loads(manifest_path.read_text())
    if (manifest.get("schema") != "alopex.test-env-assets/v1" or
            manifest.get("platform") != "linux/amd64" or
            manifest.get("source_commit") != source_commit):
        raise PilotFailure("ASSET")
    entries = {}
    for item in manifest.get("files", []):
        path = root / "assets" / item["path"]
        if (item.get("role") in entries or sha256(path) != item.get("sha256") or
                path.stat().st_size != item.get("size")):
            raise PilotFailure("ASSET")
        entries[item["role"]] = item
    if set(entries) != {"server", "wheel", "library", "receipt", "harness"}:
        raise PilotFailure("ASSET")
    receipt = json.loads((root / "assets" / entries["receipt"]["path"]).read_text())
    source = receipt.get("source")
    if (receipt.get("schema") != "alopex.performance-build/v1" or
            not isinstance(source, dict) or source.get("commit") != source_commit or
            source.get("profile") != "release"):
        raise PilotFailure("ASSET")
    if version is not None and receipt.get("version") != version:
        raise PilotFailure("ASSET")
    if tree is not None and source.get("tree") != tree:
        raise PilotFailure("ASSET")
    if version is not None:
        with zipfile.ZipFile(root / "assets" / entries["wheel"]["path"]) as archive:
            metadata = [name for name in archive.namelist() if name.endswith(".dist-info/METADATA")]
            if len(metadata) != 1 or f"Version: {version}\n" not in archive.read(metadata[0]).decode():
                raise PilotFailure("ASSET")
    result_path = root / "result.json"
    if result_path.is_file():
        result = json.loads(result_path.read_text())
        if (result.get("source", {}).get("commit") != source_commit or
                result.get("assets_digest") != assets_digest):
            raise PilotFailure("ASSET")
    return {"source_commit": source_commit, "assets_digest": assets_digest,
            "wheel": entries["wheel"]["path"], "server": entries["server"]["path"],
            "library": str(Path(entries["library"]["path"]).parent)}


def write_public(path, document):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n")
    temporary.replace(path)


def base_document(issue, decision, cases, comparison):
    return {"schema": SCHEMA, "issue": issue, "decision": decision,
            "source_commit": CANDIDATE_COMMIT, "source_tree": CANDIDATE_TREE,
            "version": CANDIDATE_VERSION, "assets_digest": CANDIDATE_ASSETS_DIGEST,
            "asset_run": CANDIDATE_ASSET_RUN, "comparison_target": comparison,
            "target_multiplier": TARGET_MULTIPLIER, "unit": "ns", "cases": cases,
            "formal_measurement": "not-started"}


def populate(connection, driver, rows):
    execute = _executor(connection, driver)
    if driver == "alopex":
        execute("CREATE TABLE bench (id INTEGER PRIMARY KEY, value DOUBLE, enabled BOOLEAN)")
    else:
        execute("DROP TABLE IF EXISTS bench")
        execute("CREATE TABLE bench (id INTEGER PRIMARY KEY, value DOUBLE PRECISION, enabled BOOLEAN)")
    for start in range(0, rows, 100):
        values = ",".join(
            f"({index},{float(index)},{str(index % 2 == 0).lower()})"
            for index in range(start, min(start + 100, rows)))
        execute(f"INSERT INTO bench VALUES {values}")
    if driver != "alopex" and not getattr(connection, "autocommit", False):
        connection.commit()


def _executor(connection, driver):
    def execute(sql, target=None):
        target = connection if target is None else target
        if driver == "alopex":
            return target.execute_sql(sql) or []
        cursor = target.execute(sql)
        return cursor.fetchall() if cursor.description else []
    return execute


def measure_sql_case(connection, driver, case, clock, client_log, write_mode=None):
    execute = _executor(connection, driver)
    if case in ("aggregate", "ordered", "select-all"):
        execute("DROP TABLE IF EXISTS bench")
        populate(connection, driver, 34250)
        sql = SQL[case]

        def operation():
            started = len(client_log)
            result = execute(sql)
            return result, client_log[started:]
    else:
        execute("DROP TABLE IF EXISTS perf_items")
        execute("CREATE TABLE perf_items (id INTEGER PRIMARY KEY, value TEXT)")
        execute("INSERT INTO perf_items VALUES (1, 'old')")

        def operation():
            stages = {}
            started = len(client_log)
            mark = clock()
            if driver == "alopex":
                target = connection.begin(write_mode)
            else:
                connection.execute("BEGIN")
                target = connection
            stages["begin_ns"] = clock() - mark
            try:
                mark = clock()
                result = execute(SQL[case], target)
                stages["insert_ns"] = clock() - mark
                return result, stages, client_log[started:]
            finally:
                mark = clock()
                target.rollback()
                stages["rollback_ns"] = clock() - mark

    if not rows_match(case, operation()[0]):
        raise PilotFailure("RESULT")
    for _ in range(WARMUPS):
        observed = operation()
        if not rows_match(case, observed[0]):
            raise PilotFailure("RESULT")
    client_log.clear()
    outer_mark = clock()
    observed = operation()
    outer = clock() - outer_mark
    if not rows_match(case, observed[0]) or type(outer) is not int or outer <= 0:
        raise PilotFailure("RESULT")
    if case == "insert-rollback":
        _result, stages, captured = observed
        if execute("SELECT id, value FROM perf_items ORDER BY id") != [{"id": 1, "value": "old"}]:
            raise PilotFailure("RESULT")
        if (any(type(stages[key]) is not int or stages[key] <= 0
                for key in ("begin_ns", "insert_ns", "rollback_ns")) or
                not components_fit(outer, [stages["begin_ns"], stages["insert_ns"], stages["rollback_ns"]])):
            raise PilotFailure("STAGE")
        stages = dict(stages)
        if driver == "alopex":
            if len(captured) != 1:
                raise PilotFailure("STAGE")
            stages["insert_client"] = client_stages(captured[0])
            if not components_fit(stages["insert_ns"], list(stages["insert_client"].values())):
                raise PilotFailure("STAGE")
    else:
        _result, captured = observed
        if driver == "alopex":
            if len(captured) != 1:
                raise PilotFailure("STAGE")
            stages = client_stages(captured[0])
            if not components_fit(outer, list(stages.values())):
                raise PilotFailure("STAGE")
        else:
            stages = {}
    return {"case": case, "outer_ns": outer, "stages": stages, "result_ok": True}


def score_sql(candidate_cases, reference_cases):
    scored = []
    by_reference = {item["case"]: item for item in reference_cases}
    for item in candidate_cases:
        reference = by_reference.get(item["case"])
        required = ("begin_ns", "insert_ns", "rollback_ns") if item["case"] == "insert-rollback" else CLIENT_FIELDS
        if (reference is None or not item.get("result_ok") or not reference.get("result_ok") or
                any(name not in item.get("stages", {}) for name in required)):
            scored.append({"case": item["case"], "decision": "hold", "unit": "ns"})
            continue
        judged = judge_ns(item["outer_ns"], reference["outer_ns"])
        judged.update(case=item["case"], unit="ns", stages=item["stages"],
                      result_ok=True, reference_stages=reference.get("stages"))
        scored.append(judged)
    if [item["case"] for item in scored] != list(SQL_CASES):
        return scored, "hold"
    return scored, rollup(item["decision"] for item in scored)


def download_assets(run_id, destination):
    destination.mkdir(parents=True, exist_ok=True)
    subprocess.check_call(["gh", "run", "download", run_id, "-R", REPOSITORY,
                           "-n", ASSET_NAME, "-D", str(destination)],
                          stdout=subprocess.DEVNULL)


def require_hosted():
    if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
        raise PilotFailure("HOST")
    expected = os.environ.get("EXPECTED_CONTROLLER_SHA", "")
    if expected != os.environ.get("GITHUB_SHA", "") or len(expected) != 40:
        raise PilotFailure("CONTROLLER")


def postgres_install_command():
    """Pin PostgreSQL 16.14 even when the runner already has a newer build.

    ubuntu-24.04 images ship a later postgresql-16, so this install is a
    downgrade and apt refuses it unless --allow-downgrades is set. The
    measurement still checks that postgres --version reports 16.14.
    """
    pinned = [f"{name}={PG_VERSION}" for name in ("postgresql-16", "postgresql-client-16", "libpq5")]
    return ["sudo", "-n", "env", "DEBIAN_FRONTEND=noninteractive", "NEEDRESTART_MODE=a", "apt-get",
            "install", "-y", "--allow-downgrades", "--no-install-recommends", *pinned,
            "-o", "Dpkg::Options::=--force-confdef", "-o", "Dpkg::Options::=--force-confold"]


def install_postgres(work):
    key = Path(work) / "pgdg.asc"
    payload = urllib.request.urlopen(PGDG_KEY_URL, timeout=30).read()
    if hashlib.sha256(payload).hexdigest() != PGDG_KEY_SHA256:
        raise PilotFailure("POSTGRES")
    key.write_bytes(payload)
    subprocess.check_call(["sudo", "-n", "install", "-d", "-m", "0755", "/etc/apt/keyrings"])
    subprocess.check_call(["sudo", "-n", "install", "-m", "0644", str(key), "/etc/apt/keyrings/pgdg-pilot.asc"])
    source = Path(work) / "pgdg.sources"
    source.write_text(
        "Types: deb\n"
        "URIs: https://apt-archive.postgresql.org/pub/repos/apt\n"
        "Suites: noble-pgdg-archive\n"
        "Components: main\n"
        "Signed-By: /etc/apt/keyrings/pgdg-pilot.asc\n")
    subprocess.check_call(["sudo", "-n", "cp", str(source), "/etc/apt/sources.list.d/pgdg-pilot.sources"])
    apt = ["sudo", "-n", "env", "DEBIAN_FRONTEND=noninteractive", "NEEDRESTART_MODE=a", "apt-get"]
    subprocess.check_call([*apt, "update"])
    # The image cluster can hold the binaries the downgrade replaces.
    subprocess.call(["sudo", "-n", "pg_ctlcluster", "16", "main", "stop"])
    subprocess.check_call(postgres_install_command())
    version = subprocess.check_output(["/usr/lib/postgresql/16/bin/postgres", "--version"], text=True)
    if version.split()[2] != "16.14":
        raise PilotFailure("POSTGRES")
    subprocess.call(["sudo", "-n", "pg_ctlcluster", "16", "main", "stop"])


def start_postgres(work):
    pg = Path("/usr/lib/postgresql/16/bin")
    state = Path(work) / "pg"
    data, sock = state / "data", state / "socket"
    previous = os.umask(0o077)
    try:
        data.mkdir(parents=True)
        sock.mkdir()
    finally:
        os.umask(previous)
    user = subprocess.check_output(["id", "-un"], text=True).strip()
    subprocess.check_call([str(pg / "initdb"), "-D", str(data), f"--username={user}",
                           "--auth-local=peer", "--auth-host=reject", "--no-locale", "--encoding=UTF8"],
                          stdout=subprocess.DEVNULL)
    with (data / "postgresql.conf").open("a") as config:
        config.write("\n".join(["listen_addresses = ''",
                                f"unix_socket_directories = '{sock}'",
                                "unix_socket_permissions = '0700'",
                                "fsync = on", "synchronous_commit = on",
                                "autovacuum = off", "max_parallel_workers_per_gather = 0", ""]))
    (data / "pg_hba.conf").write_text(
        f"local postgres {user} peer\nlocal acceptance {user} peer\n"
        "local all all reject\nhost all all all reject\n")
    log = (state / "postgres.log").open("w")
    proc = subprocess.Popen([str(pg / "postgres"), "-D", str(data)], stdout=log, stderr=subprocess.STDOUT,
                            start_new_session=True)
    deadline = time.monotonic() + 30
    ready = pg / "pg_isready"
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise PilotFailure("POSTGRES")
        if subprocess.run([str(ready), "-h", str(sock), "-U", user, "-d", "postgres"],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
            break
        time.sleep(0.1)
    else:
        raise PilotFailure("POSTGRES")
    subprocess.check_call([str(pg / "psql"), "-h", str(sock), "-U", user, "-d", "postgres",
                           "-v", "ON_ERROR_STOP=1", "-c", f"CREATE DATABASE acceptance OWNER {user}"],
                          stdout=subprocess.DEVNULL)
    return proc, f"host={sock} dbname=acceptance user={user}"


def start_server(asset_root, identity, work):
    root = Path(asset_root) / "assets"
    data = Path(work) / "alopex-data"
    data.mkdir()
    ports = {}
    for name in ("http", "grpc", "admin"):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            ports[name] = probe.getsockname()[1]
    config = Path(work) / "alopex.toml"
    config.write_text(
        f'http_bind = "127.0.0.1:{ports["http"]}"\n'
        f'grpc_bind = "127.0.0.1:{ports["grpc"]}"\n'
        f'admin_bind = "127.0.0.1:{ports["admin"]}"\n'
        f'data_dir = "{data}"\n'
        'copy_allowed_dirs = []\nauth_mode = { type = "none" }\n')
    env = os.environ.copy()
    library = str(root / identity["library"])
    env["LD_LIBRARY_PATH"] = library if not env.get("LD_LIBRARY_PATH") else library + ":" + env["LD_LIBRARY_PATH"]
    server = root / identity["server"]
    server.chmod(server.stat().st_mode | 0o755)
    log = (Path(work) / "server.log").open("w")
    proc = subprocess.Popen([str(server), "--config", str(config)], env=env, stdout=log,
                            stderr=subprocess.STDOUT, start_new_session=True)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise PilotFailure("SERVER")
        try:
            with socket.create_connection(("127.0.0.1", ports["http"]), 0.2):
                return proc, f"http://127.0.0.1:{ports['http']}", env["LD_LIBRARY_PATH"]
        except OSError:
            time.sleep(0.1)
    raise PilotFailure("SERVER")


def stop(proc):
    if proc is None or proc.poll() is not None:
        return
    os.killpg(proc.pid, signal.SIGTERM)
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.wait(timeout=5)


def make_venv(work, wheel, *, postgres=False):
    venv = Path(work) / "venv"
    subprocess.check_call([sys.executable, "-m", "venv", str(venv)])
    python = venv / "bin" / "python"
    packages = ["psycopg[binary]==3.2.10", str(wheel)] if postgres else [str(wheel)]
    subprocess.check_call([str(python), "-m", "pip", "install", "--no-cache-dir", *packages])
    return python


def run_sql(public, work):
    require_hosted()
    asset_root = Path(work) / "candidate"
    download_assets(CANDIDATE_ASSET_RUN, asset_root)
    identity = verify_tree(asset_root, source_commit=CANDIDATE_COMMIT,
                           assets_digest=CANDIDATE_ASSETS_DIGEST, version=CANDIDATE_VERSION,
                           tree=CANDIDATE_TREE)
    if sha256(asset_root / "assets" / "receipts" / "build.json") != CANDIDATE_RECEIPT_SHA256:
        raise PilotFailure("ASSET")
    install_postgres(work)
    server = postgres = None
    try:
        postgres, dsn = start_postgres(work)
        server, url, library = start_server(asset_root, identity, work)
        python = make_venv(work, asset_root / "assets" / identity["wheel"], postgres=True)
        env = os.environ.copy()
        env["ALOPEX_PERF_SERVER_URL"] = url
        env["ALOPEX_PERF_POSTGRES_DSN"] = dsn
        env["LD_LIBRARY_PATH"] = library
        subprocess.check_call([str(python), __file__, "measure-sql", "--public", str(public)], env=env)
    finally:
        stop(server)
        stop(postgres)


def measure_sql_main(public):
    import alopex
    import psycopg
    from psycopg.rows import dict_row
    captured = []
    connection = alopex.connect(os.environ["ALOPEX_PERF_SERVER_URL"], keep_alive=True,
                                sql_timing_sink=captured.append)
    if not isinstance(connection, alopex.RemoteDatabase):
        raise PilotFailure("API")
    pg = psycopg.connect(os.environ["ALOPEX_PERF_POSTGRES_DSN"], autocommit=True,
                         row_factory=dict_row, prepare_threshold=None)
    version = pg.execute("SHOW server_version").fetchone()["server_version"]
    if not str(version).startswith("16.14"):
        raise PilotFailure("POSTGRES")
    candidate, reference = [], []
    try:
        for case in SQL_CASES:
            candidate.append(measure_sql_case(connection, "alopex", case, time.perf_counter_ns, captured,
                                               alopex.TxnMode.READ_WRITE))
            reference.append(measure_sql_case(pg, "postgresql", case, time.perf_counter_ns, []))
    finally:
        connection.close()
        pg.close()
    cases, decision = score_sql(candidate, reference)
    write_public(public, base_document("712", decision, cases, "postgresql-16.14"))
    print(json.dumps({"decision": decision, "cases": [item["case"] for item in cases]}))
    if decision == "hold":
        raise PilotFailure("HOLD")


def parse_probe(stdout, samples):
    events = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
    if len(events) != samples + 2 or events[0].get("event") != "ready" or events[-1].get("event") != "complete":
        raise PilotFailure("PROBE")
    if events[-1].get("all_rows_unchanged") is not True:
        raise PilotFailure("RESULT")
    parsed = []
    for event in events[1:-1]:
        if event.get("event") != "sample":
            raise PilotFailure("PROBE")
        state = "first_after_open" if event.get("first_after_open") is True else "explicitly_warmed"
        parsed.append({"state": state, "begin_ns": event.get("begin_ns"),
                       "query_ns": event.get("query_ns"), "rollback_ns": event.get("rollback_ns"),
                       "auto_total_ns": event.get("auto_total_ns"),
                       "rss_before_bytes": event["before"]["rss_bytes"],
                       "rss_after_bytes": event["after_finish"]["rss_bytes"]})
    return parsed


def metric_names(mode, operation):
    if mode == "auto":
        return ("auto_total_ns", "rss_before_bytes", "rss_after_bytes")
    names = ["begin_ns", "rollback_ns", "rss_before_bytes", "rss_after_bytes"]
    if operation == "query":
        names.insert(1, "query_ns")
    return tuple(names)


def score_begin(candidate_cells, before_cells):
    before = {(item["rows"], item["indexes"], item["trial"]): item for item in before_cells}
    scored = []
    for cell in candidate_cells:
        match = before.get((cell["rows"], cell["indexes"], cell["trial"]))
        if match is None:
            scored.append({"decision": "hold", "id": cell["id"]})
            continue
        for operation, reference in zip(cell["operations"], match["operations"]):
            for sample, reference_sample in zip(operation["samples"], reference["samples"]):
                for metric in metric_names(operation["mode"], operation["operation"]):
                    judged = judge_ns(sample.get(metric), reference_sample.get(metric))
                    judged.update(id=cell["id"], rows=cell["rows"], indexes=cell["indexes"],
                                  trial=cell["trial"], mode=operation["mode"],
                                  operation=operation["operation"], repeat=operation["repeat"],
                                  cache_state=sample["state"], metric=metric,
                                  unit="bytes" if metric.startswith("rss_") else "ns",
                                  result_ok=True)
                    if sample["state"] != reference_sample["state"]:
                        judged["decision"] = "hold"
                    scored.append(judged)
    return scored, rollup(item["decision"] for item in scored)


def _probe(python, probe, path, rows, indexes, action, mode, operation, samples, library):
    command = [str(python), str(probe), "--manual", "--action", action, "--path", str(path),
               "--rows", str(rows), "--indexes", str(indexes), "--samples", str(samples)]
    if action == "probe":
        command.extend(["--mode", mode, "--operation", operation])
    env = os.environ.copy()
    env["LD_LIBRARY_PATH"] = library
    completed = subprocess.run(command, env=env, text=True, capture_output=True, check=False)
    if completed.returncode != 0:
        raise PilotFailure("PROBE")
    return completed.stdout


def run_begin(public, work):
    require_hosted()
    work = Path(work)
    candidate_root = work / "candidate"
    before_root = work / "before"
    download_assets(CANDIDATE_ASSET_RUN, candidate_root)
    download_assets(BEFORE_ASSET_RUN, before_root)
    candidate = verify_tree(candidate_root, source_commit=CANDIDATE_COMMIT,
                            assets_digest=CANDIDATE_ASSETS_DIGEST, version=CANDIDATE_VERSION,
                            tree=CANDIDATE_TREE)
    before = verify_tree(before_root, source_commit=BEFORE_COMMIT, assets_digest=BEFORE_ASSETS_DIGEST)
    probe = Path(__file__).with_name("native_begin_probe.py")
    subjects = {}
    for name, root, identity in (("candidate", candidate_root, candidate), ("before", before_root, before)):
        subjects[name] = {"python": make_venv(work / name, root / "assets" / identity["wheel"]),
                          "library": str(root / "assets" / identity["library"])}
    collected = {"candidate": [], "before": []}
    for cell in begin_grid():
        subject = subjects[cell["subject"]]
        cell_dir = work / "cells" / cell["id"]
        cell_dir.mkdir(parents=True)
        database = cell_dir / "db.alopex"
        _probe(subject["python"], probe, database, cell["rows"], cell["indexes"], "seed",
               "rw", "noop", 1, subject["library"])
        operations = []
        for spec in cell["operations"]:
            stdout = _probe(subject["python"], probe, database, cell["rows"], cell["indexes"], "probe",
                            spec["mode"], spec["operation"], spec["samples"], subject["library"])
            operations.append({**spec, "samples": parse_probe(stdout, spec["samples"])})
        collected[cell["subject"]].append({"id": cell["id"], "rows": cell["rows"], "indexes": cell["indexes"],
                                            "trial": cell["trial"], "operations": operations})
        subprocess.check_call(["rm", "-rf", str(cell_dir)])
    cases, decision = score_begin(collected["candidate"], collected["before"])
    document = base_document("684", decision, cases, "before:" + BEFORE_COMMIT)
    document["before_commit"] = BEFORE_COMMIT
    document["before_assets_digest"] = BEFORE_ASSETS_DIGEST
    document["before_asset_run"] = BEFORE_ASSET_RUN
    document["cells"] = 54
    write_public(public, document)
    print(json.dumps({"decision": decision, "comparisons": len(cases)}))
    if decision == "hold":
        raise PilotFailure("HOLD")


def main(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run")
    run.add_argument("--issue", choices=["712", "684"], required=True)
    run.add_argument("--public", type=Path, required=True)
    run.add_argument("--work", type=Path)
    measure = commands.add_parser("measure-sql")
    measure.add_argument("--public", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "measure-sql":
            measure_sql_main(args.public)
            return 0
        work = args.work or Path(os.environ["RUNNER_TEMP"]) / "performance-pilot"
        work.mkdir(parents=True, exist_ok=True)
        if args.issue == "712":
            run_sql(args.public, work)
        else:
            run_begin(args.public, work)
        return 0
    except PilotFailure as error:
        print(json.dumps({"decision": "hold", "code": error.code}))
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
