#!/usr/bin/env python3
"""Measure fully consumed FTS queries on two installed wheels with a fixed count and ranking oracle."""

import argparse
import hashlib
import json
import math
import os
import random
import shutil
import statistics
import subprocess
import sys
import time
import tempfile
from pathlib import Path


def summary(values):
    if not values or any(not math.isfinite(x) or x <= 0 for x in values):
        raise ValueError("positive finite samples required")
    med = statistics.median(values)
    return {"median": med, "mad": statistics.median(abs(x - med) for x in values)}


def ratio_interval(values, seed):
    rng = random.Random(seed)
    samples = sorted(
        statistics.median(rng.choices(values, k=len(values))) for _ in range(2000)
    )
    return [samples[49], samples[1949]]


def validate_rows(rows, kind, n, limit=2):
    if kind == "count":
        return rows == [{"hits": n + 1}]
    if kind != "rank":
        raise ValueError("unknown query kind")
    expected_ids = [n + 1, *range(1, min(n + 1, limit))]
    return [row["id"] for row in rows] == expected_ids


def ratio_direction(interval, rounds=30):
    if rounds < 30:
        return "insufficient_pairs"
    if interval[0] > 1:
        return "longer"
    if interval[1] < 1:
        return "shorter"
    return "inconclusive"


def worker():
    import importlib.metadata
    from alopex import Database

    db = None
    config = "simple"
    query = "token"
    for line in sys.stdin:
        request = json.loads(line)
        try:
            if request["op"] == "init":
                n = request["rows"]
                config = request.get("config", "simple")
                if config not in ("simple", "japanese"):
                    raise ValueError("unsupported config")
                ordinary, winner, query = (
                    ("token other", "token token", "token")
                    if config == "simple"
                    else ("東京都の交通政策", "交通", "交通")
                )
                import alopex._alopex as native

                native_hash = hashlib.sha256(
                    Path(native.__file__).read_bytes()
                ).hexdigest()
                if native_hash != request["native_sha256"]:
                    raise ValueError("native artifact identity mismatch")
                plugin_hash = None
                dictionary_hashes = {}
                if config == "japanese":
                    plugin_hash = hashlib.sha256(
                        Path(os.environ["ALOPEX_FTS_PLUGIN_PATHS"]).read_bytes()
                    ).hexdigest()
                    if plugin_hash != request["plugin_sha256"]:
                        raise ValueError("plugin artifact identity mismatch")
                if config == "japanese":
                    plugin = Path(os.environ["ALOPEX_FTS_PLUGIN_PATHS"])
                    dictionary = Path(
                        os.environ.get(
                            "ALOPEX_FTS_IPADIC_DIR", str(plugin.parent / "ipadic")
                        )
                    )
                    for name in (
                        "char_def.bin",
                        "dict.da",
                        "dict.vals",
                        "dict.words",
                        "dict.wordsidx",
                        "matrix.mtx",
                        "unk.bin",
                    ):
                        with (dictionary / name).open("rb") as f:
                            first = f.read(1024 * 1024)
                            if not first:
                                raise ValueError("empty dictionary asset")
                            digest = hashlib.sha256(first)
                            for chunk in iter(lambda: f.read(1024 * 1024), b""):
                                digest.update(chunk)
                            dictionary_hashes[name] = digest.hexdigest()
                if db is not None:
                    db.close()
                persistent_path = request.get("database")
                db = (
                    Database.open(persistent_path)
                    if persistent_path
                    else Database.open_in_memory()
                )
                db.execute_sql("CREATE TABLE docs(id INT PRIMARY KEY, body TEXT)")
                db.execute_sql(
                    f"INSERT INTO docs SELECT g.n, '{ordinary}' FROM GENERATE_SERIES(1,{n}) AS g(n)"
                )
                db.execute_sql(f"INSERT INTO docs VALUES ({n+1}, '{winner}')")
                if persistent_path:
                    db.close()
                    unindexed = Path(persistent_path + "-unindexed")
                    shutil.copytree(persistent_path, unindexed)
                    db = Database.open(persistent_path)
                db.execute_sql(
                    f"CREATE INDEX docs_fts ON docs(body) USING FTS WITH(config={config})"
                )
                result = {
                    "version": importlib.metadata.version("alopex"),
                    "native_sha256": native_hash,
                    "plugin_sha256": plugin_hash,
                    "dictionary_sha256": dictionary_hashes,
                }
            elif request["op"] in ("build", "reopen"):
                if request["op"] == "build":
                    # Use the same closed, unindexed fixture for every build.
                    # Copy, open, verification and cleanup sit outside the timer.
                    with tempfile.TemporaryDirectory(dir=unindexed.parent) as scratch:
                        path = Path(scratch) / "build"
                        shutil.copytree(unindexed, path)
                        build_db = Database.open(str(path))
                        try:
                            start = time.perf_counter_ns()
                            build_db.execute_sql(
                                f"CREATE INDEX docs_fts ON docs(body) USING FTS WITH(config={config})"
                            )
                            elapsed = time.perf_counter_ns() - start
                            check = build_db.execute_sql(
                                f"SELECT COUNT(*) AS hits FROM FTS_SEARCH('docs','body','{query}','{config}')"
                            )
                        finally:
                            build_db.close()
                else:
                    db.close()
                    start = time.perf_counter_ns()
                    db = Database.open(persistent_path)
                    elapsed = time.perf_counter_ns() - start
                    check = db.execute_sql(
                        f"SELECT COUNT(*) AS hits FROM FTS_SEARCH('docs','body','{query}','{config}')"
                    )
                if not validate_rows(check, "count", n):
                    raise ValueError("persistent index count mismatch")
                result = {"elapsed_ns": elapsed, "valid": True}
            else:
                limit = request.get("limit", 2)
                sql = (
                    f"SELECT COUNT(*) AS hits FROM FTS_SEARCH('docs','body','{query}','{config}')"
                    if request["kind"] == "count"
                    else f"SELECT id, document FROM FTS_SEARCH('docs','body','{query}','{config}') ORDER BY rank DESC, id ASC LIMIT {limit}"
                )
                start = time.perf_counter_ns()
                rows = list(db.execute_sql(sql))
                elapsed = time.perf_counter_ns() - start
                n = request["rows"]
                valid = validate_rows(rows, request["kind"], n, limit)
                if request["kind"] == "rank":
                    valid = valid and all(
                        row["document"] == (winner if row["id"] == n + 1 else ordinary)
                        for row in rows
                    )
                if not valid:
                    raise ValueError("result oracle mismatch")
                result = {"elapsed_ns": elapsed, "valid": True}
            print(json.dumps({"ok": result}), flush=True)
        except Exception as exc:
            # Diagnostics remain on the private process boundary, outside result JSON.
            print(type(exc).__name__ + ": " + str(exc), file=sys.stderr, flush=True)
            print(json.dumps({"error": type(exc).__name__}), flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--worker", action="store_true")
    for arm in ("left", "right"):
        p.add_argument("--" + arm + "-python")
        p.add_argument("--" + arm + "-version")
        p.add_argument("--" + arm + "-native-sha256")
        p.add_argument("--" + arm + "-plugin", type=Path)
        p.add_argument("--" + arm + "-plugin-sha256")
        p.add_argument("--" + arm + "-dictionary", type=Path)
    p.add_argument("--config", choices=["simple", "japanese"], default="simple")
    p.add_argument("--rows", type=int, nargs="+", default=[1000, 100000])
    p.add_argument("--rounds", type=int, default=30)
    p.add_argument("--warmups", type=int, default=3)
    p.add_argument("--persistent-phases", action="store_true")
    p.add_argument("--limits", type=int, nargs="+", default=[2], choices=(2, 10))
    p.add_argument("--seed", type=int, default=922)
    p.add_argument("--output", type=Path)
    a = p.parse_args()
    if a.worker:
        worker()
        return
    if not all(
        (
            a.left_python,
            a.right_python,
            a.left_version,
            a.right_version,
            a.left_native_sha256,
            a.right_native_sha256,
            a.output,
        )
    ):
        p.error("both preinstalled Python environments, versions and output required")
    arms = ("left", "right")
    environments = {arm: os.environ.copy() for arm in arms}
    plugin_hashes = {}
    for arm in arms:
        plugin = getattr(a, arm + "_plugin")
        dictionary = getattr(a, arm + "_dictionary")
        digest = getattr(a, arm + "_plugin_sha256")
        if plugin is not None:
            environments[arm]["ALOPEX_FTS_PLUGIN_PATHS"] = str(plugin.resolve())
            environments[arm]["ALOPEX_FTS_IPADIC_DIR"] = str(
                plugin.resolve().parent / "ipadic"
            )
        if dictionary is not None:
            environments[arm]["ALOPEX_FTS_IPADIC_DIR"] = str(dictionary.resolve())
        if a.config == "japanese" and not (digest and plugin):
            p.error(arm + " Japanese plugin and expected digest required")
        plugin_hashes[arm] = digest if a.config == "japanese" else None
    if (
        min(a.rows) < 2
        or a.rounds < 1
        or a.warmups < 0
        or len(set(a.rows)) != len(a.rows)
        or len(set(a.limits)) != len(a.limits)
    ):
        p.error("invalid sample configuration")
    processes = {}

    def ask(arm, request):
        proc = processes[arm]
        proc.stdin.write(json.dumps(request) + "\n")
        proc.stdin.flush()
        reply = json.loads(proc.stdout.readline())
        if "error" in reply:
            raise RuntimeError(arm + " worker rejected request: " + reply["error"])
        return reply["ok"]

    directory = tempfile.TemporaryDirectory(prefix="fts-pair-")
    records = []
    artifacts = {}

    def initialize(n, persistent):
        for arm in processes:
            identity = ask(
                arm,
                {
                    "op": "init",
                    "rows": n,
                    "config": a.config,
                    "database": (
                        str(Path(directory.name) / f"{arm}-{n}") if persistent else None
                    ),
                    "native_sha256": getattr(a, arm + "_native_sha256"),
                    "plugin_sha256": plugin_hashes[arm],
                },
            )
            if arm in artifacts and identity != artifacts[arm]:
                raise ValueError(arm + " artifact changed between cases")
            artifacts[arm] = identity
            if identity["version"] != getattr(a, arm + "_version"):
                raise ValueError(arm + " version mismatch")

    try:
        for arm in ("left", "right"):
            processes[arm] = subprocess.Popen(
                [
                    getattr(a, arm + "_python"),
                    "-I",
                    str(Path(__file__).resolve()),
                    "--worker",
                ],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
                env=environments[arm],
            )
        rng = random.Random(a.seed)
        extra_order = random.Random(a.seed + 1)
        for n in a.rows:
            initialize(n, persistent=False)
            jobs = [
                ("query", "count", None),
                *(("query", "rank", limit) for limit in a.limits),
            ]
            if a.persistent_phases:
                jobs.extend(
                    [
                        ("build", "index_build", None),
                        ("reopen", "database_reopen", None),
                    ]
                )
            for op, kind, limit in jobs:
                if op == "build":
                    initialize(n, persistent=True)
                request = {"op": op, "rows": n, "kind": kind, "limit": limit}
                for _ in range(a.warmups):
                    for arm in processes:
                        ask(arm, request)
                pairs = []
                # Preserve the original COUNT and LIMIT 2 pairs at every size.
                order_rng = (
                    rng
                    if kind == "count" or (kind == "rank" and limit == 2)
                    else extra_order
                )
                first = order_rng.choice(("left", "right"))
                for i in range(a.rounds):
                    order = [first, "right" if first == "left" else "left"]
                    if i % 2:
                        order.reverse()
                    pair = {arm: ask(arm, request)["elapsed_ns"] for arm in order}
                    pair["order"] = order
                    pairs.append(pair)
                ratios = [x["right"] / x["left"] for x in pairs]
                interval = ratio_interval(ratios, a.seed)
                records.append(
                    {
                        "rows": n,
                        "kind": kind,
                        "storage": "memory" if op == "query" else "disk",
                        "limit": limit,
                        "pairs": pairs,
                        "left_ns": summary([x["left"] for x in pairs]),
                        "right_ns": summary([x["right"] for x in pairs]),
                        "right_over_left": summary(ratios),
                        "paired_median_ratio_bootstrap_95pct": interval,
                        "right_latency_direction": ratio_direction(
                            interval, len(pairs)
                        ),
                        "operations_per_second_from_median_latency": {
                            arm: 1e9 / statistics.median(pair[arm] for pair in pairs)
                            for arm in arms
                        },
                    }
                )
        a.output.write_text(
            json.dumps(
                {
                    "schema_version": 1,
                    "scope": a.config
                    + (
                        " FTS Python operation wall time"
                        if a.persistent_phases
                        else " FTS Python execute_sql fully consumed"
                    ),
                    "persistent_phases": a.persistent_phases,
                    "ratio_definition": "right_elapsed_ns / left_elapsed_ns within each paired round",
                    "interval_method": "percentile bootstrap of paired ratios; median statistic; 2000 resamples",
                    "throughput_definition": "one operation per median elapsed second, one outstanding operation",
                    "artifacts": artifacts,
                    "seed": a.seed,
                    "warmups": a.warmups,
                    "rounds": a.rounds,
                    "records": records,
                },
                indent=2,
            )
            + "\n"
        )
    finally:
        for proc in processes.values():
            proc.terminate()
        for proc in processes.values():
            proc.wait(timeout=10)
        directory.cleanup()


if __name__ == "__main__":
    main()
