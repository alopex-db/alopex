import argparse
import json
import os
import runpy
import socket
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

# Only these operation names can be copied from the worker to public CI logs.
OPERATIONS = {
    "open",
    "corpus",
    "rank",
    "populate",
    "index",
    "update",
    "rebuild",
    "close",
}


def worker(stage, path, corpus, marker):
    def operation(name):
        marker.write_text(name, encoding="ascii")

    # No Python network access; all product/plugin/dictionary inputs are local.
    def deny(*a, **k):
        raise RuntimeError("network disabled")

    socket.create_connection = deny
    socket.socket.connect = deny
    from alopex import Database

    cases = runpy.run_path(str(corpus))["CASES"]
    operation("open")
    db = Database.open(path)

    def sql(q):
        return db.execute_sql(q)

    def quote(v):
        return v.replace("'", "''")

    def check():
        operation("corpus")
        for i, (_, q, positive, headline, negative) in enumerate(cases):
            got = sql(
                f"SELECT id, headline FROM FTS_SEARCH('c{i}','body','{quote(q)}','japanese') ORDER BY id"
            )
            assert got == [{"id": 1, "headline": headline}], (stage, i, got)
            # Hand-authored headline retains source text exactly, including UTF-8 spans.
            assert (
                headline.replace("<b>", "").replace("</b>", "").encode()
                == positive.encode()
            )
        operation("rank")
        rank = sql(
            "SELECT id, rank FROM FTS_SEARCH('ranked','body','交通','japanese') ORDER BY rank DESC, id ASC LIMIT 10"
        )
        assert len(rank) == 10 and rank[0] == {"id": 100001, "rank": 1.0}, rank[:1]

    if stage == "create":
        operation("populate")
        for i, (_, q, pos, head, neg) in enumerate(cases):
            sql(f"CREATE TABLE c{i}(id INTEGER PRIMARY KEY, body TEXT)")
            sql(f"INSERT INTO c{i} VALUES (1,'{quote(pos)}'),(2,'{quote(neg)}')")
        sql("CREATE TABLE ranked(id INTEGER PRIMARY KEY, body TEXT)")
        sql(
            "INSERT INTO ranked SELECT n, '東京都の交通政策' FROM GENERATE_SERIES(1,100000) AS g(n)"
        )
        sql("INSERT INTO ranked VALUES (100001,'交通')")
        check()
        operation("index")
        for i in range(len(cases)):
            sql(f"CREATE INDEX ix{i} ON c{i}(body) USING FTS WITH (config=japanese)")
        sql("CREATE INDEX ixrank ON ranked(body) USING FTS WITH (config=japanese)")
        check()
        operation("update")
        sql("UPDATE c0 SET body='東京都の天気' WHERE id=1")
        assert sql("SELECT id FROM FTS_SEARCH('c0','body','交通','japanese')") == []
        operation("update")
        sql("UPDATE c0 SET body='東京都の交通政策' WHERE id=1")
        check()
    elif stage == "reopen":
        check()
    elif stage == "rebuild":
        operation("rebuild")
        for i in range(len(cases)):
            sql(f"DROP INDEX ix{i}")
            sql(f"CREATE INDEX ix{i} ON c{i}(body) USING FTS WITH (config=japanese)")
        sql("DROP INDEX ixrank")
        sql("CREATE INDEX ixrank ON ranked(body) USING FTS WITH (config=japanese)")
        check()
        operation("update")
        sql("UPDATE c0 SET body='東京都の天気' WHERE id=1")
        assert sql("SELECT id FROM FTS_SEARCH('c0','body','交通','japanese')") == []
        operation("update")
        sql("UPDATE c0 SET body='東京都の交通政策' WHERE id=1")
        check()
    else:
        raise ValueError(stage)
    operation("close")
    db.close()
    print(
        json.dumps(
            {
                "stage": stage,
                "outcome": "pass",
                "corpus_cases": len(cases),
                "rank_rows": 100001,
            }
        )
    )


def report_failure(enabled, stage, marker, reason):
    if enabled:
        operation = marker.read_bytes() if marker.is_file() else b""
        safe_operation = next(
            (name for name in OPERATIONS if operation == name.encode("ascii")),
            "unknown",
        )
        print(f"stage={stage} operation={safe_operation} outcome={reason}", flush=True)


def main(args):
    from distribution_preflight import imported_native, sha, verify

    python = args.python.absolute()
    wheel = args.wheel.resolve()
    if args.show_progress:
        print("stage=identity outcome=started", flush=True)
    identity = verify(
        wheel, args.wheel_sha256, imported_native(python), version=args.version
    )
    bundle = args.bundle.resolve()
    assert sha(bundle) == args.bundle_sha256
    if args.show_progress:
        print("stage=identity outcome=pass", flush=True)
    stages = []
    with tempfile.TemporaryDirectory(prefix="892-local-") as tmp:
        base = Path(tmp)
        with tarfile.open(bundle) as tar:
            tar.extractall(base / "plugin", filter="data")
        module = (
            base
            / "plugin"
            / (
                {
                    "aarch64-apple-darwin": "libalopex_fts_japanese.dylib",
                    "x86_64-unknown-linux-gnu": "libalopex_fts_japanese.so",
                    "x86_64-pc-windows-msvc": "alopex_fts_japanese.dll",
                }[args.target]
            )
        )
        env = os.environ.copy()
        env.pop("ALOPEX_FTS_IPADIC_DIR", None)
        env.pop("PYTHONPATH", None)
        env["ALOPEX_FTS_PLUGIN_PATHS"] = str(module)
        for stage in ["create", "reopen", "rebuild", "reopen"]:
            marker = base / "worker-operation"
            marker.unlink(missing_ok=True)
            if args.show_progress:
                print(f"stage={stage} outcome=started", flush=True)
            try:
                result = subprocess.run(
                    [
                        str(python),
                        "-I",
                        str(Path(__file__).resolve()),
                        "--worker",
                        stage,
                        str(base / "database"),
                        str(args.corpus.resolve()),
                        str(marker),
                    ],
                    env=env,
                    check=False,
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=3600,
                )
            except subprocess.TimeoutExpired:
                report_failure(args.show_progress, stage, marker, "timeout")
                raise
            with args.debug_log.open("a", encoding="utf-8") as f:
                f.write(result.stdout + result.stderr)
            if result.returncode:
                report_failure(args.show_progress, stage, marker, "worker-failure")
                raise RuntimeError("stage failed: " + stage)
            stages.append(json.loads(result.stdout))
            if args.show_progress:
                print(f"stage={stage} outcome=pass", flush=True)
        if args.show_progress:
            print("stage=dictionary-control outcome=started", flush=True)
        probe = """from alopex import Database; db=Database.open_in_memory(); db.execute_sql("CREATE TABLE t(id INT PRIMARY KEY, body TEXT)"); db.execute_sql("INSERT INTO t VALUES (1,'交通')"); db.execute_sql("SELECT id FROM FTS_SEARCH('t','body','交通','japanese')")"""
        subprocess.run(
            [str(python), "-I", "-c", probe], env=env, check=True, capture_output=True
        )
        (base / "plugin" / "ipadic" / "dict.da").unlink()
        failed = subprocess.run(
            [str(python), "-I", "-c", probe], env=env, check=False, capture_output=True
        )
        if failed.returncode == 0:
            raise ValueError("missing dictionary accepted")
        if args.show_progress:
            print("stage=dictionary-control outcome=pass", flush=True)
            print("stage=cleanup outcome=started", flush=True)
    result = {
        "issue": 892,
        "version": args.version,
        "source_sha": args.source_sha,
        "platform_target": args.target,
        "identity": identity,
        "bundle_sha256": sha(bundle),
        "missing_dictionary_rejected": True,
        "stages": stages,
        "outcome": "pass",
    }
    args.public_result.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--worker":
        worker(sys.argv[2], sys.argv[3], Path(sys.argv[4]), Path(sys.argv[5]))
    else:
        p = argparse.ArgumentParser()
        p.add_argument("--show-progress", action="store_true")
        for name in ["python", "wheel", "bundle", "corpus"]:
            p.add_argument("--" + name, type=Path, required=True)
        for name in [
            "wheel-sha256",
            "bundle-sha256",
            "source-sha",
            "target",
            "version",
        ]:
            p.add_argument("--" + name, required=True)
        p.add_argument("--public-result", type=Path, required=True)
        p.add_argument("--debug-log", type=Path, required=True)
        args = p.parse_args()
        if args.public_result.absolute() == args.debug_log.absolute():
            raise ValueError("public/debug output collision")
        if len(args.source_sha) != 40 or any(
            c not in "0123456789abcdef" for c in args.source_sha
        ):
            raise ValueError("invalid source identity")
        main(args)
