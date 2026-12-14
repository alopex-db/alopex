#!/usr/bin/env python3
"""Measure Python transaction phase costs using balanced pairs of fresh readers.

Supply independently verified source and wheel digests for each installed
wheel. Raw worker events and stderr stay in the private output directory. The
result JSON contains the case, execution order, trial medians and phase RSS.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
from statistics import median
import sys
import tempfile
from zipfile import ZipFile

from begin_acceptance import QUERY
from run_begin_acceptance import ROOT, guarded

ARMS = ("before", "after")
CASES = (
    ("ro", "noop"),
    ("rw", "noop"),
    ("ro", "query"),
    ("rw", "query"),
    ("auto", "query"),
)
WORKER = Path(__file__).with_name("begin_acceptance.py")


def trial(events, digest, rows, indexes, mode, operation):
    if [event["event"] for event in events] != ["ready", *(["sample"] * 6), "complete"]:
        raise ValueError("incomplete fresh reader")
    head, *samples, end = events
    query = QUERY if indexes else QUERY.replace(" WITH (enable_hnsw = true)", "")
    if (
        head["extension_sha256"],
        head["rows"],
        head["indexes"],
        head["mode"],
        head["operation"],
        head["query"],
    ) != (digest, rows, indexes, mode, operation, query):
        raise ValueError("reader identity or workload mismatch")
    if end["all_rows_unchanged"] is not True or head["initial_cache"]["entries"] != 0:
        raise ValueError("reader validation failed")
    metrics = ["auto_total_ns"] if mode == "auto" else ["begin_ns", "rollback_ns"]
    if mode != "auto" and operation == "query":
        metrics.append("query_ns")
    grouped = {"first": {}, "warm": {}}
    for i, sample in enumerate(samples):
        if sample["iteration"] != i or sample["first_after_open"] is not (i == 0):
            raise ValueError("unexpected sample order")
        phase = grouped["first" if i == 0 else "warm"]
        for metric in metrics:
            value = sample[metric]
            if type(value) is not int or value <= 0:
                raise ValueError("invalid timed interval")
            phase.setdefault(metric, []).append(value)
        if mode != "auto":
            delta = sample["after_begin"]["rss_bytes"] - sample["before"]["rss_bytes"]
            phase.setdefault("begin_retained_rss_bytes", []).append(delta)
    return {
        phase: {metric: median(values) for metric, values in data.items()}
        for phase, data in grouped.items()
    }


def comparisons(pairs, rows):
    result = {}
    for phase, metrics in pairs[0]["values"]["before"].items():
        result[phase] = {}
        for metric in metrics:
            centers = {}
            mads = {}
            observations = []
            for arm in ARMS:
                values = [pair["values"][arm][phase][metric] for pair in pairs]
                observations.extend(values)
                centers[arm] = median(values)
                mads[arm] = median(abs(value - centers[arm]) for value in values)
            before, after = centers["before"], centers["after"]
            noise = 3 * max(mads.values())
            decrease = before - after
            if metric.endswith("_ns"):
                if noise > 0.05 * before:
                    status = "pending_noise"
                elif after > 1.05 * before:
                    status = "regression"
                else:
                    status = "within_tolerance"
                improved = (
                    status == "within_tolerance"
                    and rows > 0
                    and decrease >= 0.10 * before
                    and decrease > noise
                )
            else:
                status = "retained_rss_only"
                improved = (
                    rows > 0
                    and before > 0
                    and min(observations) >= 0
                    and decrease > noise
                )
            result[phase][metric] = dict(
                median=centers,
                mad=mads,
                three_mad=noise,
                status=status,
                improvement_proven=improved,
            )
    return result


def subject(path, source, wheel_sha256):
    """Bind the installed extension to the independently pinned wheel archive."""
    if hashlib.sha256(path.read_bytes()).hexdigest() != wheel_sha256:
        raise ValueError("wheel digest mismatch")
    with ZipFile(path) as archive:
        extensions = [
            name
            for name in archive.namelist()
            if re.fullmatch(r"alopex/_alopex[^/]*\.so", name)
        ]
        if len(extensions) != 1:
            raise ValueError("expected one native extension in the wheel")
        extension_sha256 = hashlib.sha256(archive.read(extensions[0])).hexdigest()
    return dict(
        source=source, wheel_sha256=wheel_sha256, extension_sha256=extension_sha256
    )


def run(args):
    args.private_output.mkdir(mode=0o700, parents=True, exist_ok=False)
    initial_used = shutil.disk_usage(ROOT).used
    subjects = {
        arm: subject(
            getattr(args, arm + "_wheel"),
            getattr(args, arm + "_source"),
            getattr(args, arm + "_wheel_sha256"),
        )
        for arm in ARMS
    }

    def invoke(arm, path, name, action, rows, indexes, mode, operation):
        command = [
            getattr(args, arm + "_python"),
            "-I",
            str(WORKER),
            "--manual",
            "--action",
            action,
            "--path",
            str(path),
            "--rows",
            str(rows),
            "--indexes",
            str(indexes),
            "--mode",
            mode,
            "--operation",
            operation,
        ]
        result = guarded(
            command, args.private_output, name, 0, initial_used, allocated_limit=None
        )
        if result["failure"]:
            raise RuntimeError(f"{name} failed: {result['failure']}")
        return [
            json.loads(line)
            for line in (args.private_output / (name + ".jsonl"))
            .read_text()
            .splitlines()
        ]

    cases = []
    for rows in args.rows:
        for indexes in args.indexes:
            with tempfile.TemporaryDirectory(prefix="begin-pair-") as temporary:
                paths = {arm: Path(temporary) / arm / "db.alopex" for arm in ARMS}
                for arm, path in paths.items():
                    path.parent.mkdir()
                    events = invoke(
                        arm,
                        path,
                        f"{rows}-{indexes}-{arm}-seed",
                        "seed",
                        rows,
                        indexes,
                        "rw",
                        "noop",
                    )
                    if events != [
                        dict(
                            event="seeded",
                            rows=rows,
                            indexes=indexes,
                            all_rows_unchanged=True,
                            extension_sha256=subjects[arm]["extension_sha256"],
                        )
                    ]:
                        raise ValueError("seed verification failed")
                for mode, operation in CASES:
                    pairs = []
                    for repeat in range(args.trials):
                        order = ARMS if repeat % 2 == 0 else ARMS[::-1]
                        values = {}
                        for arm in order:
                            name = f"{rows}-{indexes}-{mode}-{operation}-{repeat}-{arm}"
                            events = invoke(
                                arm,
                                paths[arm],
                                name,
                                "probe",
                                rows,
                                indexes,
                                mode,
                                operation,
                            )
                            values[arm] = trial(
                                events,
                                subjects[arm]["extension_sha256"],
                                rows,
                                indexes,
                                mode,
                                operation,
                            )
                        pairs.append(dict(order=order, values=values))
                    cases.append(
                        dict(
                            rows=rows,
                            indexes=indexes,
                            mode=mode,
                            operation=operation,
                            pairs=pairs,
                            comparison=comparisons(pairs, rows),
                        )
                    )
    report = {
        "schema_version": 1,
        "subjects": subjects,
        "worker_sha256": hashlib.sha256(WORKER.read_bytes()).hexdigest(),
        "cases": cases,
    }
    with args.output.open("x", encoding="utf-8") as out:
        json.dump(report, out, allow_nan=False)
        out.write("\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arm in ARMS:
        parser.add_argument(f"--{arm}-python", required=True)
        parser.add_argument(f"--{arm}-source", required=True)
        parser.add_argument(f"--{arm}-wheel", type=Path, required=True)
        parser.add_argument(f"--{arm}-wheel-sha256", required=True)
    parser.add_argument(
        "--rows", type=int, nargs="+", choices=[0, 100, 1000], default=[0, 100, 1000]
    )
    parser.add_argument(
        "--indexes", type=int, nargs="+", choices=[0, 1, 2], default=[0, 1, 2]
    )
    parser.add_argument("--trials", type=int, default=4)
    parser.add_argument("--private-output", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if sys.platform != "darwin" or args.trials < 4 or args.trials % 2:
        parser.error("native macOS and at least four balanced paired trials required")
    for arm in ARMS:
        if not re.fullmatch(
            "[a-f0-9]{40}", getattr(args, arm + "_source")
        ) or not re.fullmatch("[a-f0-9]{64}", getattr(args, arm + "_wheel_sha256")):
            parser.error("full source and wheel digest required")
    if (
        args.output.exists()
        or len(set(args.rows)) != len(args.rows)
        or len(set(args.indexes)) != len(args.indexes)
    ):
        parser.error("fresh result path and unique fixture sizes required")
    os.umask(0o077)
    run(args)


if __name__ == "__main__":
    main()
