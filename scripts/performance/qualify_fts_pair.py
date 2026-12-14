"""Compare published v0.8.17 distributions with a source-bound #892 candidate.

Use the candidate's passing distribution-qualification receipt and independently
pinned receipt digest. Both analyzers use the same sizes, SQL and paired order.
Correctness is checked before timing. Run once per primary target. COUNT and
LIMIT 2 retain the initial query contract. LIMIT 10 tests the longer prefix in
the late-winner acceptance case. Index construction uses a fresh unindexed fixture each round, and
reopen times the open call with the OS cache left intact. An operation rate
is the reciprocal of median latency at one outstanding operation. The
bootstrap interval describes the paired ratio; no speed target is imposed.
"""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/release"))
from distribution_preflight import imported_native, sha, verify

BASELINE_SOURCE = "62e890258a775a33f1e7d1fb823a6ac621938a88"
# Wheel hashes from PyPI's 0.8.17 release JSON and plugin hashes from the
# corresponding v0.8.17 GitHub release asset digests.
PUBLISHED = {
    "aarch64-apple-darwin": (
        "b9aa794dfce364204f9507745ac6ce14623b054d5626118adc62b1d3250a8471",
        "f4331bf8ba7ed5cb423e417df43d289de404b085d453bb402d4dbe95a31bbcef",
        "libalopex_fts_japanese.dylib",
    ),
    "x86_64-unknown-linux-gnu": (
        "eab45809637ec95a066b5b81886463689a195e9cbbbcf549fe46ac1a30c4aa35",
        "4e436b1966e43d09e0d1471fa4f7c6f5baf8c9e009a700c9284e7aa380ba8084",
        "libalopex_fts_japanese.so",
    ),
    "x86_64-pc-windows-msvc": (
        "3d05186ecfe2e5562a45b1603f47872aba51841e82faf518652287655501f7a4",
        "cc0f89e33d1a47da50dd6210730efae25cf63936a76f3b4c4892e1d78801b393",
        "alopex_fts_japanese.dll",
    ),
}


def candidate_identity(receipt_path, expected_hash, target, source):
    if sha(receipt_path) != expected_hash:
        raise ValueError("candidate receipt digest mismatch")
    receipt = json.loads(receipt_path.read_text())
    expected_stages = ["create", "reopen", "rebuild", "reopen"]
    if not (
        re.fullmatch("[a-f0-9]{40}", source)
        and receipt["source_sha"] == source
        and source != BASELINE_SOURCE
        and receipt["issue"] == 892
        and receipt["platform_target"] == target
        and receipt["outcome"] == "pass"
        and [s["stage"] for s in receipt["stages"]] == expected_stages
        and all(
            s["outcome"] == "pass"
            and s["corpus_cases"] == 16
            and s["rank_rows"] == 100001
            for s in receipt["stages"]
        )
    ):
        raise ValueError("candidate distribution qualification mismatch")
    return receipt


def extract_bundle(path, expected, name, destination):
    if sha(path) != expected:
        raise ValueError("analyzer bundle digest mismatch")
    with tarfile.open(path) as archive:
        archive.extractall(destination, filter="data")
    return destination / name


def compare(args):
    receipt = candidate_identity(
        args.candidate_receipt, args.receipt_sha256, args.target, args.candidate_source
    )
    wheel_digest, bundle_digest, module = PUBLISHED[args.target]
    specs = {
        "left": (
            args.baseline_python,
            args.baseline_wheel,
            args.baseline_bundle,
            "0.8.17",
            wheel_digest,
            bundle_digest,
        ),
        "right": (
            args.candidate_python,
            args.candidate_wheel,
            args.candidate_bundle,
            receipt["version"],
            receipt["identity"]["wheel_sha256"],
            receipt["bundle_sha256"],
        ),
    }
    corpus = ROOT / "plugins/tests/japanese_corpus.py"
    driver = ROOT / "scripts/performance/fts_paired_baseline.py"
    results, identities = {}, {}
    with tempfile.TemporaryDirectory(prefix="fts-distributions-") as scratch:
        base = Path(scratch)
        common = [
            sys.executable,
            "-I",
            str(driver),
            "--limits",
            "2",
            "10",
            "--persistent-phases",
        ]
        if args.rehearsal:
            common.extend(["--rows", "1000", "--rounds", "4", "--warmups", "1"])
        for arm, (
            python,
            wheel,
            bundle,
            version,
            wheel_hash,
            bundle_hash,
        ) in specs.items():
            native = verify(wheel, wheel_hash, imported_native(python), version)
            if arm == "right" and native != receipt["identity"]:
                raise ValueError("installed candidate differs from qualified wheel")
            plugin = extract_bundle(bundle, bundle_hash, module, base / arm)
            env = dict(
                os.environ,
                ALOPEX_FTS_PLUGIN_PATHS=str(plugin),
                ALOPEX_FTS_IPADIC_DIR=str(plugin.parent / "ipadic"),
            )
            subprocess.run([str(python), "-I", str(corpus)], env=env, check=True)
            identities[arm] = dict(
                version=version,
                wheel_sha256=wheel_hash,
                bundle_sha256=bundle_hash,
                source=BASELINE_SOURCE if arm == "left" else args.candidate_source,
            )
            common.extend(
                [
                    "--" + arm + "-python",
                    str(python),
                    "--" + arm + "-version",
                    version,
                    "--" + arm + "-native-sha256",
                    native["native_sha256"],
                    "--" + arm + "-plugin",
                    str(plugin),
                    "--" + arm + "-plugin-sha256",
                    sha(plugin),
                ]
            )
        for config in ("simple", "japanese"):
            output = base / (config + ".json")
            subprocess.run(
                [*common, "--config", config, "--output", str(output)], check=True
            )
            results[config] = json.loads(output.read_text())
    report = dict(
        schema_version=1,
        sampling_scope="rehearsal" if args.rehearsal else "full",
        target=args.target,
        distributions=identities,
        candidate_receipt_sha256=args.receipt_sha256,
        correctness=dict(
            corpus_sha256=sha(corpus),
            arms=["left", "right"],
            before_and_after_index=True,
            japanese_corpus_cases=16,
            outcome="pass",
        ),
        measurements=results,
    )
    with args.output.open("x") as output:
        json.dump(report, output, allow_nan=False, indent=2)
        output.write("\n")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for arm in ("baseline", "candidate"):
        for asset in ("python", "wheel", "bundle"):
            cli.add_argument("--" + arm + "-" + asset, required=True, type=Path)
    cli.add_argument(
        "--rehearsal",
        action="store_true",
        help="Use 1,001 hits, one warmup and four paired rounds for protocol verification.",
    )
    cli.add_argument("--target", choices=PUBLISHED, required=True)
    cli.add_argument("--candidate-source", required=True)
    cli.add_argument("--candidate-receipt", required=True, type=Path)
    cli.add_argument("--receipt-sha256", required=True)
    cli.add_argument("--output", required=True, type=Path)
    args = cli.parse_args()
    if args.output.exists():
        cli.error("output already exists")
    compare(args)
