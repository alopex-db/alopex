"""Prepare and audit Linux #684 measurements for the qualified runtime.

Use `prepare` with the same Linux release-profile asset manifest format as
#804. Pin both source revisions and manifest hashes independently. Preparation
checks the release receipt, source tree, Cargo.lock and every staged cell.
`audit` replays a collected matrix against the prepared pair. Raw data and
machine details stay in the private evidence archive.
"""

import argparse
import copy
from email.parser import BytesParser
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import tomllib
import zipfile

OPS = Path(__file__).resolve().parent
REPO = OPS.parents[1]
sys.path.insert(0, str(OPS.parent / "test-env"))

from audit_native_begin import Evidence, audit
from common import atomic_json, contained, digest, read_json, verify_assets
from lifecycle import Run
from native_begin_matrix import execute_cell, plan, prepare_cell
from native_begin_supervisor import extension_digest, require

BASELINE = "b5ad28540edcd8aacb91ff0d2d3dae8f4fd873bf"
BASELINE_MANIFEST = "bac11edf712aeb7960c28b081b50b088223deb9f5a34ca1053945cd1d9a66b4e"
OPERATORS = {
    "measurement_controller": (
        "native_begin_supervisor.py",
        "7d0a3bef929c49ebbf332944f03279b0448fd5273aac782f9e25f725568c1248",
    ),
    "measurement_worker": (
        "native_begin_probe.py",
        "45d14dd41e46ca00133bb1cda0cd14b99853f403262e7894f1661569bed6bcbd",
    ),
}


def operators():
    result = {}
    for role, (name, expected) in OPERATORS.items():
        path = OPS / name
        require(digest(path) == expected, "measurement operator changed")
        result[role] = dict(path=path, sha256=expected)
    return result


def check_wheel_version(wheel, version):
    with zipfile.ZipFile(wheel) as archive:
        metadata = [item for item in archive.infolist() if item.filename.endswith(".dist-info/METADATA")]
        require(len(metadata) == 1 and metadata[0].file_size <= 1_048_576, "invalid wheel metadata")
        headers = BytesParser().parsebytes(archive.read(metadata[0]), headersonly=True)
    require(headers.get_all("Name") == ["alopex"] and headers.get_all("Version") == [version],
            "wheel distribution identity differs")


def identity(manifest_path, source, expected_digest):
    require(re.fullmatch("[0-9a-f]{40}", source), "exact source commit required")
    require(
        digest(manifest_path) == expected_digest, "product manifest digest mismatch"
    )
    manifest = verify_assets(manifest_path, "linux/amd64")
    require(manifest["source_commit"] == source, "product source mismatch")
    entries = {entry["role"]: entry for entry in manifest["files"]}
    require(
        set(entries) == {"server", "library", "wheel", "receipt", "harness"},
        "product roles differ",
    )
    receipt = read_json(contained(manifest_path.parent, entries["receipt"]["path"]))

    def git(*args):
        return subprocess.check_output(["git", "-C", str(REPO), *args])

    tree = git("rev-parse", source + "^{tree}").decode().strip()
    require(
        receipt["source"] == dict(commit=source, tree=tree, profile="release")
        and receipt["schema"] == "alopex.performance-build/v1",
        "release receipt differs",
    )
    lock = hashlib.sha256(git("show", source + ":Cargo.lock")).hexdigest()
    require(receipt["cargo_lock_sha256"] == lock, "source lockfile differs")
    version = tomllib.loads(git("show", source + ":Cargo.toml").decode())["workspace"]["package"]["version"]
    require(receipt.get("version") == version, "source package version differs")
    wheel = contained(manifest_path.parent, entries["wheel"]["path"])
    check_wheel_version(wheel, version)
    return dict(
        source_commit=source,
        source_tree=tree,
        assets_digest=expected_digest,
        extension_sha256=extension_digest(wheel),
        harness_sha256=entries["harness"]["sha256"],
        wheel_sha256=entries["wheel"]["sha256"],
    )


def prepare(manifests, candidate, pins):
    require(candidate != BASELINE, "candidate equals before source")
    require(
        pins["before"] == BASELINE_MANIFEST,
        "baseline build differs from historical comparison",
    )
    subjects = {
        arm: identity(manifests[arm], source, pins[arm])
        for arm, source in (("before", BASELINE), ("candidate", candidate))
    }
    require(
        subjects["before"]["harness_sha256"] == subjects["candidate"]["harness_sha256"],
        "different environment harnesses",
    )
    cells = []
    pinned_operators = operators()
    for cell in plan():
        with tempfile.TemporaryDirectory() as temporary:
            manifest, _ = prepare_cell(
                manifests[cell["subject"]],
                Path(temporary) / "input",
                cell,
                pinned_operators,
            )
            cells.append(dict(cell, assets_digest=digest(manifest)))
    return dict(schema="alopex.linux-begin-pair/v1", subjects=subjects, cells=cells)


def execute_admitted_cell(
    pair, ordinal, product_manifest, destination, profile, budget
):
    """Stage one cell inside the existing admitted #804 run and verify collection."""
    require(type(ordinal) is int and 0 <= ordinal < 54, "invalid cell ordinal")
    cell = plan()[ordinal]
    expected = pair["cells"][ordinal]
    require(
        all(expected[key] == value for key, value in cell.items()), "cell order differs"
    )
    require(
        profile["run_id"] == cell["id"]
        and Path(profile["assets"]) == destination / "assets.json",
        "admitted profile does not own this cell",
    )
    require(
        digest(product_manifest) == pair["subjects"][cell["subject"]]["assets_digest"],
        "product switched since preparation",
    )
    manifest, config = prepare_cell(product_manifest, destination, cell, operators())
    require(
        digest(manifest) == expected["assets_digest"],
        "staged bytes differ from preparation",
    )
    return execute_cell(profile, budget, config)


def selected_inputs(pair, manifests, candidate, candidate_manifest_sha256):
    require(candidate != BASELINE, "candidate equals before source")
    selections = {
        "before": (BASELINE, BASELINE_MANIFEST),
        "candidate": (candidate, candidate_manifest_sha256),
    }
    for arm, (source, manifest_sha256) in selections.items():
        require(
            pair["subjects"][arm] == identity(manifests[arm], source, manifest_sha256),
            "prepared pair differs from selected product",
        )


def cell_profile(qualified, cell, assets, deadline):
    # The outer job reserves cleanup time when choosing the matrix deadline.
    require(
        math.isfinite(deadline)
        and time.monotonic() + qualified["limits"]["run_seconds"] <= deadline,
        "insufficient matrix time for next cell",
    )
    profile = copy.deepcopy(qualified)
    profile.update(run_id=cell["id"], assets=str(assets))
    return profile


def execute_admitted_matrix(
    pair, manifests, private, *, candidate, candidate_manifest_sha256, budget, deadline
):
    """After live S04 admission, recheck this job's #804 proof and selected builds.

    This function grants no S04 admission. The measurement workflow owns the
    live checks, overall deadline, cleanup reserve and outer archive collection.
    """
    from s04_same_job_capture import accepted_inputs

    rows = []
    cells = plan()
    require(len(pair["cells"]) == len(cells), "incomplete prepared matrix")
    for expected, prepared in zip(cells, pair["cells"], strict=True):
        require(
            all(prepared.get(key) == value for key, value in expected.items()),
            "cell order differs",
        )
        require(
            isinstance(prepared.get("assets_digest"), str)
            and re.fullmatch(r"[0-9a-f]{64}", prepared["assets_digest"]),
            "invalid staged manifest digest",
        )
    require(os.environ.get("RUNNER_TEMP"), "selected runner is required")
    qualified, *_ = accepted_inputs(
        Path(os.environ["RUNNER_TEMP"]) / "alopex-804-qualification"
    )
    require(
        budget.config == qualified["storage"], "budget differs from qualified storage"
    )
    selected_inputs(pair, manifests, candidate, candidate_manifest_sha256)
    private.mkdir(mode=0o700, parents=True, exist_ok=False)
    for ordinal, cell in enumerate(cells):
        budget.before("accept")
        with tempfile.TemporaryDirectory(dir=private) as temporary:
            destination = Path(temporary) / "input"
            profile = cell_profile(
                qualified, cell, destination / "assets.json", deadline
            )
            result = execute_admitted_cell(
                pair, ordinal, manifests[cell["subject"]], destination, profile, budget
            )
            owned = Run(profile["private_output"], cell["id"]).load()
            require(owned.record["phase"] == "deleted", "cell cleanup incomplete")
            owned.verify_collection()
            rows.append(
                dict(cell, **result, assets_digest=digest(destination / "assets.json"))
            )
            atomic_json(private / "begin-progress.json", rows)
            print(f"BEGIN_CELLS_VERIFIED {len(rows)}/54", flush=True)
    atomic_json(private / "begin-results.json", rows)
    return rows


def replay(pair, export, archive):
    evidence = Evidence(archive)
    try:
        config = evidence.json("begin-plan.json")["configuration"]
        for arm, identity_fields in pair["subjects"].items():
            original = config["subjects"][arm]
            for key in (
                "source_commit",
                "source_tree",
                "assets_digest",
                "extension_sha256",
            ):
                require(
                    original[key] == identity_fields[key], "evidence subject mismatch"
                )
        results = evidence.json("begin-results.json")
        require(len(results) == len(pair["cells"]) == 54, "incomplete matrix")
        for row, cell in zip(results, pair["cells"]):
            require(
                all(row[key] == value for key, value in cell.items()),
                "staged evidence mismatch",
            )
    finally:
        evidence.close()
    return audit(export, archive, config)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    prep = commands.add_parser("prepare")
    prep.add_argument("--candidate-source", required=True)
    for arm in ("before", "candidate"):
        prep.add_argument("--" + arm + "-manifest", required=True, type=Path)
        prep.add_argument("--" + arm + "-sha256", required=True)
    assess = commands.add_parser("audit")
    assess.add_argument("--pair", required=True, type=Path)
    assess.add_argument("--pair-sha256", required=True)
    assess.add_argument("--archive", required=True, type=Path)
    assess.add_argument("--export", required=True, type=Path)
    for command in (prep, assess):
        command.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if args.action == "prepare":
        value = prepare(
            {"before": args.before_manifest, "candidate": args.candidate_manifest},
            args.candidate_source,
            {"before": args.before_sha256, "candidate": args.candidate_sha256},
        )
    else:
        require(digest(args.pair) == args.pair_sha256, "prepared input changed")
        value = replay(read_json(args.pair), args.export, args.archive)
    with args.output.open("x") as output:
        json.dump(value, output, indent=2, sort_keys=True, allow_nan=False)
        output.write("\n")


if __name__ == "__main__":
    main()
