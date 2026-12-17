"""Run and audit the fixed begin pair after same-job qualification and peer checks."""
import json
import os
from pathlib import Path
import time

from audit_native_begin import audit_cell, compare
from linux_begin_pair import execute_admitted_matrix, plan
from s04_same_job_capture import accepted_inputs
from hosted_test_env_qualification import ASSETS_DIGEST, Budget, PRODUCT
from common import atomic_json, digest, require


class CollectedFiles:
    def __init__(self, root):
        self.root = root.resolve(strict=True)
        self.members = set()

    def read(self, name):
        relative = Path(name).relative_to("results")
        path = (self.root / relative).resolve(strict=True)
        require(path.is_relative_to(self.root) and path.is_file() and path.stat().st_size <= 32_000_000, "IDENTITY")
        return path.read_bytes()

    def json(self, name):
        return json.loads(self.read(name))


def main():
    temp = Path(os.environ["RUNNER_TEMP"])
    profile, *_ = accepted_inputs(temp / "alopex-804-qualification")
    pair_path = temp / "alopex-684-pair.json"
    require(digest(pair_path) == "bf84f7f35d79a1ad8ee411ae7220f928f35ca0cca919114d2e0b65cd0c8b9f5c", "IDENTITY")
    pair = json.loads(pair_path.read_bytes())
    manifests = {"before": temp / "alopex-684-before/assets/assets.json",
                 "candidate": Path(profile["assets"])}
    budget = Budget(profile["storage"])
    budget.before("accept")
    rows = execute_admitted_matrix(pair, manifests, temp / "alopex-684-measure",
        candidate=PRODUCT, candidate_manifest_sha256=ASSETS_DIGEST, budget=budget,
        deadline=time.monotonic() + 3 * 3600)
    evidence = CollectedFiles(Path(profile["private_output"]))
    samples = {}
    for cell, row in zip(plan(), rows, strict=True):
        require(all(row[k] == v for k, v in cell.items()) and row["status"] == "passed", "IDENTITY")
        root = evidence.root / row["id"]
        require(not (root / "cleanup-errors.json").exists() and
                not (root / "collected/cleanup-errors.json").exists(), "CLEANUP")
        samples[row["rows"], row["indexes"], row["trial"], row["subject"]] = audit_cell(evidence, row, pair)
    comparisons = []
    for size in (0, 100, 1000):
        for indexes in (0, 1, 2):
            group = {(trial, arm): samples[size, indexes, trial, arm]
                     for trial in range(3) for arm in ("before", "candidate")}
            keys = set(group[0, "before"])
            require(keys and all(set(values) == keys for values in group.values()), "MEASUREMENT")
            for key in sorted(keys):
                mode, operation, state, metric = key
                result = compare(*[[group[trial, arm][key] for trial in range(3)]
                                   for arm in ("before", "candidate")], metric, size)
                comparisons.append(dict(rows=size, indexes=indexes, mode=mode, operation=operation,
                    state=state, metric=metric, ratio=result["ratio"], improved=result["improvement_proven"],
                    increased=result["increased"], exceeds_noise=abs(result["difference"]) > result["noise"]))
    atomic_json(temp / "alopex-684-public/summary.json", dict(source=PRODUCT, verified_cells=len(rows),
                pair_sha256=digest(pair_path), comparisons=comparisons))


if __name__ == "__main__":
    try:
        main()
    except Exception:
        raise SystemExit("BEGIN_MATRIX_OR_AUDIT_FAILED") from None
