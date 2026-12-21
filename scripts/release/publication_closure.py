"""Require closure evidence before a publisher acts."""
import os
import subprocess
from pathlib import Path


def require_closure(version=None):
    root = Path(os.environ["RELEASE_TRUSTED_CONTROLLER"])
    sha = os.environ["RELEASE_TARGET_SHA"]
    if version is None:
        version = os.environ["RELEASE_TARGET_VERSION"]
    managed = os.environ.get("GITHUB_ACTIONS") == "true" and "RELEASE_CLOSURE_RESULT" in os.environ
    gate = "frozen_closure.py" if managed else "live_gate.py"
    subprocess.run(
        ["python3", str(root / "scripts/release" / gate), "--version", version, "--sha", sha],
        check=True,
    )
