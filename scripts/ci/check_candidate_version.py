"""Check the root workspace version against the destination branch in CI."""

import os
from pathlib import Path
import re
import tomllib


def check(branch, manifest):
    match = re.fullmatch(r"integration/v([0-9]+\.[0-9]+\.[0-9]+)-candidate", branch)
    if match is None:
        return
    with manifest.open("rb") as stream:
        actual = tomllib.load(stream)["workspace"]["package"]["version"]
    if actual != match[1]:
        raise ValueError(f"{branch} requires workspace version {match[1]}, found {actual!r}")


if __name__ == "__main__":
    branch = os.environ["GITHUB_BASE_REF"] if os.environ["GITHUB_EVENT_NAME"] == "pull_request" else os.environ["GITHUB_REF_NAME"]
    check(branch, Path("Cargo.toml"))
