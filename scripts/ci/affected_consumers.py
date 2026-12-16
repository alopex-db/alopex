#!/usr/bin/env python3
"""Run focused tests for changed workspace packages and their local consumers."""

import json
import subprocess
import sys


def affected(metadata, changed):
    packages = {item["name"]: item for item in metadata["packages"]
                if item["id"] in metadata["workspace_members"]}
    if not set(changed) <= set(packages):
        raise ValueError(f"package outside workspace: {sorted(set(changed) - set(packages))}")
    selected = set(changed)
    while True:
        expanded = selected | {
            name for name, package in packages.items()
            if any(dependency["name"] in selected and dependency.get("path")
                   for dependency in package["dependencies"])
        }
        if expanded == selected:
            return sorted(selected)
        selected = expanded


def main():
    try:
        changed = json.loads(sys.argv[1])
        if not isinstance(changed, list) or not changed or not all(isinstance(x, str) for x in changed):
            raise ValueError("expected a nonempty package list")
        metadata = json.loads(subprocess.check_output(
            ["cargo", "metadata", "--format-version", "1", "--no-deps"], text=True))
        for name in affected(metadata, changed):
            package = next(item for item in metadata["packages"] if item["name"] == name)
            command = ["cargo", "test", "-p", name]
            if "lane_ci" in package["features"]:
                command.extend(["--features", "lane_ci"])
            print("+", " ".join(command), flush=True)
            subprocess.run(command, check=True)
    except (IndexError, ValueError, subprocess.CalledProcessError) as error:
        print(f"affected consumer verification failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
