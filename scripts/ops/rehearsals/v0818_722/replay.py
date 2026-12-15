#!/usr/bin/env python3
"""Replay ten pinned local merges using the conflict decisions in this directory."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile


def git(repo, *args, env=None, input_bytes=None, ok=(0,)):
    process = subprocess.run(
        ["git", "-C", str(repo), *args], env=env, input=input_bytes, capture_output=True
    )
    if process.returncode not in ok:
        raise RuntimeError(process.stderr.decode() or process.stdout.decode())
    return process.stdout


def baseline(repo, parent, incoming, env):
    output = git(repo, "merge-tree", "--write-tree", "--name-only", "-z", parent, incoming,
                 ok=(0, 1)).split(b"\0")
    tree = output[0].decode()
    conflicts = []
    for name in output[1:]:
        if not name:
            break
        conflicts.append(os.fsdecode(name))
    git(repo, "read-tree", tree, env=env)
    for name in conflicts:
        original = git(repo, "ls-tree", "-z", parent, "--", name)
        if original:
            meta, _ = original.rstrip(b"\0").split(b"\t", 1)
            mode, _, oid = meta.decode().split()
            git(repo, "update-index", "--add", "--cacheinfo", mode, oid, name, env=env)
        else:
            git(repo, "update-index", "--force-remove", "--", name, env=env)
    return sorted(conflicts), git(repo, "write-tree", env=env).decode().strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repository", type=Path)
    args = parser.parse_args()
    os.environ["GIT_NO_LAZY_FETCH"] = "1"
    os.environ["GIT_ALLOW_PROTOCOL"] = ""
    folder = Path(__file__).resolve().parent
    recipe = json.loads((folder / "pins.json").read_text())
    parent = recipe["candidate"]
    with tempfile.TemporaryDirectory() as temp:
        env = dict(os.environ, GIT_INDEX_FILE=str(Path(temp) / "index"))
        for step in recipe["steps"]:
            actual, base_tree = baseline(args.repository, parent, step["head"], env)
            if actual != step["conflicts"] or base_tree != step["baseline"]:
                raise RuntimeError(f"#{step['pr']}: merge inputs or conflicts changed")
            if step["patch"]:
                payload = (folder / step["patch"]).read_bytes()
                if hashlib.sha256(payload).hexdigest() != step["sha256"]:
                    raise RuntimeError(f"#{step['pr']}: resolution patch digest mismatch")
                git(args.repository, "apply", "--cached", "--binary", "--whitespace=nowarn",
                    "-", input_bytes=payload, env=env)
            tree = git(args.repository, "write-tree", env=env).decode().strip()
            if tree != step["tree"]:
                raise RuntimeError(f"#{step['pr']}: unexpected result tree {tree}")
            print(f"#{step['pr']} conflicts={len(actual)} tree={tree}", flush=True)
            # Synthetic ancestry for the next merge. No ref or worktree is modified.
            identity = dict(env, GIT_AUTHOR_NAME="Rehearsal", GIT_AUTHOR_EMAIL="rehearsal@example.invalid",
                            GIT_COMMITTER_NAME="Rehearsal", GIT_COMMITTER_EMAIL="rehearsal@example.invalid",
                            GIT_AUTHOR_DATE="2000-01-01T00:00:00Z", GIT_COMMITTER_DATE="2000-01-01T00:00:00Z")
            parent = git(args.repository, "commit-tree", tree, "-p", parent, "-p", step["head"],
                         "-m", f"Replay #{step['pr']}", env=identity).decode().strip()

        supplement = recipe["supplement"]
        if tree != supplement["from_tree"]:
            raise RuntimeError("supplement requires the exact direct-ten tree")
        payload = (folder / supplement["patch"]).read_bytes()
        if hashlib.sha256(payload).hexdigest() != supplement["sha256"]:
            raise RuntimeError("supplement digest mismatch")
        git(args.repository, "read-tree", tree, env=env)
        git(args.repository, "apply", "--cached", "--binary", "--whitespace=nowarn",
            "-", input_bytes=payload, env=env)
        result = git(args.repository, "write-tree", env=env).decode().strip()
        if result != supplement["to_tree"]:
            raise RuntimeError(f"unexpected supplemented tree {result}")
        print(f"verified full composition tree={result}")


if __name__ == "__main__":
    main()
