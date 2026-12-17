"""Verify #712 embedded comparison inputs before installing the Linux wheels.

Use 'before ASSETS_JSON' to verify the archived arm alone. Use 'pair
BEFORE_JSON CANDIDATE_JSON SOURCE MANIFEST_SHA256' to check both source-bound
arms. The historical wheel-only bundle supports embedded cases.
"""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

from linux_begin_pair import REPO, contained, digest, identity, read_json
from native_begin_supervisor import extension_digest, require

# Historical pins are recorded in wal_cost_next/exact-a415-wal-cost-input.private.json
# (products.before). The immutable manifest binds every payload and path.
BEFORE = "d995c550152e734ce821eb3de93180b533aad2f7"
MANIFEST = "bcaa0ce8af08a52e1d4858efd98f900fae67eaeffa715a33deb3ddc4ff6955c4"
NATIVE = "2c837432a658f0bd629de719a033b2190e2217000e3e5eb16b4fbaaca841ab08"


def before_identity(path):
    manifest = read_json(path)
    require(digest(path) == MANIFEST, "historical manifest digest differs")
    require(manifest["schema"] == "alopex.native-wheel-assets/v1"
            and manifest["platform"] == "linux/amd64"
            and manifest["source_commit"] == BEFORE, "historical manifest differs")
    entries = {}
    for item in manifest["files"]:
        payload = contained(path.parent, item["path"])
        require(payload.is_file() and payload.stat().st_size == item["size"]
                and digest(payload) == item["sha256"], "historical payload differs")
        entries[item["role"]] = payload
    receipt = read_json(entries["receipt"])
    tree = subprocess.check_output(["git", "-C", REPO, "rev-parse", BEFORE + "^{tree}"],
                                   text=True).strip()
    lock = subprocess.check_output(["git", "-C", REPO, "show", BEFORE + ":Cargo.lock"])
    require(receipt["schema"] == "alopex.performance-wheel-build/v1"
            and manifest["source_tree"] == tree
            and receipt["source"] == dict(commit=BEFORE, tree=tree, profile="release")
            and receipt["cargo_lock_sha256"] == hashlib.sha256(lock).hexdigest()
            and receipt["python_wheel_sha256"] == digest(entries["wheel"])
            and receipt["parser_sha256"] == digest(entries["library"])
            and extension_digest(entries["wheel"]) == NATIVE, "historical receipt differs")
    return dict(source_commit=BEFORE, source_tree=tree, assets_digest=MANIFEST,
                wheel_sha256=receipt["python_wheel_sha256"], extension_sha256=NATIVE)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    modes.add_parser("before").add_argument("before", type=Path)
    pair = modes.add_parser("pair")
    pair.add_argument("before", type=Path)
    pair.add_argument("candidate", type=Path)
    pair.add_argument("source")
    pair.add_argument("manifest_sha256")
    args = parser.parse_args()
    result = dict(before=before_identity(args.before), qualification="embedded-input-only")
    if args.mode == "pair":
        require(args.source != BEFORE, "candidate equals historical source")
        result["candidate"] = identity(args.candidate, args.source, args.manifest_sha256)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
