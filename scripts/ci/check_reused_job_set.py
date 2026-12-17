#!/usr/bin/env python3
"""Verify the exact ordinary or published-reuse job set for one workflow."""

import json
import os
import re
import sys

OWNERS = {
    "cli": ("cli-check", "functional-tests", "streaming-fallback-test", "signal-handling-test", "s3-compatibility-test"),
    "python": ("rust-check", "test", "polars-test", "server-e2e", "typecheck"),
    "compatibility": ("native", "wasm"),
}


def validate(needs, owner, source_sha, event='push', ref='refs/heads/main'):
    try:
        expected = OWNERS[owner]
        scoped = owner in {'compatibility', 'cli', 'python'}
        if set(needs) != ({"release-reuse", "domain-scope", *expected} if scoped else {"release-reuse", *expected}):
            return False
        domain_product = 'true'
        if scoped:
            scope = needs['domain-scope']
            if scope['result'] != 'success' or scope['outputs']['source_sha'] != source_sha:
                return False
            domain_product = scope['outputs']['product' if owner == 'compatibility' else 'native']
            if domain_product not in {'true', 'false'}:
                return False
        release = needs["release-reuse"]
        expected_release = "success"
        if release["result"] != expected_release:
            return False
        proof = release.get("outputs", {})
        if proof.get("reuse") not in {"true", "false"}:
            return False
        if proof.get("reuse") == "true":
            return (
                event == "push" and ref == "refs/heads/main" and proof["source_sha"] == source_sha
                and (owner != 'compatibility' or domain_product == 'false')
                and re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", proof["release_tag"]) is not None
                and re.fullmatch(r"[0-9a-f]{40}", proof["release_sha"]) is not None
                and re.fullmatch(r"[1-9][0-9]*", proof["qualification_run"]) is not None
                and re.fullmatch(r"run-[0-9]+-[0-9]+\.json", proof["report"]) is not None
                and all(needs[name]["result"] == "skipped" for name in expected)
            )
        if scoped and domain_product == 'false':
            return (event == 'push' and ref == 'refs/heads/main'
                    and all(needs[name]['result'] == 'skipped' for name in expected))
        return proof["reuse"] == "false" and all(
            needs[name]["result"] == "success" for name in expected
        )
    except (KeyError, TypeError):
        return False


def main():
    try:
        valid = validate(
            json.loads(os.environ["CI_NEEDS"]),
            os.environ["CI_OWNER"],
            os.environ["CI_SOURCE_SHA"],
            os.environ["CI_EVENT"],
            os.environ["CI_REF"],
        )
    except (KeyError, ValueError, TypeError):
        valid = False
    print("Workflow job set passed" if valid else "Workflow job set incomplete or invalid")
    return 0 if valid else 1


if __name__ == "__main__":
    sys.exit(main())
