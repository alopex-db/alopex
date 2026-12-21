#!/usr/bin/env python3
"""Reject a process-labeled PR when its actual diff includes product inputs."""

import sys


def admissible(event, process_label, production):
    if event not in {"pull_request", "push", "workflow_dispatch"}:
        return False
    if process_label not in {"true", "false"} or production not in {"true", "false"}:
        return False
    return not (event == "pull_request" and process_label == "true" and production == "true")


if __name__ == "__main__":
    accepted = len(sys.argv) == 4 and admissible(*sys.argv[1:])
    if not accepted:
        print("development-process PR conflicts with changed product paths or scope is invalid", file=sys.stderr)
    sys.exit(0 if accepted else 1)
