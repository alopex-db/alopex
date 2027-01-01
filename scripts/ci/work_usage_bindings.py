"""Export public work measurements from explicit, private T3 session bindings.

A binding identifies a repository, PR, full commit SHAs, work/attempt/agent and
an exclusive session time window. The output deliberately excludes session IDs,
providers, prompts and local paths. Re-running replaces a snapshot, never adds
the same measurements again. Validate every binding before publishing anything.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re

from t3_usage_telemetry import (
    _parse_iso_ms, _scan_codex_jsonl_tail, collect_t3_turns,
    load_model_rates, locate_t3_userdata, summarize_turns,
)


IDENTITY = ("work_id", "attempt_id", "agent_id")
PUBLIC_BINDING = (*IDENTITY, "repository", "pr", "commit_shas", "started_at", "ended_at")
REPOSITORY = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
SHA = re.compile(r"[0-9a-f]{40}")


def validate_bindings(document, repository):
    if not REPOSITORY.fullmatch(repository):
        raise ValueError("Invalid repository")
    if not isinstance(document, dict) or document.get("schema") != "flow-work-bindings-v1":
        raise ValueError("Expected flow-work-bindings-v1")
    if document.get("repository") != repository:
        raise ValueError("Foreign repository")
    bindings = document.get("bindings")
    if not isinstance(bindings, list):
        raise ValueError("Bindings must be an array")
    identities, intervals = set(), {}
    for row in bindings:
        if not isinstance(row, dict):
            raise ValueError("Invalid binding")
        for field in (*IDENTITY, "session_id", "provider"):
            if not isinstance(row.get(field), str) or not row[field].strip():
                raise ValueError("Missing explicit " + field)
        if row.get("repository") != repository:
            raise ValueError("Foreign repository")
        if type(row.get("pr")) is not int or row["pr"] <= 0:
            raise ValueError("A positive PR number is required")
        shas = row.get("commit_shas")
        if (not isinstance(shas, list) or not shas or
                any(not isinstance(sha, str) or not SHA.fullmatch(sha) for sha in shas) or
                len(set(shas)) != len(shas)):
            raise ValueError("Unique full commit SHAs are required")
        key = tuple(row[field] for field in IDENTITY)
        if key in identities:
            raise ValueError("Duplicate work attempt binding")
        identities.add(key)
        start, end = _parse_iso_ms(row.get("started_at")), _parse_iso_ms(row.get("ended_at"))
        if start is None or end is None or end <= start:
            raise ValueError("An increasing timezone-aware time window is required")
        stream = (row["provider"].lower(), row["session_id"])
        for earlier_start, earlier_end in intervals.get(stream, []):
            if start < earlier_end and end > earlier_start:
                raise ValueError("Overlapping session windows cannot be allocated to attempts")
        intervals.setdefault(stream, []).append((start, end))
        if row.get("session_log") is not None:
            if row["provider"].lower() != "codex" or not isinstance(row["session_log"], str):
                raise ValueError("Direct logs require an explicit Codex session")
    return bindings


def _verified_session_log(path, session_id):
    """The caller's private binding must match the log's own session identity."""
    with path.open(encoding="utf-8") as handle:
        metadata = json.loads(handle.readline())
    if (metadata.get("type") != "session_meta" or
            (metadata.get("payload") or {}).get("id") != session_id):
        raise ValueError("Session log identity mismatch")


def export_bindings(document, repository, userdata_dir, custom_rates_path=None):
    bindings = validate_bindings(document, repository)
    turns = collect_t3_turns(userdata_dir, include_live_logs=True)
    # New sessions may not exist in the T3 scanner's snapshot yet. Only explicitly
    # bound logs can supplement it, after checking their own metadata identity.
    scanned = set()
    for row in bindings:
        if not row.get("session_log"):
            continue
        key = (row["provider"].lower(), row["session_id"])
        if key in scanned:
            continue
        path = Path(row["session_log"])
        _verified_session_log(path, row["session_id"])
        maximum = max((t["ts_ms"] for t in turns
                       if (t["provider"], t["session_id"]) == key), default=0)
        turns.extend(_scan_codex_jsonl_tail(path, maximum, row["session_id"], set()))
        scanned.add(key)
    rates, pricing_at = load_model_rates(userdata_dir, custom_rates_path)
    records = []
    for row in bindings:
        start, end = _parse_iso_ms(row["started_at"]), _parse_iso_ms(row["ended_at"])
        selected = [turn for turn in turns
                    if turn["session_id"] == row["session_id"] and
                    turn["provider"] == row["provider"].lower() and
                    start <= turn["ts_ms"] < end]
        record = {field: row[field] for field in PUBLIC_BINDING}
        record["elapsed_seconds"] = (end - start) / 1000
        if selected:
            summary = summarize_turns(selected, rates)
            record.update({k: v for k, v in summary.items() if k != "unpriced_models"})
            record["usage_source"] = "t3_session"
        records.append(record)
    result = {"schema": "flow-work-usage-v1", "repository": repository,
              "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
              "records": records}
    if pricing_at:
        result["pricing_updated_at"] = pricing_at
    return result


def write_snapshot(output, snapshot):
    """Keep the prior good snapshot if validation, scanning or serialization fails."""
    rendered = json.dumps(snapshot, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_name(output.name + ".tmp")
    temporary.write_text(rendered, encoding="utf-8")
    temporary.replace(output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bindings", type=Path, required=True, help="Private explicit binding manifest")
    parser.add_argument("--repository", required=True, help="Expected owner/repository")
    parser.add_argument("--t3-userdata-dir", type=Path)
    parser.add_argument("--custom-rates", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        document = json.loads(args.bindings.read_text(encoding="utf-8-sig"))
        snapshot = export_bindings(document, args.repository,
                                   locate_t3_userdata(args.t3_userdata_dir), args.custom_rates)
        write_snapshot(args.output, snapshot)
    except (OSError, ValueError, TypeError, KeyError):
        # Filesystem paths, source content and exception messages stay private.
        parser.exit(2, "Work usage export rejected; prior snapshot preserved.\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

