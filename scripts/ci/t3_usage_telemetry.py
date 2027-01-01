"""Read T3 Code's accumulated local usage data without requiring a `t3 usage` CLI.

T3 Code stores scanned turn-level usage in `<t3-home>/userdata/usage-scan-cache-v*.json`
and LiteLLM model pricing in `<t3-home>/userdata/usage-model-rates.json`.
Costs are API-equivalent estimates computed per token type (input, output, cache read,
cache write). Models without known unit rates are excluded from the USD total and
reported as `unpriced_ratio` rather than failing the whole measurement as unavailable.
No prompts, session text, or local filesystem paths are emitted in output records.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import re


CACHE_PATTERN = re.compile(r"^usage-scan-cache-v(\d+)\.json$")
PROVIDER_PREFIXES = ("openai/", "anthropic/", "google/", "xai/", "meta/", "x-ai/")


def locate_t3_userdata(explicit: str | Path | None = None) -> Path:
    if explicit:
        return Path(explicit)
    env_home = os.environ.get("T3CODE_HOME")
    if env_home:
        candidate = Path(env_home)
        return candidate / "userdata" if (candidate / "userdata").is_dir() else candidate
    return Path.home() / ".t3" / "userdata"


def find_usage_scan_cache(userdata_dir: Path) -> Path | None:
    if not userdata_dir.is_dir():
        return None
    matches: list[tuple[int, Path]] = []
    for entry in userdata_dir.iterdir():
        match = CACHE_PATTERN.match(entry.name)
        if match and entry.is_file():
            matches.append((int(match.group(1)), entry))
    if not matches:
        return None
    matches.sort(key=lambda item: item[0], reverse=True)
    return matches[0][1]


def _valid_rate(value: object) -> bool:
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def load_model_rates(userdata_dir: Path, custom_rates_path: str | Path | None = None) -> tuple[dict[str, dict], str | None]:
    rates: dict[str, dict] = {}
    pricing_updated_at: str | None = None
    rates_file = userdata_dir / "usage-model-rates.json"
    if rates_file.is_file():
        raw = json.loads(rates_file.read_text(encoding="utf-8"))
        fetched_ms = raw.get("fetchedAtMs")
        if type(fetched_ms) in (int, float) and math.isfinite(fetched_ms):
            pricing_updated_at = datetime.fromtimestamp(fetched_ms / 1000, tz=timezone.utc).isoformat().replace("+00:00", "Z")
        document = raw.get("document")
        if isinstance(document, dict):
            rates.update(document)
    if custom_rates_path:
        custom = json.loads(Path(custom_rates_path).read_text(encoding="utf-8"))
        if isinstance(custom, dict):
            for model_id, entry in custom.items():
                if not isinstance(entry, dict):
                    continue
                converted: dict[str, float] = {}
                mapping = (
                    ("input_per_1m", "input_cost_per_token"),
                    ("output_per_1m", "output_cost_per_token"),
                    ("cache_read_per_1m", "cache_read_input_token_cost"),
                    ("cache_write_per_1m", "cache_creation_input_token_cost"),
                )
                for src, dst in mapping:
                    if src in entry and _valid_rate(entry[src]):
                        converted[dst] = float(entry[src]) / 1_000_000.0
                    elif dst in entry and _valid_rate(entry[dst]):
                        converted[dst] = float(entry[dst])
                if "input_cost_per_token" in converted and "output_cost_per_token" in converted:
                    rates[str(model_id)] = converted
    return rates, pricing_updated_at


def lookup_rate(rates: dict[str, dict], model_name: str | None) -> dict | None:
    if not model_name or not isinstance(model_name, str):
        return None
    entry = rates.get(model_name)
    if not entry:
        for prefix in PROVIDER_PREFIXES:
            if prefix + model_name in rates:
                entry = rates[prefix + model_name]
                break
    if not entry:
        suffix = "/" + model_name
        for key, value in rates.items():
            if key.endswith(suffix):
                entry = value
                break
    if not isinstance(entry, dict):
        return None
    if not (_valid_rate(entry.get("input_cost_per_token")) and _valid_rate(entry.get("output_cost_per_token"))):
        return None
    return entry


def _parse_iso_ms(value: str | None) -> int | None:
    if not value or not isinstance(value, str):
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            return None
        return int(dt.timestamp() * 1000)
    except ValueError:
        return None


def _scan_codex_jsonl_tail(file_path: Path, after_ts_ms: int, session_id: str | None, seen_keys: set[str]) -> list[dict]:
    """Read turns appended to a Codex rollout JSONL after the scan cache snapshot."""
    turns: list[dict] = []
    current_model: str | None = None
    cumulative_seen: set[str] = set()
    inferred_session = session_id
    if not inferred_session:
        match = re.search(r"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})", file_path.name, re.I)
        if match:
            inferred_session = match.group(1)
    try:
        with file_path.open(encoding="utf-8", errors="replace") as handle:
            for line in handle:
                if "turn_context" not in line and "token_count" not in line:
                    continue
                try:
                    obj = json.loads(line)
                except ValueError:
                    continue
                kind = obj.get("type")
                payload = obj.get("payload") or {}
                if kind == "turn_context" and isinstance(payload.get("model"), str):
                    current_model = payload["model"]
                elif kind == "event_msg" and payload.get("type") == "token_count":
                    ts_ms = _parse_iso_ms(obj.get("timestamp"))
                    if ts_ms is None:
                        continue
                    info = payload.get("info") or {}
                    cumulative = info.get("total_token_usage")
                    # A provider may repeat its last token_count on status events.
                    # The cumulative counter identifies those repeats even if their
                    # event timestamp changes. It is inspected only, never emitted.
                    if isinstance(cumulative, dict):
                        counter = json.dumps(cumulative, sort_keys=True)
                        if counter in cumulative_seen:
                            continue
                        cumulative_seen.add(counter)
                    if ts_ms <= after_ts_ms:
                        continue
                    last = info.get("last_token_usage")
                    if not isinstance(last, dict):
                        continue
                    raw_input = int(last.get("input_tokens") or 0)
                    cache_read = int(last.get("cached_input_tokens") or 0)
                    cache_write = int(last.get("cache_write_input_tokens") or 0)
                    output = int(last.get("output_tokens") or 0)
                    reasoning = int(last.get("reasoning_output_tokens") or 0)
                    non_cached_input = max(0, raw_input - cache_read)
                    dedup_key = f"codex:{inferred_session}:{ts_ms}:{non_cached_input}:{cache_read}:{output}"
                    if dedup_key in seen_keys:
                        continue
                    seen_keys.add(dedup_key)
                    turns.append({
                        "ts_ms": ts_ms,
                        "provider": "codex",
                        "model": current_model,
                        "session_id": inferred_session,
                        "input": non_cached_input,
                        "cache_read": cache_read,
                        "cache_write": cache_write,
                        "output": output,
                        "reasoning": reasoning,
                    })
    except OSError:
        return []
    return turns


def collect_t3_turns(userdata_dir: Path, include_live_logs: bool = True) -> list[dict]:
    cache_path = find_usage_scan_cache(userdata_dir)
    if not cache_path:
        return []
    cache = json.loads(cache_path.read_text(encoding="utf-8"))
    models = cache.get("models") if isinstance(cache.get("models"), list) else []
    sessions = cache.get("sessions") if isinstance(cache.get("sessions"), list) else []
    files = cache.get("files") if isinstance(cache.get("files"), dict) else {}
    turns: list[dict] = []
    seen_keys: set[str] = set()
    file_max_ts: dict[str, int] = {}

    for fpath, fdata in files.items():
        if not isinstance(fdata, dict):
            continue
        provider = str(fdata.get("p") or "unknown").lower()
        max_ts = 0
        file_session: str | None = None
        for rec in fdata.get("r") or []:
            if not isinstance(rec, list) or len(rec) < 8:
                continue
            ts_ms = rec[0]
            if type(ts_ms) not in (int, float) or not math.isfinite(ts_ms):
                continue
            ts_int = int(ts_ms)
            if ts_int > max_ts:
                max_ts = ts_int
            midx, sidx = rec[1], rec[2]
            model = models[midx] if isinstance(midx, int) and 0 <= midx < len(models) else None
            session_id = sessions[sidx] if isinstance(sidx, int) and 0 <= sidx < len(sessions) else None
            if session_id:
                file_session = session_id
            inp = max(0, int(rec[3] or 0))
            cr = max(0, int(rec[4] or 0))
            cw = max(0, int(rec[5] or 0))
            out = max(0, int(rec[6] or 0))
            reas = max(0, int(rec[7] or 0))
            dedup = str(rec[8]) if len(rec) > 8 and rec[8] else f"{provider}:{session_id}:{ts_int}:{inp}:{cr}:{out}"
            if dedup in seen_keys:
                continue
            seen_keys.add(dedup)
            turns.append({
                "ts_ms": ts_int,
                "provider": provider,
                "model": model,
                "session_id": session_id,
                "input": inp,
                "cache_read": cr,
                "cache_write": cw,
                "output": out,
                "reasoning": reas,
            })
        file_max_ts[fpath] = max_ts
        if include_live_logs and provider == "codex" and fpath.endswith(".jsonl"):
            path_obj = Path(fpath)
            cached_size = fdata.get("s")
            try:
                if path_obj.is_file() and (not isinstance(cached_size, int) or path_obj.stat().st_size > cached_size):
                    turns.extend(_scan_codex_jsonl_tail(path_obj, max_ts, file_session, seen_keys))
            except OSError:
                pass
    return turns


def summarize_turns(turns: list[dict], rates: dict[str, dict]) -> dict:
    priced_turns = 0
    unpriced_turns = 0
    priced_tokens = 0
    unpriced_tokens = 0
    work_tokens = 0
    total_usd = 0.0
    unpriced_models: set[str] = set()

    for turn in turns:
        inp = turn["input"]
        cr = turn["cache_read"]
        cw = turn["cache_write"]
        out = turn["output"]
        turn_total = inp + cr + cw + out
        work_tokens += inp + out
        rate = lookup_rate(rates, turn.get("model"))
        if rate is not None and ((cr > 0 and not _valid_rate(rate.get("cache_read_input_token_cost"))) or
                                 (cw > 0 and not _valid_rate(rate.get("cache_creation_input_token_cost")))):
            rate = None
        if rate is not None:
            in_r = float(rate["input_cost_per_token"])
            out_r = float(rate["output_cost_per_token"])
            cr_r = float(rate["cache_read_input_token_cost"]) if cr else 0.0
            cw_r = float(rate["cache_creation_input_token_cost"]) if cw else 0.0
            total_usd += inp * in_r + cr * cr_r + cw * cw_r + out * out_r
            priced_turns += 1
            priced_tokens += turn_total
        else:
            unpriced_turns += 1
            unpriced_tokens += turn_total
            if turn.get("model"):
                unpriced_models.add(str(turn["model"]))

    all_tokens = priced_tokens + unpriced_tokens
    unpriced_ratio = round(unpriced_tokens / all_tokens, 6) if all_tokens > 0 else 0.0
    result = {
        "tokens": work_tokens,
        "priced_tokens": priced_tokens,
        "unpriced_tokens": unpriced_tokens,
        "unpriced_ratio": unpriced_ratio,
        "priced_turns": priced_turns,
        "unpriced_turns": unpriced_turns,
        "unpriced_models": sorted(unpriced_models),
        "cost_basis": "api_estimate",
    }
    if priced_turns > 0:
        result["cost"] = round(total_usd, 4)
        result["currency"] = "USD"
    return result


def export_scoped_usage(
    userdata_dir: Path,
    work_id: str,
    attempt_id: str,
    agent_id: str,
    session_id: str | None = None,
    provider: str | None = None,
    started_at: str | None = None,
    ended_at: str | None = None,
    custom_rates_path: str | Path | None = None,
    include_live_logs: bool = True,
) -> dict:
    """Scope T3 turns to an explicit session; a provider cannot identify a worker."""
    if not session_id:
        raise ValueError("An explicit --session-id is required; provider-only attribution is ambiguous")
    if any(not isinstance(value, str) or not value.strip() for value in (work_id, attempt_id, agent_id)):
        raise ValueError("Explicit work, attempt and agent identities are required")
    start_ms = _parse_iso_ms(started_at) if started_at else None
    end_ms = _parse_iso_ms(ended_at) if ended_at else None
    if (started_at and start_ms is None) or (ended_at and end_ms is None):
        raise ValueError("Timestamps must be timezone-aware ISO-8601 strings")
    if start_ms is not None and end_ms is not None and end_ms <= start_ms:
        raise ValueError("ended_at must follow started_at")
    turns = collect_t3_turns(userdata_dir, include_live_logs=include_live_logs)
    filtered = []
    for turn in turns:
        if session_id and turn.get("session_id") != session_id:
            continue
        if provider and turn.get("provider") != provider.lower():
            continue
        if start_ms is not None and turn["ts_ms"] < start_ms:
            continue
        if end_ms is not None and turn["ts_ms"] >= end_ms:
            continue
        filtered.append(turn)
    rates, _ = load_model_rates(userdata_dir, custom_rates_path)
    summary = summarize_turns(filtered, rates)
    record = {"work_id": work_id, "attempt_id": attempt_id, "agent_id": agent_id}
    if filtered:
        record.update(summary)
    return record


def main() -> int:
    parser = argparse.ArgumentParser(description="Extract attempt-scoped API-estimate usage from T3 userdata.")
    parser.add_argument("--t3-userdata-dir", type=Path, default=None)
    parser.add_argument("--custom-rates", type=Path, default=None)
    parser.add_argument("--work-id", required=True)
    parser.add_argument("--attempt-id", required=True)
    parser.add_argument("--agent-id", required=True)
    parser.add_argument("--session-id", default=None)
    parser.add_argument("--provider", default=None)
    parser.add_argument("--started-at", default=None)
    parser.add_argument("--ended-at", default=None)
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args()
    userdata_dir = locate_t3_userdata(args.t3_userdata_dir)
    record = export_scoped_usage(
        userdata_dir=userdata_dir,
        work_id=args.work_id,
        attempt_id=args.attempt_id,
        agent_id=args.agent_id,
        session_id=args.session_id,
        provider=args.provider,
        started_at=args.started_at,
        ended_at=args.ended_at,
        custom_rates_path=args.custom_rates,
    )
    rendered = json.dumps(record, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    if args.output:
        args.output.write_text(rendered, encoding="utf-8")
    else:
        print(rendered, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

