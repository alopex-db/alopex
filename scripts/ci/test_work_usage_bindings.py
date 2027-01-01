import copy
import json
from pathlib import Path
import tempfile
import unittest

from prepare_work_body import merge_usage_snapshot, prepare
from t3_usage_telemetry import export_scoped_usage, summarize_turns
from t3_usage_telemetry import _scan_codex_jsonl_tail
from work_evidence import extract
from work_usage_bindings import export_bindings, validate_bindings, write_snapshot


REPO = "alopex-db/alopex"
SHA = "a" * 40


def binding(**changes):
    return {"repository": REPO, "pr": 100, "commit_shas": [SHA],
            "work_id": "w1", "attempt_id": "a1", "agent_id": "explicit-agent",
            "provider": "codex", "session_id": "session-one",
            "started_at": "2027-01-01T00:00:00Z", "ended_at": "2027-01-01T00:01:00Z", **changes}


def manifest(*rows):
    return {"schema": "flow-work-bindings-v1", "repository": REPO, "bindings": list(rows)}


def cache(root):
    (root / "usage-model-rates.json").write_text(json.dumps({"document": {"model": {
        "input_cost_per_token": .000001, "output_cost_per_token": .000002,
        "cache_read_input_token_cost": .0000001}}}), encoding="utf-8")
    # Exactly on the first end boundary: belongs to the second attempt only.
    (root / "usage-scan-cache-v17.json").write_text(json.dumps({
        "models": ["model"], "sessions": ["session-one", "session-other"], "files": {
            "private-log": {"p": "codex", "r": [
                [1798761600000, 0, 0, 100, 500, 0, 10, 0, "turn-1"],
                [1798761660000, 0, 0, 200, 600, 0, 20, 0, "turn-2"],
                [1798761600000, 0, 1, 900, 500, 0, 10, 0, "unrelated"],
            ]},
            "duplicate-file": {"p": "codex", "r": [
                [1798761600000, 0, 0, 100, 500, 0, 10, 0, "turn-1"],
            ]},
        }}), encoding="utf-8")


class BindingTests(unittest.TestCase):
    def test_rejects_provider_only_and_bad_window(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(ValueError):
                export_scoped_usage(Path(directory), "w", "a", "explicit-agent",
                                    provider="codex", started_at="2027-01-01T00:00:00Z",
                                    ended_at="2027-01-01T00:01:00Z")
            with self.assertRaises(ValueError):
                export_scoped_usage(Path(directory), "w", "a", "explicit-agent", session_id="s",
                                    started_at="2027-01-02T00:00:00Z", ended_at="2027-01-01T00:00:00Z")

    def test_rejects_foreign_duplicate_overlapping_and_incomplete_bindings(self):
        cases = [manifest(binding(repository="other/repo")),
                 manifest(binding(), binding()),
                 manifest(binding(), binding(attempt_id="a2")),
                 manifest(binding(session_id="")), manifest(binding(commit_shas=["abcdef1"])),
                 manifest(binding(ended_at="2027-01-01T00:00:00Z")),
                 manifest(binding(pr=True))]
        for data in cases:
            with self.subTest(data=data), self.assertRaises(ValueError):
                validate_bindings(data, REPO)

    def test_exact_scope_adjacent_attempts_and_idempotent_snapshot(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cache(root)
            data = manifest(binding(), binding(attempt_id="a2", started_at="2027-01-01T00:01:00Z",
                                                ended_at="2027-01-01T00:02:00Z"))
            first = export_bindings(data, REPO, root)
            again = export_bindings(data, REPO, root)
            self.assertEqual(first["records"], again["records"])
            self.assertEqual([r["tokens"] for r in first["records"]], [110, 220])
            self.assertAlmostEqual(first["records"][0]["cost"], .0002, places=4)
            self.assertEqual(first["records"][0]["elapsed_seconds"], 60)
            public = json.dumps(first)
            self.assertNotIn("session-one", public)
            self.assertNotIn("private-log", public)
            self.assertNotIn('"provider"', public)
            output = root / "public.json"
            write_snapshot(output, first)
            write_snapshot(output, again)
            self.assertEqual(len(json.loads(output.read_text())["records"]), 2)
            previous = output.read_bytes()
            with self.assertRaises(ValueError):
                write_snapshot(output, {"bad": float("nan")})
            self.assertEqual(output.read_bytes(), previous)

    def test_unobserved_is_missing_not_zero(self):
        with tempfile.TemporaryDirectory() as directory:
            record = export_bindings(manifest(binding()), REPO, Path(directory))["records"][0]
            self.assertNotIn("tokens", record)
            self.assertNotIn("cost", record)
            self.assertEqual(record["elapsed_seconds"], 60)

    def test_missing_cache_price_is_unpriced_not_input_rate(self):
        turn = {"model": "m", "input": 100, "cache_read": 200, "cache_write": 0, "output": 10}
        result = summarize_turns([turn], {"m": {"input_cost_per_token": 1, "output_cost_per_token": 2}})
        self.assertEqual(result["unpriced_turns"], 1)
        self.assertEqual(result["unpriced_ratio"], 1)
        self.assertNotIn("cost", result)

    def test_new_session_log_is_verified_and_repeated_usage_is_not_added(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cache(root)
            path = root / "private-new-session.jsonl"
            usage = {"last_token_usage": {"input_tokens": 1000, "cached_input_tokens": 800,
                                          "output_tokens": 10},
                     "total_token_usage": {"input_tokens": 1000, "output_tokens": 10}}
            rows = [{"type": "session_meta", "payload": {"id": "new-session"}},
                    {"type": "turn_context", "payload": {"model": "model"}}]
            for second in (10, 11):
                rows.append({"type": "event_msg", "timestamp": f"2027-01-01T00:00:{second}Z",
                             "payload": {"type": "token_count", "info": usage}})
            path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
            bound = binding(session_id="new-session", session_log=str(path))
            result = export_bindings(manifest(bound), REPO, root)["records"][0]
            self.assertEqual(result["tokens"], 210)
            self.assertEqual(result["priced_turns"], 1)
            # A repeated notification after a cache watermark is not new usage.
            self.assertEqual(_scan_codex_jsonl_tail(path, 1798761610000, "new-session", set()), [])
            with self.assertRaises(ValueError):
                export_bindings(manifest({**bound, "session_id": "wrong"}), REPO, root)

    def test_snapshot_to_pr_body_requires_exact_identity_and_scope(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cache(root)
            snapshot = export_bindings(manifest(binding()), REPO, root)
            record = {k: v for k, v in binding().items() if k not in ("session_id", "provider")}
            record.update(kind="fix", difficulty="medium", risk="low", acceptance_result="pending",
                          acceptance_conditions=["joined measurement"])
            joined = merge_usage_snapshot(record, snapshot)
            result = extract(prepare("Example", joined), 100, SHA)
            self.assertEqual(result["tokens"], 110)
            self.assertEqual(result["repository"], REPO)
            self.assertEqual(result["usage_source"], "t3_session")
            changes = [{"pr": 101}, {"commit_shas": ["b" * 40]}, {"agent_id": "another"},
                       {"started_at": "2027-01-01T00:00:01Z"}, {"tokens": 900},
                       {"repository": "other/repo"}]
            for change in changes:
                with self.subTest(change=change), self.assertRaises(ValueError):
                    merge_usage_snapshot({**record, **change}, snapshot)
            duplicate = copy.deepcopy(snapshot)
            duplicate["records"].append(snapshot["records"][0])
            with self.assertRaises(ValueError):
                merge_usage_snapshot(record, duplicate)


if __name__ == "__main__":
    unittest.main()

