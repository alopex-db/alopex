import json
import tempfile
import unittest
from pathlib import Path

from measure_work import attach_usage
from prepare_work_body import merge_measurement, prepare
from t3_usage_telemetry import (
    collect_t3_turns,
    export_scoped_usage,
    find_usage_scan_cache,
    load_model_rates,
    summarize_turns,
)
from work_evidence import extract


class T3UsageTelemetryTests(unittest.TestCase):
    def _write_fixture(self, directory: Path):
        rates = {
            "fetchedAtMs": 1797938907309,
            "document": {
                "gpt-6-luna": {
                    "input_cost_per_token": 1e-7,
                    "output_cost_per_token": 5e-7,
                    "cache_read_input_token_cost": 1e-8,
                    "cache_creation_input_token_cost": 1.25e-7,
                }
            },
        }
        (directory / "usage-model-rates.json").write_text(json.dumps(rates), encoding="utf-8")
        cache = {
            "version": 17,
            "models": ["gpt-6-luna", "unknown-model", "grok-build"],
            "sessions": ["sess-1", "sess-2", "sess-grok"],
            "files": {
                "codex-file-1.jsonl": {
                    "p": "codex",
                    "s": 100,
                    "r": [
                        [1797818720000, 0, 0, 1000000, 2000000, 0, 100000, 0, "k1", None, 0, None],
                        [1797818730000, 1, 0, 500000, 500000, 0, 0, 0, "k2", None, 0, None],
                        [1797818740000, 0, 1, 999999, 0, 0, 0, 0, "k3", None, 0, None],
                    ],
                },
                "grok-file.jsonl": {
                    "p": "grok",
                    "s": 100,
                    "r": [[1797818750000, 2, 2, 900, 0, 0, 100, 0, "grok-k1", None, 0, None]],
                },
            },
        }
        (directory / "usage-scan-cache-v17.json").write_text(json.dumps(cache), encoding="utf-8")

    def test_api_estimate_excludes_unpriced_and_reports_ratio(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_fixture(root)
            self.assertEqual(find_usage_scan_cache(root).name, "usage-scan-cache-v17.json")
            usage = export_scoped_usage(
                userdata_dir=root,
                work_id="work-1",
                attempt_id="attempt-1",
                agent_id="explicit-agent",
                session_id="sess-1",
                include_live_logs=False,
            )
            # Priced turn: 1M*1e-7 + 2M*1e-8 + 0.1M*5e-7 = 0.10 + 0.02 + 0.05 = 0.17 USD
            self.assertAlmostEqual(usage["cost"], 0.17, places=4)
            self.assertEqual(usage["currency"], "USD")
            self.assertEqual(usage["cost_basis"], "api_estimate")
            # Priced tokens = 3.1M, unpriced tokens = 1.0M => ratio = 1/4.1
            self.assertAlmostEqual(usage["unpriced_ratio"], 1_000_000 / 4_100_000, places=5)
            self.assertEqual(usage["priced_turns"], 1)
            self.assertEqual(usage["unpriced_turns"], 1)
            self.assertEqual(usage["unpriced_models"], ["unknown-model"])
            self.assertEqual(usage["tokens"], 1_600_000)

    def test_work_token_total_excludes_cache_but_cost_includes_it(self):
        turn = {
            "input": 200,
            "cache_read": 800,
            "cache_write": 100,
            "output": 50,
            "model": "gpt-6-luna",
        }
        rates = {
            "gpt-6-luna": {
                "input_cost_per_token": 1.0,
                "output_cost_per_token": 4.0,
                "cache_read_input_token_cost": 2.0,
                "cache_creation_input_token_cost": 3.0,
            }
        }

        summary = summarize_turns([turn], rates)

        self.assertEqual(summary["tokens"], 250)
        self.assertEqual(summary["priced_tokens"], 1150)
        self.assertEqual(summary["unpriced_tokens"], 0)
        self.assertEqual(summary["cost"], 2300.0)

    def test_custom_rates_price_unknown_model(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_fixture(root)
            custom = root / "custom.json"
            custom.write_text(json.dumps({
                "unknown-model": {"input_per_1m": 2.0, "output_per_1m": 4.0, "cache_read_per_1m": 0.2}
            }), encoding="utf-8")
            usage = export_scoped_usage(
                userdata_dir=root,
                work_id="work-1",
                attempt_id="attempt-1",
                agent_id="explicit-agent",
                session_id="sess-1",
                custom_rates_path=custom,
                include_live_logs=False,
            )
            # Added 0.5M * 2e-6 + 0.5M * 2e-7 = 1.0 + 0.1 = 1.10 => total 1.27
            self.assertAlmostEqual(usage["cost"], 1.27, places=4)
            self.assertEqual(usage["unpriced_ratio"], 0.0)
            self.assertEqual(usage["unpriced_turns"], 0)

    def test_provider_filter_keeps_grok_separate_and_agent_identity_explicit(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_fixture(root)
            usage = export_scoped_usage(
                userdata_dir=root,
                work_id="work-grok",
                attempt_id="attempt-grok",
                agent_id="explicit-agent",
                session_id="sess-grok",
                provider="grok",
                include_live_logs=False,
            )
            self.assertEqual(usage["tokens"], 1000)
            self.assertEqual(usage["unpriced_turns"], 1)
            self.assertEqual(usage["work_id"], "work-grok")
            self.assertEqual(usage["attempt_id"], "attempt-grok")
            self.assertEqual(usage["agent_id"], "explicit-agent")
            self.assertNotIn("provider", usage)

    def test_provider_cannot_replace_explicit_session_identity(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_fixture(root)
            with self.assertRaisesRegex(ValueError, "explicit --session-id"):
                export_scoped_usage(
                    userdata_dir=root,
                    work_id="work-1",
                    attempt_id="attempt-1",
                    agent_id="explicit-agent",
                    provider="grok",
                    include_live_logs=False,
                )

    def test_live_codex_rollout_tail_subtracts_cached_input(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rollout = root / "rollout-2026-12-23-11111111-2222-3333-4444-555555555555.jsonl"
            rollout.write_text("\n".join([
                json.dumps({"type": "turn_context", "payload": {"model": "gpt-6-luna"}}),
                json.dumps({
                    "type": "event_msg",
                    "timestamp": "2026-12-23T12:00:00Z",
                    "payload": {
                        "type": "token_count",
                        "info": {
                            "last_token_usage": {
                                "input_tokens": 1000,
                                "cached_input_tokens": 800,
                                "cache_write_input_tokens": 0,
                                "output_tokens": 50,
                                "reasoning_output_tokens": 10,
                            }
                        },
                    },
                }),
            ]) + "\n", encoding="utf-8")
            cache = {
                "version": 17,
                "models": ["gpt-6-luna"],
                "sessions": ["11111111-2222-3333-4444-555555555555"],
                "files": {str(rollout): {"p": "codex", "s": 10, "r": []}},
            }
            (root / "usage-scan-cache-v17.json").write_text(json.dumps(cache), encoding="utf-8")
            turns = collect_t3_turns(root, include_live_logs=True)
            self.assertEqual(len(turns), 1)
            self.assertEqual(turns[0]["input"], 200)
            self.assertEqual(turns[0]["cache_read"], 800)
            self.assertEqual(turns[0]["output"], 50)

    def test_roundtrip_into_pr_work_evidence_body(self):
        record = {
            "work_id": "w1",
            "attempt_id": "a1",
            "agent_id": "explicit-agent",
            "kind": "fix",
            "difficulty": "medium",
            "risk": "low",
            "started_at": "2026-12-24T00:00:00Z",
            "ended_at": "2026-12-24T00:02:00Z",
            "acceptance_conditions": ["CI passes"],
            "acceptance_result": "pending",
            "interventions": [],
        }
        usage = {
            "work_id": "w1",
            "attempt_id": "a1",
            "agent_id": "explicit-agent",
            "tokens": 5000,
            "cost": 0.1234,
            "currency": "USD",
            "cost_basis": "api_estimate",
            "unpriced_ratio": 0.1,
            "unpriced_tokens": 500,
            "priced_turns": 4,
            "unpriced_turns": 1,
        }
        measured = {"work_id": "w1", "attempt_id": "a1", "agent_id": "explicit-agent",
                    "commit_shas": ["abcdef1234567"]}
        attach_usage(measured, usage)
        merged = merge_measurement(record, measured)
        parsed = extract(prepare("PR body", merged), 1091, "abcdef1234567")
        self.assertEqual(parsed["cost_basis"], "api_estimate")
        self.assertAlmostEqual(parsed["unpriced_ratio"], 0.1)
        self.assertEqual(parsed["elapsed_seconds"], 120.0)
        self.assertEqual(parsed["commit_shas"], ["abcdef1234567"])


if __name__ == "__main__":
    unittest.main()

