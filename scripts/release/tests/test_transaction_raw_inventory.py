import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from inventory_transaction_raw import inventory, QUERIES


class TransactionRawInventory(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.before = Path(self.temp.name) / 'before'
        self.after = Path(self.temp.name) / 'after'
        self.before.mkdir()
        self.after.mkdir()

    def trial(self, root, name, value=10, terminal=True):
        rows = [{'event': 'ready', 'rows': 100, 'indexes': 0, 'mode': 'rw',
                 'operation': 'query', 'query': QUERIES[0]},
                {'event': 'sample', 'first_after_open': True, 'begin_ns': value}]
        if terminal:
            rows.append({'event': 'complete', 'all_rows_unchanged': True})
        (root / name).write_text('\n'.join(json.dumps(r) for r in rows))

    def result(self):
        return inventory(self.before, self.after, 'a' * 40, 'b' * 40)

    def test_single_trial_cannot_qualify(self):
        self.trial(self.before, 'one.jsonl')
        self.trial(self.after, 'one.jsonl', 5)
        public, _ = self.result()
        self.assertEqual(public['rows'][0]['input_status'], 'insufficient_repetitions')
        self.assertEqual(public['qualification'], 'not_qualified_historical_unpaired')

    def test_repeated_unpaired_trials_still_cannot_qualify(self):
        for root in (self.before, self.after):
            for i, value in enumerate((10, 20, 30)):
                self.trial(root, f'{i}.jsonl', value)
        public, _ = self.result()
        row = public['rows'][0]
        self.assertEqual(row['before_median_ns'], 20)
        self.assertEqual(row['before_mad_ns'], 10)
        self.assertEqual(row['input_status'], 'unpaired_historical_trials')

    def test_missing_arm_and_private_sentinel(self):
        self.trial(self.before, 'good.jsonl')
        self.trial(self.after, 'PRIVATE_SENTINEL.jsonl', terminal=False)
        public, debug = self.result()
        self.assertEqual(public['rows'][0]['input_status'], 'missing_arm')
        self.assertNotIn('PRIVATE_SENTINEL', json.dumps(public))
        self.assertIn('PRIVATE_SENTINEL', json.dumps(debug))

    def test_nonfinite_timing_rejected(self):
        self.trial(self.before, 'nan.jsonl', float('nan'))
        public, debug = self.result()
        self.assertEqual(public['rows'], [])
        self.assertEqual(debug['before'][0]['reason'], 'invalid_timing')

    def test_failed_row_validation_rejected(self):
        self.trial(self.before, 'bad.jsonl')
        p = self.before / 'bad.jsonl'
        p.write_text(p.read_text().replace('true', 'false'))
        self.assertEqual(self.result()[0]['rejected_before'], 1)

    def test_unknown_query_cannot_leak_to_public_output(self):
        self.trial(self.before, 'case.jsonl')
        p = self.before / 'case.jsonl'
        p.write_text(p.read_text().replace(QUERIES[0], 'PRIVATE_QUERY_SENTINEL'))
        public, debug = self.result()
        self.assertNotIn('PRIVATE_QUERY_SENTINEL', json.dumps(public))
        self.assertEqual(debug['before'][0]['reason'], 'invalid_case')
