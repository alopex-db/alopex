#!/usr/bin/env python3
"""Inventory historical transaction trials; never confer release qualification."""
import argparse
import json
import math
import re
import statistics
from pathlib import Path

QUERIES = ("SELECT id FROM items ORDER BY vector_distance(e, [0,0], 'l2') LIMIT 1",
           "SELECT id FROM items ORDER BY vector_distance(e, [0,0], 'l2') LIMIT 1 WITH (enable_hnsw = true)")
METRICS = ('begin_ns', 'query_ns', 'rollback_ns', 'auto_total_ns')


def load(directory):
    groups, rejected = {}, []
    for path in sorted(Path(directory).rglob('*.jsonl')):
        try:
            rows = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
            header = rows[0]
            if header.get('event') != 'ready' or 'mode' not in header or 'seed' in path.name:
                continue
            key = tuple(header[k] for k in ('rows', 'indexes', 'mode', 'operation', 'query'))
            if any(type(v) is not int or v < 0 for v in key[:2]):
                raise ValueError('invalid_case')
            # The historical transaction runner uses these finite case labels.
            if key[2] not in ('auto', 'ro', 'rw') or key[3] not in ('noop', 'query') or key[4] not in QUERIES:
                raise ValueError('invalid_case')
            terminal = [r for r in rows if r.get('event') in ('done', 'complete', 'finished', 'verified')]
            if not terminal:
                raise ValueError('missing_terminal')
            if any(r.get('all_rows_unchanged') is not True for r in terminal if r.get('event') == 'complete'):
                raise ValueError('row_validation_failed')
            pending = []
            for phase in ('first', 'warm'):
                samples = [r for r in rows if r.get('event') == 'sample' and
                           r.get('first_after_open') is (phase == 'first')]
                for metric in METRICS:
                    values = [r[metric] for r in samples if r.get(metric) is not None]
                    if any(type(v) not in (int, float) or not math.isfinite(v) or v < 0 for v in values):
                        raise ValueError('invalid_timing')
                    if values:
                        pending.append(((*key, phase, metric), statistics.median(values)))
            if not pending:
                raise ValueError('missing_samples')
            for group, value in pending:
                groups.setdefault(group, []).append(value)
        except (ValueError, KeyError, IndexError, TypeError) as exc:
            reason = str(exc)
            if reason not in ('invalid_case', 'missing_terminal', 'row_validation_failed', 'invalid_timing', 'missing_samples'):
                reason = 'malformed_record'
            rejected.append({'path': str(path), 'reason': reason})
    return groups, rejected


def inventory(before, after, before_source, after_source):
    for source in (before_source, after_source):
        if not re.fullmatch('[0-9a-f]{40}', source):
            raise ValueError('source must be a full commit SHA')
    b, br = load(before)
    a, ar = load(after)
    rows = []
    for key in sorted(b.keys() | a.keys()):
        item = {'case': key, 'before_n': len(b.get(key, [])), 'after_n': len(a.get(key, []))}
        for name, data in (('before', b), ('after', a)):
            if key in data:
                median = statistics.median(data[key])
                item[name + '_median_ns'] = median
                item[name + '_mad_ns'] = statistics.median(abs(v - median) for v in data[key])
        item['input_status'] = ('missing_arm' if not item['before_n'] or not item['after_n'] else
                                'insufficient_repetitions' if min(item['before_n'], item['after_n']) < 3 else
                                'unpaired_historical_trials')
        rows.append(item)
    public = {'before_source': before_source, 'after_source': after_source, 'rows': rows,
              'rejected_before': len(br), 'rejected_after': len(ar),
              'qualification': 'not_qualified_historical_unpaired'}
    return public, {'before': br, 'after': ar}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('before', 'after', 'before-source', 'after-source', 'public-output'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--debug-output')
    args = parser.parse_args()
    public_path = Path(args.public_output)
    if args.debug_output and public_path.resolve() == Path(args.debug_output).resolve():
        parser.error('public and debug outputs must differ')
    if not Path(args.before).is_dir() or not Path(args.after).is_dir():
        parser.error('both input directories must exist')
    public, debug = inventory(args.before, args.after, args.before_source, args.after_source)
    public_path.write_text(json.dumps(public, indent=2, allow_nan=False) + '\n')
    if args.debug_output:
        Path(args.debug_output).write_text(json.dumps(debug, indent=2) + '\n')


if __name__ == '__main__':
    main()
