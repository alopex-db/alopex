#!/usr/bin/env python3
"""Run a candidate stage with raw debug output and a separate public status."""
import argparse
import json
from pathlib import Path
import re
import subprocess
import sys

STAGES = {'parser-build', 'parser-stage', 'cli-build', 'wheel-build', 'qualification', 'seal'}
REASONS = {'source_sha_required', 'source_checkout_mismatch', 'intel_record_required',
           'parser_source_identity_mismatch', 'intel_record_already_present',
           'one_intel_record_required', 'build_source_changed', 'unexpected_product_source_change',
           'staged_parser_inputs_changed', 'one_wheel_required', 'qualification_identity_mismatch',
           'public_bundle_allowlist_mismatch', 'parser_asset_contract_failed',
           'input_io_failed', 'candidate_stage_failed', 'one_parser_archive_required',
           'parser_static_bytes_mismatch', 'candidate_primary_missing', 'candidate_primary_changed',
           'candidate_primary_targets_differ', 'candidate_primary_source_differs'}


def execute(source, stage, debug, public, command):
    if not re.fullmatch('[0-9a-f]{40}', source) or stage not in STAGES or not command:
        raise ValueError('invalid_diagnostic_identity')
    if public.resolve().is_relative_to(debug.parent.resolve()):
        raise ValueError('separate_public_status_required')
    debug.parent.mkdir(parents=True, exist_ok=True)
    with debug.open('xb') as output:
        try:
            result = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT)
            code = result.returncode
        except OSError:
            code = 127
    reason = 'passed' if code == 0 else 'command_failed'
    # Read only a bounded tail; copy no raw text, paths or environment fields.
    with debug.open('rb') as stream:
        stream.seek(max(0, debug.stat().st_size - 8192))
        tail = stream.read().decode('utf-8', errors='replace')
    if code:
        for line in tail.splitlines():
            if line.startswith(('INTEL_CANDIDATE_STAGE:', 'INTEL_CANDIDATE_SEAL:')):
                value = line.partition(':')[2]
                if value in REASONS:
                    reason = value
    record = {'schema': 'alopex.candidate-stage-status/v1', 'source': source,
              'stage': stage, 'outcome': 'passed' if code == 0 else 'failed',
              'reason': reason, 'exit_code': code}
    public.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps(record, sort_keys=True)
    with public.open('a') as stream:
        stream.write(line + '\n')
    print(line, flush=True)
    return code if code > 0 else 128 - code if code < 0 else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', required=True)
    parser.add_argument('--stage', choices=sorted(STAGES), required=True)
    parser.add_argument('--debug', type=Path, required=True)
    parser.add_argument('--public', type=Path, required=True)
    parser.add_argument('command', nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ['--'] else args.command
    raise SystemExit(execute(args.source, args.stage, args.debug, args.public, command))


if __name__ == '__main__':
    main()
