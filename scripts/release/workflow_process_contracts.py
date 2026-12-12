#!/usr/bin/env python3
"""Static workflow process-contract verifier for Alopex release and measurement lanes.

Checks:
  - NO_PRE_PREFLIGHT_SERVICES: forbids GitHub Actions `services:` blocks in
    measurement/verification workflows (which pull/start containers before any
    in-job storage or security preflight runs).
  - PINNED_CONTAINER_IMAGE_DIGEST: requires `@sha256:<64-hex>` image digests
    for container images declared in measurement/verification workflows.
  - NO_PUBLIC_CMS_OR_RAW_STRESS_UPLOAD: forbids uploading `.cms` encrypted
    diagnostic bundles or unvalidated raw `target/stress-reports` /
    `target/stress-artifacts` directories through `actions/upload-artifact`.
  - NO_ADHOC_PRIVILEGE_RELAXATION: forbids `--privileged`,
    `seccomp=unconfined`, `apparmor=unconfined`, and broad `--cap-add`.
  - LONG_JOB_EARLY_STOP_REQUIRED: requires jobs with `timeout-minutes > 60` in
    measurement/verification workflows to reference an explicit budget,
    checkpoint, or early-stop control.
  - WINDOWS_PYTHON_BARE_BASH_FORBIDDEN: forbids Windows-capable jobs from
    passing bare `-- bash` to a Python wrapper (on GitHub-hosted Windows
    runners, Windows Python resolves `C:\\Windows\\System32\\bash.exe` (WSL)
    ahead of Git Bash).
  - PINNED_PIP_REQUIRES_SETUP_PYTHON: requires any job that installs pinned
    native Python wheels (`numpy==`, `pyarrow==`, `polars==`) via pip to pin
    Python explicitly with `actions/setup-python@` so runner OS Python upgrades
    cannot break release/verification jobs.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
import json
from pathlib import Path
import re
import sys


MEASUREMENT_WORKFLOWS = {
    "parity-performance.yml",
    "alopex-performance.yml",
    "stress-tests.yml",
    "public-release-verification.yml",
}

DIGEST_RE = re.compile(r"@sha256:[0-9a-f]{64}\b")
TIMEOUT_RE = re.compile(r"^\s*timeout-minutes\s*:\s*(\d+)\b")
SERVICES_RE = re.compile(r"^\s{2,6}services\s*:\s*$")
IMAGE_RE = re.compile(r"^\s*image\s*:\s*([^\s#]+)")
PRIV_RE = re.compile(
    r"(--privileged\b|seccomp\s*=\s*unconfined|apparmor\s*=\s*unconfined|--cap-add(?:=|\s+)(?:ALL|SYS_ADMIN)\b)",
    re.IGNORECASE,
)
EARLY_STOP_RE = re.compile(
    r"(early[-_ ]?stop|checkpoint|stage[-_ ]?budget|time[-_ ]?budget|storage[-_ ]?guard)",
    re.IGNORECASE,
)
RAW_STRESS_UPLOAD_RE = re.compile(
    r"target/stress-(?:reports|artifacts)\b"
)
CMS_UPLOAD_RE = re.compile(r"\.cms\b")
JOB_HEADER_RE = re.compile(r"^  ([A-Za-z0-9_-]+):\s*$")
RUNS_ON_RE = re.compile(r"^    runs-on\s*:\s*(.+)$")
STEP_ITEM_RE = re.compile(r"^      - ")
STEP_IF_RE = re.compile(r"^        if\s*:\s*(.+)$")
NON_WINDOWS_IF_RE = re.compile(
    r"(?:runner\.os\s*==\s*['\"](?:Linux|macOS)['\"]|"
    r"runner\.os\s*!=\s*['\"]Windows['\"]|"
    r"matrix\.os\s*==\s*['\"](?:ubuntu|macos)[^'\"]*['\"]|"
    r"matrix\.os\s*!=\s*['\"]windows[^'\"]*['\"])",
    re.IGNORECASE,
)
BARE_BASH_AFTER_DOUBLE_DASH_RE = re.compile(r"(?:^|\s)--\s+bash(?:\.exe)?(?:\s|$)", re.IGNORECASE)
TRAILING_DOUBLE_DASH_CONT_RE = re.compile(r"(?:^|\s)--\s*\\\s*$")
LEADING_BARE_BASH_RE = re.compile(r"^\s*bash(?:\.exe)?(?:\s|$)", re.IGNORECASE)
PINNED_NATIVE_PIP_WHEEL_RE = re.compile(r"\b(?:numpy|pyarrow|polars)==[0-9]", re.IGNORECASE)
SETUP_PYTHON_RE = re.compile(r"uses\s*:\s*actions/setup-python@", re.IGNORECASE)


@dataclass(frozen=True)
class Finding:
    rule_id: str
    workflow: str
    line: int
    detail: str


def audit_workflow_text(rel_path: str, text: str) -> list[Finding]:
    findings: list[Finding] = []
    name = Path(rel_path).name
    is_measurement = name in MEASUREMENT_WORKFLOWS
    lines = text.splitlines()

    has_early_stop_control = bool(EARLY_STOP_RE.search(text))
    in_upload_block = False
    upload_indent = 0

    # Pre-scan job blocks to determine which jobs can run on Windows runners.
    job_spans: list[tuple[int, int, str]] = []
    in_jobs = False
    current_job_start: int | None = None
    current_job_name = ""
    for lineno, line in enumerate(lines, start=1):
        if re.match(r"^jobs:\s*$", line):
            in_jobs = True
            continue
        if in_jobs and line and not line.startswith(" ") and not line.startswith("#"):
            if current_job_start is not None:
                job_spans.append((current_job_start, lineno - 1, current_job_name))
                current_job_start = None
            in_jobs = False
            continue
        if in_jobs:
            jm = JOB_HEADER_RE.match(line)
            if jm:
                if current_job_start is not None:
                    job_spans.append((current_job_start, lineno - 1, current_job_name))
                current_job_start = lineno
                current_job_name = jm.group(1)
    if current_job_start is not None:
        job_spans.append((current_job_start, len(lines), current_job_name))

    windows_job_lines: set[int] = set()
    for start, end, _job_name in job_spans:
        block = lines[start - 1 : end]
        runs_on_val = ""
        for bline in block:
            rm = RUNS_ON_RE.match(bline)
            if rm:
                runs_on_val = rm.group(1).strip()
                break
        block_text = "\n".join(block)
        is_win_job = False
        if "windows" in runs_on_val.lower():
            is_win_job = True
        elif "matrix." in runs_on_val and "windows" in block_text.lower():
            is_win_job = True
        if is_win_job:
            windows_job_lines.update(range(start, end + 1))

        delegated_native_install = bool(re.search(
            r"(?m)^\s*(?:(?:- run:|--)\s*)?(?:bash\s+)?"
            r"scripts/release/verify-release/run\.sh(?!\s+--verify-join)(?:\s|$)",
            block_text,
        ))
        if delegated_native_install and not SETUP_PYTHON_RE.search(block_text):
            findings.append(Finding(
                rule_id="PINNED_PIP_REQUIRES_SETUP_PYTHON",
                workflow=rel_path, line=start,
                detail="public verifier installs pinned native wheels through run.sh; setup-python is required",
            ))
        if not SETUP_PYTHON_RE.search(block_text):
            for offset, bline in enumerate(block):
                if not bline.lstrip(" ").startswith("#") and PINNED_NATIVE_PIP_WHEEL_RE.search(bline):
                    findings.append(
                        Finding(
                            rule_id="PINNED_PIP_REQUIRES_SETUP_PYTHON",
                            workflow=rel_path,
                            line=start + offset,
                            detail=(
                                "job installs pinned native Python wheels without actions/setup-python; "
                                "pin python-version explicitly so runner OS Python upgrades cannot break it"
                            ),
                        )
                    )
                    break

    step_excludes_windows = False
    prev_was_double_dash_cont = False

    for lineno, line in enumerate(lines, start=1):
        stripped = line.lstrip(" ")
        indent = len(line) - len(stripped)

        if JOB_HEADER_RE.match(line) or STEP_ITEM_RE.match(line):
            step_excludes_windows = False
            prev_was_double_dash_cont = False
        else:
            if_m = STEP_IF_RE.match(line)
            if if_m and NON_WINDOWS_IF_RE.search(if_m.group(1)):
                step_excludes_windows = True

        if lineno in windows_job_lines and not step_excludes_windows and not stripped.startswith("#"):
            if BARE_BASH_AFTER_DOUBLE_DASH_RE.search(line) or (
                prev_was_double_dash_cont and LEADING_BARE_BASH_RE.match(line)
            ):
                findings.append(
                    Finding(
                        rule_id="WINDOWS_PYTHON_BARE_BASH_FORBIDDEN",
                        workflow=rel_path,
                        line=lineno,
                        detail=(
                            "Windows-capable job passes bare `-- bash` to a Python wrapper; "
                            "resolve Git Bash explicitly (e.g. cygpath -w) to avoid System32/WSL bash.exe"
                        ),
                    )
                )
            prev_was_double_dash_cont = bool(TRAILING_DOUBLE_DASH_CONT_RE.search(line))
        else:
            prev_was_double_dash_cont = False

        if PRIV_RE.search(line):
            findings.append(
                Finding(
                    rule_id="NO_ADHOC_PRIVILEGE_RELAXATION",
                    workflow=rel_path,
                    line=lineno,
                    detail="privilege or LSM relaxation flag detected",
                )
            )

        if is_measurement:
            if SERVICES_RE.match(line):
                findings.append(
                    Finding(
                        rule_id="NO_PRE_PREFLIGHT_SERVICES",
                        workflow=rel_path,
                        line=lineno,
                        detail="Actions services block runs before in-job preflight",
                    )
                )

            img_m = IMAGE_RE.match(line)
            if img_m and not DIGEST_RE.search(img_m.group(1)):
                findings.append(
                    Finding(
                        rule_id="PINNED_CONTAINER_IMAGE_DIGEST",
                        workflow=rel_path,
                        line=lineno,
                        detail=f"unpinned container image reference: {img_m.group(1)}",
                    )
                )

            to_m = TIMEOUT_RE.match(line)
            if to_m and int(to_m.group(1)) > 60 and not has_early_stop_control:
                findings.append(
                    Finding(
                        rule_id="LONG_JOB_EARLY_STOP_REQUIRED",
                        workflow=rel_path,
                        line=lineno,
                        detail=f"timeout-minutes={to_m.group(1)} without checkpoint/early-stop control",
                    )
                )

        # Track actions/upload-artifact step blocks
        if "actions/upload-artifact@" in line:
            in_upload_block = True
            upload_indent = indent
            continue
        if in_upload_block:
            if stripped and not stripped.startswith("#") and indent <= upload_indent and stripped.startswith("- "):
                in_upload_block = False
            elif stripped and not stripped.startswith("#") and indent < upload_indent:
                in_upload_block = False

        if in_upload_block and is_measurement:
            if CMS_UPLOAD_RE.search(line):
                findings.append(
                    Finding(
                        rule_id="NO_PUBLIC_CMS_OR_RAW_STRESS_UPLOAD",
                        workflow=rel_path,
                        line=lineno,
                        detail="encrypted CMS diagnostic bundle uploaded in measurement workflow",
                    )
                )
            if RAW_STRESS_UPLOAD_RE.search(line):
                findings.append(
                    Finding(
                        rule_id="NO_PUBLIC_CMS_OR_RAW_STRESS_UPLOAD",
                        workflow=rel_path,
                        line=lineno,
                        detail="raw stress reports/artifacts uploaded without allowlist boundary",
                    )
                )

    return findings


def audit_repository(repo_root: Path) -> list[Finding]:
    wf_dir = repo_root / ".github/workflows"
    findings: list[Finding] = []
    if not wf_dir.is_dir():
        return findings
    for path in sorted(wf_dir.glob("*.yml")):
        rel = path.relative_to(repo_root).as_posix()
        findings.extend(audit_workflow_text(rel, path.read_text(encoding="utf-8")))
    return findings


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--strict", action="store_true")
    parser.add_argument("--json", action="store_true", dest="as_json")
    args = parser.parse_args(argv)

    findings = audit_repository(args.repo_root.resolve())
    if args.as_json:
        print(json.dumps([asdict(f) for f in findings], indent=2, sort_keys=True))
    else:
        print(f"findings: {len(findings)}")
        for f in findings:
            print(f"  [{f.rule_id}] {f.workflow}:{f.line} - {f.detail}")

    if args.strict and findings:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
