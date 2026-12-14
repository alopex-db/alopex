"""Release qualification can expose stage names but never raw worker diagnostics."""

import contextlib
import io
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from qualify_fts_distribution import report_failure


class ProgressTests(unittest.TestCase):
    def test_failure_operation_is_allowlisted(self):
        with tempfile.TemporaryDirectory() as work:
            marker = Path(work) / "worker-operation"
            for value, expected in [
                (None, "unknown"),
                (b"rank", "rank"),
                (b"private diagnostic", "unknown"),
            ]:
                with self.subTest(value=value):
                    if value is not None:
                        marker.write_bytes(value)
                    output = io.StringIO()
                    with contextlib.redirect_stdout(output):
                        report_failure(True, "rebuild", marker, "timeout")
                    self.assertEqual(
                        output.getvalue(),
                        f"stage=rebuild operation={expected} outcome=timeout\n",
                    )

    def test_cli_stays_quiet_without_progress_flag(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            report_failure(False, "create", Path("unused"), "worker-failure")
        self.assertEqual(output.getvalue(), "")
