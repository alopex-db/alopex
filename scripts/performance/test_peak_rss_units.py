"""Peak byte accounting at the OS boundary, including actual touched pages."""
import json
import subprocess
import sys
import types
import unittest
from unittest.mock import patch
from scripts.performance import parity_v0811_measure as measure

class PeakRssUnits(unittest.TestCase):
    def test_literal_linux_kib_and_darwin_bytes(self):
        for system, reading in [('linux', 32768), ('darwin', 33554432)]:
            with self.subTest(system=system), patch.object(measure.sys, 'platform', system), patch.object(measure.resource, 'getrusage', return_value=types.SimpleNamespace(ru_maxrss=reading)):
                self.assertEqual(measure._rss_bytes(), 33554432)
    def test_unknown_units_not_guessed(self):
        with patch.object(measure.sys,'platform','unknown'), self.assertRaisesRegex(RuntimeError,'unsupported'):
            measure._rss_bytes()
    @unittest.skipUnless(sys.platform == 'darwin' or sys.platform.startswith('linux'), 'known OS units only')
    def test_real_touched_32_mib_allocation(self):
        code='''import json
from scripts.performance.parity_v0811_measure import _rss_bytes
before=_rss_bytes()
pages=bytearray(32*1024*1024)
for i in range(0,len(pages),4096): pages[i]=123
print(json.dumps(_rss_bytes()-before))
'''
        delta=json.loads(subprocess.check_output([sys.executable,'-c',code],text=True))
        self.assertGreater(delta,8*1024*1024)
        self.assertLess(delta,96*1024*1024)
