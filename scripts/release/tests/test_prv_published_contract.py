"""Pin the release verifier's single-cell store calls and public metadata."""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]


def validate_store_calls(source):
    for query in re.findall(r'execute_sql\("([^"]+)"\)', source):
        calls = re.findall(r'\b(?:memory_stats|io_stats)\s*\(', query)
        if len(calls) > 1:
            raise ValueError("store functions require individual statements")


def validate_native_metadata(source):
    native = source.split('if [[ "${NATIVE}" -eq 1 ]]; then', 1)[1].split('fi', 1)[0]
    if 'rust_version="unknown"' not in native or "nim_image='unknown'" not in native:
        raise ValueError("native report must use admitted unknown environment")
    if "--responsibility 'Stable Delivery / downstream availability'" not in source:
        raise ValueError("wrong report responsibility")


class PublishedVerifierContract(unittest.TestCase):
    def test_store_calls_and_injected_combined_statement(self):
        source = (ROOT / "crates/alopex-tools/src/bin/demo_v08_embedded.rs").read_text()
        validate_store_calls(source)
        self.assertIn('SELECT memory_stats() AS memory_stats', source)
        self.assertIn('SELECT io_stats() AS io_stats', source)
        with self.assertRaises(ValueError):
            validate_store_calls('db.execute_sql("SELECT memory_stats(), io_stats()")')

    def test_native_report_and_injected_legacy_fields(self):
        source = (ROOT / "scripts/release/verify-release/run.sh").read_text()
        validate_native_metadata(source)
        for before, after in [
            ('rust_version="unknown"', 'rust_version="$(rustc --version)"'),
            ("nim_image='unknown'", "nim_image='not used'"),
            ('Stable Delivery / downstream availability', 'Public package scenarios'),
        ]:
            with self.assertRaises(ValueError):
                validate_native_metadata(source.replace(before, after))


if __name__ == "__main__":
    unittest.main()
