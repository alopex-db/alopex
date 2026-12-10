import json
import io
import os
from pathlib import Path
import tempfile
import sys
import unittest
from unittest.mock import patch
import urllib.parse

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import publication_failure as failure
import publication_record as contract


ROOT = Path(__file__).resolve().parents[3]
REPORT = ROOT / "scripts/release/verify-release/report.py"


class PublicationFailureTests(unittest.TestCase):
    def write_report(self, root, private=False):
        results = root / "input" / "v0.8.17.json"
        md_dir = root / "input"
        md_dir.mkdir(parents=True)
        commit = "a" * 40
        import subprocess
        subprocess.run([
            "python3", str(REPORT), "init", "--results", str(results),
            "--version", "0.8.17", "--rust", "1.96", "--nim", "nimlang/nim:2.2",
            "--commit", commit, "--tag", "alopex-py-v0.8.17",
            "--run-id", "123", "--run-attempt", "1",
            "--run-url", "https://github.com/alopex-db/alopex/actions/runs/123",
            "--responsibility", "Stable Delivery / downstream availability",
            "--verifier-commit", commit,
        ], check=True, capture_output=True)
        (root / "log").write_text("private verifier log\n")
        subprocess.run([
            "python3", str(REPORT), "record", "--results", str(results),
            "--name", "verification", "--status", "success",
            "--description", "Verified public release report.", "--log", str(root / "log"),
        ], check=True, capture_output=True)
        subprocess.run(["python3", str(REPORT), "finalize", "--results", str(results)], check=True)
        subprocess.run(["python3", str(REPORT), "render", "--results", str(results), "--output-dir", str(md_dir)], check=True)
        if private:
            payload = json.loads(results.read_text())
            payload["steps"][0]["log_excerpt"] = ["private runner diagnostic"]
            results.write_text(json.dumps(payload))
        return md_dir

    def test_safe_source_pair_is_retained_with_exact_hashes(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            artifact = self.write_report(root)
            out = root / "bundle"
            with patch.object(failure, "source_commit", return_value="a" * 40):
                record = failure.prepare(artifact, "123", 1, "0.8.17", "a" * 40,
                                         "docs_ingestion", out)
            loaded, blobs = failure.load_bundle(out)
            self.assertEqual(record, loaded)
            self.assertEqual(record["verification"]["outcome"], "success")
            self.assertEqual(len(blobs), 4)
            original = contract.original_stem(record)
            self.assertEqual(blobs[original + ".json"], (artifact / "v0.8.17.json").read_bytes())
            self.assertNotIn(b"private verifier log", blobs[original + ".json"])

    def test_recovery_artifact_storage_jsonl_is_not_added_to_public_bundle(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            artifact = self.write_report(root)
            (artifact.parent / "storage.jsonl").write_text(
                '{"private_path":"/runner/private/cache"}\n', encoding="utf-8"
            )
            out = root / "bundle"
            with patch.object(failure, "source_commit", return_value="a" * 40):
                failure.prepare(artifact, "123", 1, "0.8.17", "a" * 40,
                                "docs_ingestion", out)
            _, blobs = failure.load_bundle(out)
            self.assertEqual(len(blobs), 4)
            self.assertFalse(any("storage.jsonl" in path for path in blobs))
            self.assertNotIn(b"private_path", b"".join(blobs.values()))

    def test_private_original_is_sanitized_before_public_bundle(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            artifact = self.write_report(root, private=True)
            out = root / "bundle"
            with patch.object(failure, "source_commit", return_value="a" * 40):
                record = failure.prepare(artifact, "123", 1, "0.8.17", "a" * 40,
                                         "report_validation", out)
            _, blobs = failure.load_bundle(out)
            self.assertEqual(record["verification"]["outcome"], "success")
            self.assertEqual(len(blobs), 4)
            self.assertNotIn(b"private runner diagnostic", b"".join(blobs.values()))
            self.assertNotEqual(blobs[contract.original_stem(record) + ".json"],
                                (artifact / "v0.8.17.json").read_bytes())

    def test_markdown_is_regenerated_when_it_contains_private_text(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            artifact = self.write_report(root)
            source_md = artifact / "v0.8.17.md"
            source_md.write_text(source_md.read_text() + "\nprivate runner path\n")
            out = root / "bundle"
            with patch.object(failure, "source_commit", return_value="a" * 40):
                record = failure.prepare(artifact, "123", 1, "0.8.17", "a" * 40,
                                         "docs_ingestion", out)
            _, blobs = failure.load_bundle(out)
            public_md = blobs[contract.original_stem(record) + ".md"]
            self.assertNotIn(b"private runner path", public_md)
            self.assertNotEqual(public_md, source_md.read_bytes())

    def test_confirmation_reads_every_public_bundle_file_and_rejects_mismatch(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            artifact = self.write_report(root)
            out = root / "bundle"
            with patch.object(failure, "source_commit", return_value="a" * 40):
                failure.prepare(artifact, "123", 1, "0.8.17", "a" * 40,
                                "docs_ingestion", out)
            _, blobs = failure.load_bundle(out)

            def public_bytes(url, timeout=15):
                path = urllib.parse.urlparse(url).path.split("/main/", 1)[1]
                return io.BytesIO(blobs[path])

            with patch.object(failure.urllib.request, "urlopen", side_effect=public_bytes) as get:
                failure.confirm(out, attempts=1, interval=0)
                self.assertEqual(get.call_count, len(blobs))
            with patch.object(failure.urllib.request, "urlopen", return_value=io.BytesIO(b"wrong")):
                with self.assertRaises(RuntimeError):
                    failure.confirm(out, attempts=1, interval=0)

    def test_confirmation_can_read_from_existing_docs_candidate_branch(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            artifact = self.write_report(root)
            out = root / "bundle"
            with patch.object(failure, "source_commit", return_value="a" * 40):
                failure.prepare(artifact, "123", 1, "0.8.17", "a" * 40,
                                "docs_ingestion", out)
            _, blobs = failure.load_bundle(out)
            seen = []

            def public_bytes(url, timeout=15):
                seen.append(url)
                path = urllib.parse.urlparse(url).path.split(
                    "/fix/431-report-failure-ingest/", 1
                )[1]
                return io.BytesIO(blobs[path])

            with patch.object(failure.urllib.request, "urlopen", side_effect=public_bytes):
                failure.confirm(out, attempts=1, interval=0,
                                branch="fix/431-report-failure-ingest")
            self.assertEqual(len(seen), len(blobs))
            self.assertTrue(all("raw.githubusercontent.com/alopex-db/docs/fix/431-report-failure-ingest/" in url
                                for url in seen))

    def test_confirmation_uses_snapshot_when_canonical_original_is_occupied(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            artifact = self.write_report(root)
            out = root / "bundle"
            with patch.object(failure, "source_commit", return_value="a" * 40):
                failure.prepare(artifact, "123", 1, "0.8.17", "a" * 40,
                                "docs_ingestion", out)
            record, blobs = failure.load_bundle(out)
            original = contract.original_stem(record)
            snapshot = contract.original_snapshot_stem(record)
            occupied = {f"{original}.{ext}": b"existing-main-bytes"
                        for ext in ("json", "md")}
            seen = []

            def public_bytes(url, timeout=15):
                path = urllib.parse.urlparse(url).path.split(
                    "/fix/431-report-failure-ingest/", 1
                )[1]
                seen.append(path)
                if path in occupied:
                    return io.BytesIO(occupied[path])
                if path.startswith(snapshot):
                    return io.BytesIO(blobs[f"{original}.{path.rsplit('.', 1)[1]}"])
                return io.BytesIO(blobs[path])

            with patch.object(failure.urllib.request, "urlopen", side_effect=public_bytes):
                failure.confirm(out, attempts=1, interval=0,
                                branch="fix/431-report-failure-ingest")
            self.assertEqual({path for path in seen if path.startswith(snapshot)},
                             {f"{snapshot}.json", f"{snapshot}.md"})

    def test_confirmation_prefers_exact_canonical_original_without_snapshot_fetch(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            artifact = self.write_report(root)
            out = root / "bundle"
            with patch.object(failure, "source_commit", return_value="a" * 40):
                failure.prepare(artifact, "123", 1, "0.8.17", "a" * 40,
                                "docs_ingestion", out)
            _, blobs = failure.load_bundle(out)
            seen = []

            def public_bytes(url, timeout=15):
                path = urllib.parse.urlparse(url).path.split("/main/", 1)[1]
                seen.append(path)
                if "publication-failure-snapshots/" in path:
                    raise AssertionError("snapshot should not be fetched")
                return io.BytesIO(blobs[path])

            with patch.object(failure.urllib.request, "urlopen", side_effect=public_bytes):
                failure.confirm(out, attempts=1, interval=0)
            self.assertFalse(any("publication-failure-snapshots/" in path
                                 for path in seen))

    def test_confirmation_rejects_unapproved_public_branch(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            artifact = self.write_report(root)
            out = root / "bundle"
            with patch.object(failure, "source_commit", return_value="a" * 40):
                failure.prepare(artifact, "123", 1, "0.8.17", "a" * 40,
                                "docs_ingestion", out)
            with self.assertRaisesRegex(ValueError, "invalid docs branch"):
                failure.confirm(out, attempts=1, interval=0, branch="main")


if __name__ == "__main__":
    unittest.main()
