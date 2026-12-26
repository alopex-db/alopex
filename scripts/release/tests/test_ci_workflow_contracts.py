#!/usr/bin/env python3
"""Behavior contracts for parser-building pull-request workflows."""

from __future__ import annotations

import os
from pathlib import Path
import re
import shlex
import json
import subprocess
import sys
import tempfile
import textwrap
import unittest


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
WORKFLOW_DIR = REPOSITORY_ROOT / ".github/workflows"
EXACT_SETUP = "uses: ./.github/actions/setup-nim-parser-toolchain"
FLOATING_SETUP = "uses: jiro4989/setup-nim-action@"


class CiWorkflowContractTests(unittest.TestCase):
    def test_issue681_selected_admission_is_mutually_exclusive_and_read_only(self) -> None:
        workflow = self.workflow("alopex-performance.yml")
        parsed = subprocess.run(
            ["ruby", "-rjson", "-ryaml", "-e",
             "puts JSON.generate(YAML.load_file(ARGV.fetch(0)))",
             str(WORKFLOW_DIR / "alopex-performance.yml")],
            capture_output=True, text=True, check=True, timeout=5,
        )
        document = json.loads(parsed.stdout)
        jobs = document["jobs"]
        admission = jobs["hnsw_release_admission"]
        self.assertIn("hnsw_release_admission_mode", workflow)
        self.assertIn("on:\n  workflow_dispatch:", workflow)
        self.assertNotIn("pull_request:", workflow)
        self.assertEqual(admission["runs-on"], "ubuntu-24.04")
        self.assertEqual(admission["timeout-minutes"], 10)
        self.assertEqual(admission["permissions"],
                         {"contents": "read", "actions": "read", "id-token": "write"})
        self.assertIn("inputs.issue_number == '681'", admission["if"])
        self.assertIn("inputs.hnsw_release_admission_mode", admission["if"])
        for old_mode in ("qualification_mode", "sql_four_case_mode", "sql_final_mode",
                         "public_native_build_mode", "wal_cost_mode",
                         "sql_diagnostic_mode", "s04_inspect_mode",
                         "s04_socket_inventory_mode", "s04_capture_mode"):
            self.assertIn("!inputs." + old_mode, admission["if"])
        for name, job in jobs.items():
            if name != "hnsw_release_admission":
                self.assertIn("!inputs.hnsw_release_admission_mode", job["if"], name)
            if name not in ("hnsw_release_admission", "hnsw_release_measure"):
                self.assertNotIn("id-token", job.get("permissions", {}), name)
        steps = admission["steps"]
        self.assertEqual(len(steps), 3)
        self.assertIn("Fetch exact selected source", steps[1]["name"])
        self.assertIn("GIT_CONFIG_NOSYSTEM", steps[1]["run"])
        self.assertIn("GIT_TEMPLATE_DIR", steps[1]["run"])
        self.assertIn("GIT_CONFIG_VALUE_0", steps[1]["run"])
        self.assertIn("HEAD^{tree}", steps[1]["run"])
        self.assertEqual(steps[1]["timeout-minutes"], 2)
        self.assertEqual(steps[2]["timeout-minutes"], 5)
        self.assertEqual(steps[2]["run"],
                         "python3 -B scripts/performance/issue681_hosted_identity.py")
        self.assertLess(workflow.index("Gate selected source and storage before checkout"),
                        workflow.index("Authenticate selected job and admit host"))
        for step in steps:
            text = json.dumps(step)
            for forbidden in ("cargo ", "docker ", "upload-artifact",
                              "issue681_hosted_acquire", "issue681_hosted_full_job",
                              "issue681_public_pair", "issue681_private_release"):
                self.assertNotIn(forbidden, text)

    def test_issue681_selected_measure_is_mutually_exclusive_and_audited(self) -> None:
        workflow = self.workflow("alopex-performance.yml")
        parsed = subprocess.run(
            ["ruby", "-rjson", "-ryaml", "-e",
             "puts JSON.generate(YAML.load_file(ARGV.fetch(0)))",
             str(WORKFLOW_DIR / "alopex-performance.yml")],
            capture_output=True, text=True, check=True, timeout=5,
        )
        document = json.loads(parsed.stdout)
        jobs = document["jobs"]
        measure = jobs["hnsw_release_measure"]
        self.assertIn("hnsw_release_measure_mode", workflow)
        self.assertEqual(measure["runs-on"], "ubuntu-24.04")
        self.assertEqual(measure["timeout-minutes"], 150)
        self.assertEqual(measure["permissions"],
                         {"contents": "read", "actions": "read", "id-token": "write"})
        self.assertIn("inputs.issue_number == '681'", measure["if"])
        self.assertIn("inputs.hnsw_release_measure_mode", measure["if"])
        self.assertIn("!inputs.hnsw_release_admission_mode", measure["if"])
        for old_mode in ("qualification_mode", "sql_four_case_mode", "sql_final_mode",
                         "public_native_build_mode", "wal_cost_mode",
                         "sql_diagnostic_mode", "s04_inspect_mode",
                         "s04_socket_inventory_mode", "s04_capture_mode"):
            self.assertIn("!inputs." + old_mode, measure["if"])
        for name, job in jobs.items():
            if name != "hnsw_release_measure":
                self.assertIn("!inputs.hnsw_release_measure_mode", job["if"], name)
        steps = measure["steps"]
        self.assertEqual(len(steps), 4)
        self.assertEqual(steps[0]["name"], "Gate selected source and storage before checkout")
        self.assertIn("Fetch exact selected source", steps[1]["name"])
        self.assertIn("GIT_CONFIG_NOSYSTEM", steps[1]["run"])
        self.assertIn("GIT_TEMPLATE_DIR", steps[1]["run"])
        self.assertIn("HEAD^{tree}", steps[1]["run"])
        self.assertEqual(steps[2]["timeout-minutes"], 135)
        self.assertEqual(steps[2]["run"],
                         "python3 -B scripts/performance/issue681_hosted_fixture_measure.py")
        self.assertEqual(steps[3]["if"], "success()")
        self.assertEqual(steps[3]["uses"], "actions/upload-artifact@v4")
        self.assertEqual(steps[3]["with"]["path"], "${{ runner.temp }}/issue681-public-export/")

    def test_issue682_wal_cost_is_public_allowlist_and_bounded(self) -> None:
        workflow = self.workflow("alopex-performance.yml")
        parsed = subprocess.run(
            ["ruby", "-rjson", "-ryaml", "-e",
             "puts JSON.generate(YAML.load_file(ARGV.fetch(0)))",
             str(WORKFLOW_DIR / "alopex-performance.yml")],
            capture_output=True, text=True, check=True, timeout=5,
        )
        document = json.loads(parsed.stdout)
        trigger = document.get("on") or document.get("true") or {}
        inputs_map = trigger["workflow_dispatch"]["inputs"]
        self.assertLessEqual(len(inputs_map), 25)
        jobs = document["jobs"]
        wal_job = jobs["wal_cost_682"]
        self.assertIn("expected_wal_cost_source_tree", workflow)
        self.assertEqual(wal_job["runs-on"], "ubuntu-24.04")
        self.assertEqual(wal_job["timeout-minutes"], 90)
        self.assertNotIn("id-token", wal_job.get("permissions", {}))
        self.assertIn("inputs.wal_cost_mode", wal_job["if"])
        self.assertIn("inputs.issue_number == '682'", wal_job["if"])
        for name, job in jobs.items():
            if name != "wal_cost_682":
                self.assertIn("!inputs.wal_cost_mode", job["if"], name)
        steps = wal_job["steps"]
        self.assertEqual(len(steps), 5)
        self.assertEqual(steps[0]["name"], "Gate selected source and storage before checkout")
        self.assertIn("Fetch exact selected source", steps[1]["name"])
        self.assertIn("GIT_CONFIG_NOSYSTEM", steps[1]["run"])
        self.assertIn("HEAD^{tree}", steps[1]["run"])
        self.assertEqual(steps[2]["timeout-minutes"], 75)
        self.assertIn("args=(--candidate-head)", steps[2]["run"])
        self.assertIn(
            'python3 -B scripts/performance/issue682_hosted_wal_cost.py "${args[@]}"',
            steps[2]["run"],
        )
        self.assertIn(
            'args+=(--quick "${BASH_REMATCH[1]}" --regression-ratio "${BASH_REMATCH[4]}")',
            steps[2]["run"],
        )
        self.assertEqual(steps[3]["if"], "${{ success() && inputs.wal_quick == '' }}")
        self.assertIn("audit_wal_public_export.py --candidate-head", steps[3]["run"])
        self.assertEqual(
            steps[3]["env"],
            {
                "EXPECTED_CONTROLLER_SHA": "${{ inputs.expected_controller_sha }}",
                "EXPECTED_WAL_COST_SOURCE_TREE": "${{ inputs.expected_wal_cost_source_tree }}",
            },
        )
        self.assertEqual(steps[4]["if"], steps[3]["if"])
        self.assertEqual(steps[4]["uses"], "actions/upload-artifact@v4")
        self.assertEqual(steps[4]["with"]["path"], "${{ runner.temp }}/issue682-public-export/issue682-wal-cost-public.json")
        serialized = json.dumps(wal_job)
        for forbidden in ("private-evidence.cms", "native-evidence-cert.pem", "docker"):
            self.assertNotIn(forbidden, serialized)

    def test_toolchain_identity_checks_drain_output_and_preserve_failures(self) -> None:
        composite = (WORKFLOW_DIR.parent / "actions/setup-nim-parser-toolchain/action.yml").read_text(
            encoding="utf-8"
        )
        self.assertIn('ALOPEX_ACTION_DIR: ${{ github.action_path }}', composite)
        self.assertIn('action_dir="$(cygpath -u "${action_dir}")"', composite)
        self.assertIn('bash "${action_dir}/setup.sh"', composite)
        action = (WORKFLOW_DIR.parent / "actions/setup-nim-parser-toolchain/setup.sh").read_text(
            encoding="utf-8"
        )
        # Exercise the real final verification block without building Nim or
        # downloading packages. Two small writes reproduce an early reader exit.
        block = textwrap.dedent(action.rsplit('} >>"${GITHUB_OUTPUT}"', 1)[1].split(
            'cleanup_ephemeral', 1
        )[0])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            producer = root / "producer.py"
            producer.write_text(
                "import os, sys, time\n"
                "kind = sys.argv[1]\n"
                "line = 'git hash: pinned' if kind == 'nimble' else "
                "'Nim Compiler Version ' + os.environ.get('TEST_VERSION', '2.2.10')\n"
                "os.write(1, (line + '\\n').encode())\n"
                "time.sleep(0.1)\n"
                "os.write(1, b'trailing version metadata\\n')\n"
                "sys.exit(int(os.environ.get('TEST_EXIT', '0')))\n",
                encoding="utf-8",
            )
            command = f"{shlex.quote(sys.executable)} {shlex.quote(str(producer))}"
            shim = root / "nimble"
            shim.write_text(f"#!/bin/bash\nexec {command} nimble\n", encoding="utf-8")
            shim.chmod(0o755)
            setup = (
                "set -euo pipefail\n"
                f"shim_dir={shlex.quote(directory)}\n"
                "nim_path_native=unused\nnimble_dir_native=unused\n"
                "required_nimble_sha=pinned\nrequired_nim_version=2.2.10\n"
                f"run_setup_nim() {{ {command} nim; }}\n"
            )
            for version, exit_code, expected in [("2.2.10", 0, 0), ("9.9.9", 0, 1), ("2.2.10", 9, 9)]:
                with self.subTest(version=version, producer_exit=exit_code):
                    result = subprocess.run(
                        ["bash", "-c", setup + f"export TEST_VERSION={version} TEST_EXIT={exit_code}\n" + block],
                        capture_output=True, text=True, timeout=5,
                    )
                    self.assertEqual(result.returncode, expected, result.stderr)

    def test_nim_selection_skips_home_dependent_proxies_on_path(self) -> None:
        action = (WORKFLOW_DIR.parent / "actions/setup-nim-parser-toolchain/setup.sh").read_text(
            encoding="utf-8"
        )
        block = 'nim_path="${NIM_BINARY_OVERRIDE}"' + action.split(
            'nim_path="${NIM_BINARY_OVERRIDE}"', 1
        )[1].split('if [[ -n "${NIMBLE_SOURCE_OVERRIDE}" ]]; then\n  source_dir=', 1)[0]
        real_nim = (
            "#!/bin/bash\n"
            'echo "Nim Compiler Version ${REAL_VERSION:-2.2.10} [Linux: amd64]"\n'
        )
        # A choosenim-style proxy resolves its toolchain from $HOME and exits 1
        # without output when the setup script isolates HOME.
        proxy_nim = (
            "#!/bin/bash\n"
            "[ -e \"$HOME/.choosenim/current\" ] || exit 1\n"
            "echo 'Nim Compiler Version 2.2.10 [Linux: amd64]'\n"
        )

        def run(
            proxy: bool, real: bool, real_version: str = "2.2.10", link: bool = False
        ) -> subprocess.CompletedProcess[str]:
            with tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                for name, enabled, text in [("proxy", proxy, proxy_nim), ("real", real, real_nim)]:
                    if enabled:
                        (root / name).mkdir()
                        nim = root / name / "nim"
                        nim.write_text(text, encoding="utf-8")
                        nim.chmod(0o755)
                if link:
                    # Nimble derives the Nim package dir from the path it is given,
                    # so a symlinked Nim must be reported by its real location.
                    (root / "link").mkdir()
                    (root / "link" / "nim").symlink_to(root / "real" / "nim")
                search = ":".join(str(root / name) for name in ("proxy", "link", "real"))
                script = (
                    "set -euo pipefail\n"
                    "required_nim_version=2.2.10\n"
                    f"setup_home_env={shlex.quote(str(root / 'home'))}\n"
                    f"setup_cache_env={shlex.quote(str(root / 'cache'))}\n"
                    f"setup_tmp_env={shlex.quote(str(root / 'tmp'))}\n"
                    "NIM_BINARY_OVERRIDE=''\n"
                    f"export REAL_VERSION={real_version}\n"
                    f"PATH={shlex.quote(search)}:/usr/bin:/bin\n"
                    + block
                    + 'echo "selected=${nim_path}"\n'
                )
                (root / "home").mkdir()
                return subprocess.run(
                    ["bash", "-c", script], capture_output=True, text=True, timeout=10,
                    env={"PATH": "/usr/bin:/bin"},
                )

        selected = run(proxy=True, real=True)
        self.assertEqual(selected.returncode, 0, selected.stderr)
        self.assertRegex(selected.stdout, r"selected=.*/real/nim")

        linked = run(proxy=True, real=True, link=True)
        self.assertEqual(linked.returncode, 0, linked.stderr)
        self.assertRegex(linked.stdout, r"selected=\S*/real/nim\s*$")
        self.assertNotIn("/link/", linked.stdout)

        only_proxy = run(proxy=True, real=False)
        self.assertEqual(only_proxy.returncode, 2, only_proxy.stderr)
        self.assertIn("Nim 2.2.10 is required, found unknown", only_proxy.stderr)

        wrong_version = run(proxy=True, real=True, real_version="2.0.0")
        self.assertEqual(wrong_version.returncode, 2, wrong_version.stderr)
        self.assertIn("found 2.0.0", wrong_version.stderr)

        missing = run(proxy=False, real=False)
        self.assertEqual(missing.returncode, 1, missing.stderr)
        self.assertIn("did not place Nim on PATH", missing.stderr)

    def workflow(self, name: str) -> str:
        return (WORKFLOW_DIR / name).read_text(encoding="utf-8")

    def trusted_audit_python(self, step_name: str) -> str:
        workflow = self.workflow("trusted-security-audit.yml")
        step = workflow.split(f"- name: {step_name}\n", maxsplit=1)[1]
        block = step.split("python3 - <<'PY'\n", maxsplit=1)[1].split(
            "\n          PY", maxsplit=1
        )[0]
        return textwrap.dedent(block)

    def run_trusted_audit_python(
        self, step_name: str, directory: Path, head: str
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-c", self.trusted_audit_python(step_name)],
            cwd=directory,
            env={**os.environ, "PR_HEAD_SHA": head, "CARGO_NET_OFFLINE": "true"},
            capture_output=True,
            text=True,
            check=False,
        )

    def test_trusted_audit_stages_only_regular_dependency_data(self) -> None:
        stage = "Fetch and stage PR dependency data"
        boundary = "Reject local dependencies outside PR data"

        def commit_fixture(root: Path) -> str:
            subprocess.run(["git", "init", "-q"], cwd=root, check=True)
            subprocess.run(["git", "add", "-A"], cwd=root, check=True)
            subprocess.run(
                ["git", "-c", "user.name=Audit Test", "-c", "user.email=audit@example.invalid", "commit", "-qm", "fixture"],
                cwd=root,
                check=True,
            )
            return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "Cargo.toml").write_text(
                '[package]\nname = "inside"\nversion = "0.1.0"\nedition = "2021"\n',
                encoding="utf-8",
            )
            (root / "Cargo.lock").write_text(
                'version = 3\n\n[[package]]\nname = "inside"\nversion = "0.1.0"\n',
                encoding="utf-8",
            )
            (root / "src").mkdir()
            (root / "src" / "lib.rs").touch()
            (root / "scripts").mkdir()
            (root / "scripts" / "untrusted.sh").write_text("exit 1\n", encoding="utf-8")
            (root / ".cargo").mkdir()
            (root / ".cargo" / "config.toml").write_text("[build]\n", encoding="utf-8")
            head = commit_fixture(root)
            result = self.run_trusted_audit_python(stage, root, head)
            self.assertEqual(result.returncode, 0, result.stderr)
            staged = root / "audit-input"
            self.assertEqual((staged / "Cargo.toml").read_bytes(), (root / "Cargo.toml").read_bytes())
            self.assertEqual((staged / "Cargo.lock").read_bytes(), (root / "Cargo.lock").read_bytes())
            self.assertFalse((staged / "scripts" / "untrusted.sh").exists())
            self.assertFalse((staged / ".cargo" / "config.toml").exists())
            result = self.run_trusted_audit_python(boundary, root, head)
            self.assertEqual(result.returncode, 0, result.stderr)

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "real.toml").write_text('[package]\nname = "inside"\nversion = "0.1.0"\n')
            (root / "Cargo.toml").symlink_to("real.toml")
            (root / "Cargo.lock").write_text('version = 3\n')
            (root / "src").mkdir()
            (root / "src" / "lib.rs").touch()
            head = commit_fixture(root)
            result = self.run_trusted_audit_python(stage, root, head)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("dependency input is not a regular file", result.stderr)

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "Cargo.toml").write_text(
                '[package]\nname = "inside"\nversion = "0.1.0"\nedition = "2021"\n'
                '[dependencies]\noutside = { path = "../outside" }\n'
            )
            (root / "Cargo.lock").write_text('version = 3\n')
            (root / "src").mkdir()
            (root / "src" / "lib.rs").touch()
            head = commit_fixture(root)
            result = self.run_trusted_audit_python(stage, root, head)
            self.assertEqual(result.returncode, 0, result.stderr)
            outside = root / "outside"
            (outside / "src").mkdir(parents=True)
            (outside / "src" / "lib.rs").touch()
            (outside / "Cargo.toml").write_text(
                '[package]\nname = "outside"\nversion = "0.1.0"\nedition = "2021"\n'
            )
            subprocess.run(
                ["cargo", "generate-lockfile", "--offline", "--manifest-path", str(root / "audit-input" / "Cargo.toml")],
                cwd=root,
                capture_output=True,
                text=True,
                check=True,
            )
            result = self.run_trusted_audit_python(boundary, root, head)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("local dependency manifest escapes PR data", result.stderr)

    def test_every_non_linux_host_build_uses_the_exact_local_toolchain(self) -> None:
        for workflow_name in ("alopex-py.yml", "alopex-cli.yml"):
            with self.subTest(workflow=workflow_name):
                workflow = self.workflow(workflow_name)
                self.assertNotIn(FLOATING_SETUP, workflow)
                native_linux_steps = workflow.count("name: Set up the native Linux parser toolchain")
                self.assertGreater(native_linux_steps, 0)
                self.assertEqual(workflow.count(EXACT_SETUP), 1 + native_linux_steps)

                setup_offset = workflow.index(
                    "name: Setup exact Nim parser toolchain (macOS/Windows)"
                )
                build_offset = workflow.index(
                    "name: Build Nim SQL parser library (macOS/Windows)"
                )
                self.assertLess(setup_offset, build_offset)

                setup_block = workflow[setup_offset:build_offset]
                self.assertIn("if: runner.os != 'Linux'", setup_block)
                self.assertIn(EXACT_SETUP, setup_block)

    def test_parser_toolchain_owners_trigger_every_consumer_workflow(self) -> None:
        required_paths = (
            ".github/actions/setup-nim-parser-toolchain/**",
            "scripts/build-nim-parser.sh",
            "crates/alopex-sql/**",
        )
        for workflow_name in ("alopex-py.yml", "alopex-cli.yml"):
            with self.subTest(workflow=workflow_name):
                workflow = self.workflow(workflow_name)
                for required_path in required_paths:
                    self.assertGreaterEqual(
                        workflow.count(required_path),
                        2,
                        f"{required_path} must trigger push and pull_request",
                    )

    def test_signal_harness_captures_status_and_rejects_unexpected_exit(self) -> None:
        workflow = self.workflow("alopex-cli.yml")
        signal_step = workflow.split(
            "- name: Test Ctrl-C signal handling", maxsplit=1
        )[1].split("# S3 compatibility test with MinIO", maxsplit=1)[0]

        self.assertIn("trap cleanup_signal_test EXIT", signal_step)
        self.assertIn('rm -f -- "$SQL_FILE"', signal_step)
        self.assertIn(
            "set +e\n          wait \"$PID\" 2>/dev/null\n"
            "          EXIT_CODE=$?\n          set -e",
            signal_step,
        )
        self.assertNotIn('[[ "$EXIT_CODE" -eq 1 ]]', signal_step)
        self.assertIn("seq 1 100", signal_step)
        self.assertNotIn("seq 1 1000", signal_step)
        self.assertNotIn("seq 1 5000", signal_step)
        self.assertNotIn("seq 1 10000", signal_step)
        self.assertNotIn("seq 1 20000", signal_step)
        self.assertNotIn("seq 1 50000", signal_step)
        self.assertIn('echo "FAIL: Unexpected exit code: $EXIT_CODE" >&2', signal_step)
        self.assertIn("exit 1", signal_step)

    def test_exact_nim_install_does_not_depend_on_one_download_origin(self) -> None:
        action = (WORKFLOW_DIR.parent / "actions/setup-nim-parser-toolchain/action.yml").read_text(
            encoding="utf-8"
        )
        self.assertNotIn("jiro4989/setup-nim-action", action)
        self.assertIn('run: bash "${{ github.action_path }}/install_nim.sh"', action)
        cache_step = action.split("- name: Restore exact Nim 2.2.10 from the Actions cache", 1)[1].split(
            "- name: Install exact Nim 2.2.10", 1
        )[0]
        self.assertIn("runner.os != 'Windows'", cache_step)
        self.assertIn("runner.environment == 'github-hosted'", cache_step)
        self.assertIn("uses: actions/cache@v4", cache_step)
        self.assertIn("path: ${{ runner.tool_cache }}/alopex-nim", cache_step)
        self.assertIn("key: alopex-nim-2.2.10-${{ runner.os }}-${{ runner.arch }}-v1", cache_step)
        installer = (WORKFLOW_DIR.parent / "actions/setup-nim-parser-toolchain/install_nim.sh").read_text(
            encoding="utf-8"
        )
        self.assertLess(installer.index("nightlies/releases/download"), installer.index("nim-lang.org/download"))
        self.assertIn('[[ "${actual_sha256}" != "${expected_sha256}" ]]', installer)

    def test_windows_toolchain_bootstrap_uses_pinned_python_archive_path(self) -> None:
        action = (WORKFLOW_DIR.parent / "actions/setup-nim-parser-toolchain/action.yml").read_text(
            encoding="utf-8"
        )
        self.assertIn("runner.os != 'Windows'", action)
        self.assertIn("runner.os == 'Windows'", action)
        self.assertIn('python "${{ github.action_path }}/windows_bootstrap.py"', action)
        bootstrap = (WORKFLOW_DIR.parent / "actions/setup-nim-parser-toolchain/windows_bootstrap.py").read_text(
            encoding="utf-8"
        )
        self.assertIn('URL = "https://nim-lang.org/download/nim-2.2.10_x64.zip"', bootstrap)
        self.assertIn('SHA256 = "fe0686a9b298e5b13d0a983df37e002a8c6320f8b16cc45a51d15cf4046a109f"', bootstrap)
        self.assertIn("source.open(info)", bootstrap)
        self.assertIn('target.open("xb")', bootstrap)
        self.assertIn('"GITHUB_PATH"', bootstrap)

    def test_exact_toolchain_pins_the_immutable_nimble_registry_snapshot(self) -> None:
        action = (WORKFLOW_DIR.parent / "actions/setup-nim-parser-toolchain/setup.sh").read_text(
            encoding="utf-8"
        )
        revision = "b79eaaa3fc65fc473bc9e803445f8f7aef7112a2"
        self.assertIn(f"package_list_revision='{revision}'", action)
        self.assertIn(
            "raw.githubusercontent.com/nim-lang/packages/${package_list_revision}/packages.json",
            action,
        )
        self.assertIn("cp \"${pinned_metadata}\" \"${nimble_dir}/packages_temp.json\"", action)

    def test_nimble_release_list_is_pinned_so_the_seed_never_needs_nim_lang_org(self) -> None:
        action_dir = WORKFLOW_DIR.parent / "actions/setup-nim-parser-toolchain"
        setup = (action_dir / "setup.sh").read_text(encoding="utf-8")
        self.assertIn(
            'cp "${script_dir}/official-nim-releases.snapshot.json" \\\n'
            '    "${nimble_dir}/official-nim-releases.json"',
            setup,
        )
        snapshot = json.loads((action_dir / "official-nim-releases.snapshot.json").read_text(encoding="utf-8"))
        self.assertIsInstance(snapshot, list)
        self.assertIn("2.2.10", [entry["version"] for entry in snapshot])
        self.assertTrue(all(set(entry) == {"version", "speSemanticVersion"} for entry in snapshot))

    def test_v08_gate_exposes_just_built_parser_dll_on_windows(self) -> None:
        workflow = self.workflow("ci.yml")
        stage_offset = workflow.index("name: Stage just-built parser for v0.8 surfaces")
        gate_offset = workflow.index("name: Run v0.8 release gate", stage_offset)
        windows_path_step = workflow[stage_offset:gate_offset]
        self.assertIn("name: Add Nim library to PATH (Windows)", windows_path_step)
        self.assertIn("if: runner.os == 'Windows'", windows_path_step)
        self.assertIn(
            'echo "${GITHUB_WORKSPACE}/${NIM_SQL_PARSER_DIR}" >> "$GITHUB_PATH"',
            windows_path_step,
        )

    def test_v08_gate_uses_the_just_built_parser_instead_of_vendor(self) -> None:
        workflow = self.workflow("ci.yml")
        gate = workflow.split("  v08-release-gate:", maxsplit=1)[1].split(
            "\n  ci-success:", maxsplit=1
        )[0]

        self.assertIn('ALOPEX_NIM_PARSER_ALLOW_LOCAL_BUILD: "1"', gate)
        self.assertIn(
            "NIM_SQL_PARSER_LIB_DIR: ${{ github.workspace }}/crates/alopex-sql/nim-sql-parser",
            gate,
        )
        self.assertIn("name: Stage just-built parser for v0.8 surfaces", gate)
        self.assertIn('(cd "${local_dir}" && sha256sum -c SHA256SUMS)', gate)
        self.assertNotIn('reviewed_dir="${NIM_SQL_PARSER_DIR}/vendor/', gate)

    def test_local_lane_ci_supplies_python_and_rootless_parser_runtime(self) -> None:
        makefile = (REPOSITORY_ROOT / "Makefile").read_text(encoding="utf-8")
        runner = (REPOSITORY_ROOT / "scripts/run-lane-ci.sh").read_text(
            encoding="utf-8"
        )
        parser_build = (REPOSITORY_ROOT / "scripts/build-nim-parser.sh").read_text(
            encoding="utf-8"
        )
        python_build = (REPOSITORY_ROOT / "crates/alopex-py/build.rs").read_text(
            encoding="utf-8"
        )

        self.assertIn("lane-ci test-lane-ci:", makefile)
        self.assertIn("bash scripts/run-lane-ci.sh", makefile)
        self.assertIn('"numpy<2"', runner)
        self.assertIn('export PYO3_PYTHON="${venv_python}"', runner)
        self.assertIn("LD_LIBRARY_PATH", runner)
        self.assertIn('parser_backend="${NIM_PARSER_BACKEND:-docker}"', runner)
        self.assertIn("--userns=keep-id", parser_build)
        self.assertIn('token.starts_with("-Wl,-rpath,")', python_build)

    def test_security_audit_is_fail_closed_with_a_guarded_exception(self) -> None:
        workflow = self.workflow("ci.yml")
        audit_job = workflow.split("  security-audit:", maxsplit=1)[1].split(
            "\n  build:", maxsplit=1
        )[0]

        self.assertNotIn("continue-on-error", audit_job)
        self.assertIn("security: ${{ steps.classify.outputs.security }}", workflow)
        self.assertIn("if: needs.scope.outputs.security == 'true'", audit_job)
        self.assertNotIn("RUSTSEC-2026-0194", audit_job)
        self.assertNotIn("RUSTSEC-2026-0195", audit_job)
        tree_guard = audit_job.index(
            "cargo tree --locked --workspace --all-features --target all --prefix none --format '{p}'"
        )
        # The following anchored grep can inspect every dependency only when
        # Cargo omits the usual tree drawing prefixes.
        self.assertIn("--prefix none --format '{p}'", audit_job)
        audit_step = audit_job.index("name: Run RustSec audit")
        self.assertLess(tree_guard, audit_step)
        self.assertNotIn("--ignore", audit_job)
        self.assertIn(
            "cargo install cargo-audit --version 0.22.2 --locked", audit_job
        )
        self.assertIn(
            "cargo audit --file Cargo.lock", audit_job
        )
        self.assertNotIn("rustsec/audit-check@", audit_job)
        join = workflow.split("  ci-success:", maxsplit=1)[1]
        self.assertIn("needs.scope.outputs.security", join)
        self.assertIn("needs['security-audit'].result }}\" != \"success", join)

    def test_ci_tools_preserve_versions_and_verify_public_asset_bytes(self) -> None:
        workflow = self.workflow("ci.yml")
        self.assertIn(
            "uses: alopex-db/alopex/.github/actions/cargo-deny@"
            "1ac106371815254e11fd6ac20add3494edd3a52f", workflow
        )
        self.assertNotIn("uses: ./.github/actions/cargo-deny", workflow)
        action = REPOSITORY_ROOT / ".github/actions/cargo-deny"
        dockerfile = (action / "Dockerfile").read_text(encoding="utf-8")
        self.assertIn("rust:1.85.0-alpine3.20@sha256:f0cef6c65992995b1c7816cb667de95799852e3fbed9d06f95855cbc512a0fd0", dockerfile)
        self.assertIn('ENV deny_version="0.20.2"', dockerfile)
        self.assertIn("releases/download/0.20.2/cargo-deny-0.20.2-x86_64-unknown-linux-musl.tar.gz", dockerfile)
        self.assertIn("9f12ed4c49936e09b48bf862b595cde2fe64fcbd9d74dfacac6131ca824c8d5f", dockerfile)
        downloader = (action / "download.sh").read_text(encoding="utf-8")
        self.assertIn("https://github.com/EmbarkStudios/cargo-deny/releases/download/0.20.2/", downloader)
        self.assertIn("https://api.github.com/repos/*/releases/assets/*", downloader)
        self.assertLess(dockerfile.index("sh /download.sh"), dockerfile.index("tar -xzvf"))
        self.assertIn("https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar", workflow)
        self.assertIn("936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88", workflow)
        self.assertIn("bee4a54f3ee3d4afc347c3240ec2d9e93b075104", workflow)
        for argument in ("command: check bans", "arguments: --all-features --locked",
                         "--hide-inclusion-graph", "--deny unmatched-skip", "--deny unnecessary-skip"):
            self.assertIn(argument, workflow)
        self.assertIn("tlc2.TLC formal/tla/sql/SqlTransactionLifecycle.tla", workflow)

    def test_trusted_guard_checks_reachable_versions_in_the_real_cargo_graph(self) -> None:
        workflow = self.workflow("trusted-security-audit.yml")
        step = workflow.split("- name: Verify rkyv remains unreachable", 1)[1]
        script = textwrap.dedent(step.split("        run: |\n", 1)[1].split("\n      - ", 1)[0])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "src").mkdir()
            (root / "src/lib.rs").touch()
            package = root / "dependency"
            (package / "src").mkdir(parents=True)
            (package / "src/lib.rs").touch()
            for name, version, expected in (("rkyv", "0.7.46", 1), ("rkyv", "0.7.47", 1),
                                            ("rkyv", "0.8.17", 1), ("rkyv-helper", "0.8.17", 0)):
                with self.subTest(name=name, version=version):
                    (package / "Cargo.toml").write_text(
                        f'[package]\nname="{name}"\nversion="{version}"\nedition="2021"\n'
                    )
                    (root / "Cargo.toml").write_text(
                        '[package]\nname="audit-probe"\nversion="1.0.0"\nedition="2021"\n'
                        '[features]\nprobe=["dep:subject"]\n[target."cfg(windows)".dependencies]\n'
                        f'subject={{package="{name}",path="dependency",optional=true}}\n'
                    )
                    subprocess.run(["cargo", "generate-lockfile", "--offline"], cwd=root,
                                   check=True, capture_output=True)
                    result = subprocess.run(["bash", "-c", script], cwd=root, capture_output=True,
                                            env={**os.environ, "RUNNER_TEMP": directory,
                                                 "CARGO_NET_OFFLINE": "true"})
                    self.assertEqual(result.returncode, expected, result.stderr)
                    self.assertIn(f"{name} v{version}",
                                  (root / "alopex-security-dependency-tree.txt").read_text())

    def test_trusted_security_audit_uses_base_controller_and_pr_data_only(self) -> None:
        workflow = self.workflow("trusted-security-audit.yml")
        self.assertIn("pull_request_target:", workflow)
        self.assertIn("branches: [main, integration/v0.8.18-candidate]", workflow)
        checkout = workflow.split("uses: actions/checkout@", 1)[1].split("      - name:", 1)[0]
        self.assertIn("ref: ${{ github.sha }}", checkout)
        self.assertNotIn("github.event.pull_request.", checkout)
        self.assertIn("if grep -Eq '^rkyv v[0-9]'", workflow)
        self.assertIn("types: [opened, synchronize, reopened, ready_for_review, edited]", workflow)
        self.assertIn("contents: read", workflow)
        self.assertNotIn("pull-requests: write", workflow)
        self.assertIn("name: Trusted Security Audit", workflow)
        self.assertNotIn("needs: [scope]", workflow)
        self.assertNotIn("classify-change-scope", workflow)
        self.assertIn("fetch-depth: 0", workflow)
        self.assertIn("persist-credentials: false", workflow)
        self.assertEqual(workflow.count("uses: actions/checkout@"), 1)
        self.assertIn('git fetch --no-tags origin "refs/pull/${PR_NUMBER}/head"', workflow)
        self.assertIn('"$(git rev-parse FETCH_HEAD)" == "${PR_HEAD_SHA}"', workflow)
        self.assertIn('if path != "Cargo.lock" and parts[-1] != "Cargo.toml":', workflow)
        self.assertIn('mode not in (b"100644", b"100755")', workflow)
        self.assertIn('name: Reject local dependencies outside PR data', workflow)
        self.assertIn('if package["source"] is not None:', workflow)
        self.assertIn('if not manifest.is_relative_to(root) or not manifest.is_file():', workflow)
        self.assertIn('name: Select trusted dependency duplication policy', workflow)
        self.assertIn('python3 scripts/release/select_trusted_deny_config.py', workflow)
        self.assertIn('--staged-lock audit-input/Cargo.lock', workflow)
        self.assertIn('--output trusted-deny.toml', workflow)
        self.assertIn('manifest-path: audit-input/Cargo.toml', workflow)
        self.assertIn('arguments: --all-features --locked --config trusted-deny.toml', workflow)
        self.assertIn('uses: EmbarkStudios/cargo-deny-action@3c6349835b2b7b196a839186cb8b78e02f7b5f25', workflow)
        self.assertIn('working-directory: audit-input', workflow)
        self.assertIn("cargo tree --locked --workspace --all-features --target all --prefix none --format '{p}'", workflow)
        self.assertIn('run: cargo audit --file Cargo.lock\n', workflow)
        self.assertNotIn('--ignore RUSTSEC-', workflow)
        self.assertNotIn("continue-on-error", workflow)

    def test_clippy_uses_the_release_msrv_toolchain(self) -> None:
        workflow = self.workflow("ci.yml")
        clippy_job = workflow.split("  clippy:", maxsplit=1)[1].split(
            "\n  test:", maxsplit=1
        )[0]

        self.assertIn("uses: dtolnay/rust-toolchain@1.90.0", clippy_job)
        self.assertNotIn("uses: dtolnay/rust-toolchain@stable", clippy_job)
        self.assertIn(
            "cargo clippy --all-targets --all-features -- -D warnings",
            clippy_job,
        )

    def test_release_verdict_reuses_approved_ci_and_checks_delivery_only(self) -> None:
        workflow = self.workflow("release.yml")
        approval = workflow.split("  ci-gate:", maxsplit=1)[1].split(
            "\n  build-release:", maxsplit=1
        )[0]

        self.assertIn("Approved source evidence", approval)
        self.assertIn("gh run list --workflow ci.yml", approval)
        self.assertNotIn("origin/main", approval)
        self.assertNotIn("git merge-base --is-ancestor", approval)
        for forbidden in (
            "cargo test",
            "cargo clippy",
            "maturin",
            "test-nim-parser.sh",
            "v07_gate.sh",
            "verify-v08-surfaces.sh",
        ):
            self.assertNotIn(forbidden, approval)

    def test_primary_parser_contract_does_not_wait_for_optional_intel(self) -> None:
        process = self.workflow("release-process.yml")
        parser_host = process.split("  parser-host:", 1)[1].split("  parser-manifest:", 1)[0]
        parser_manifest = process.split("  parser-manifest:", 1)[1].split("  state-model:", 1)[0]
        self.assertNotIn("macos-15-intel", parser_host)
        for target in ("x86_64-unknown-linux-gnu", "aarch64-apple-darwin",
                       "x86_64-pc-windows-msvc"):
            self.assertIn(target, parser_host)
        self.assertIn('test "${#records[@]}" -eq 3', parser_manifest)

    def test_release_process_changes_have_a_short_dedicated_lane(self) -> None:
        process = self.workflow("release-process.yml")
        parity = self.workflow("parity-harness.yml")
        ci = self.workflow("ci.yml")
        compatibility = self.workflow("compatibility.yml")
        stress = self.workflow("stress-tests.yml")

        for path in (
            ".github/workflows/**",
            "scripts/release/**",
            "formal/release-report/**",
        ):
            self.assertIn(path, process)
            self.assertIn(path, compatibility)
        scope = (REPOSITORY_ROOT / "scripts/ci/classify-change-scope.sh").read_text()
        self.assertIn("bash scripts/ci/classify-change-scope.sh", ci)
        for path in (
            ".github/workflows/*",
            "scripts/release/*",
            "formal/release-report/*",
        ):
            self.assertIn(path, scope)
        self.assertIn("name: Change scope", ci)
        self.assertIn("needs: [scope]", ci)
        self.assertIn("needs.scope.outputs.production == 'true'", ci)
        self.assertIn("Scoped non-product verification passed", ci)
        self.assertIn("paths-ignore:", compatibility)
        self.assertIn("python -m unittest discover -s scripts/release/tests", process)
        self.assertNotIn("cargo test", process)
        self.assertNotIn("pull_request:", stress)
        self.assertNotIn("release-process-contract:", ci)
        self.assertIn("scripts/parity/*", scope)
        self.assertIn("crates/alopex-core/**", compatibility.split("  pull_request:", 1)[1])
        self.assertGreaterEqual(parity.count("scripts/parity/**"), 2)
        self.assertIn("scripts.parity.test_compat_fixture_contract", parity)
        self.assertNotIn("cargo test", parity)

    def test_hnsw_harness_contract_is_scoped_and_joined_without_raw_logs(self) -> None:
        workflow = self.workflow("ci.yml")
        scope = (REPOSITORY_ROOT / "scripts/ci/classify-change-scope.sh").read_text()
        job = workflow.split("  hnsw-contract:", maxsplit=1)[1].split(
            "\n  fmt:", maxsplit=1
        )[0]
        join = workflow.split("  ci-success:", maxsplit=1)[1]

        self.assertIn("hnsw_contract: ${{ steps.classify.outputs.hnsw_contract }}", workflow)
        self.assertIn("scripts/performance/issue681_*", scope)
        self.assertIn("scripts/performance/tests/test_issue681_*", scope)
        self.assertIn("scripts/performance/phase_rss.py", scope)
        self.assertIn("if: needs.scope.outputs.hnsw_contract == 'true'", job)
        self.assertIn("timeout-minutes: 5", job)
        self.assertIn("-p 'test_issue681_*.py'", job)
        self.assertIn("-p 'test_phase_rss.py'", job)
        self.assertIn('>"${private_log}" 2>&1', job)
        self.assertNotIn("upload-artifact", job)
        self.assertIn("needs['hnsw-contract'].result", join)
        self.assertIn("Required HNSW contract did not pass", join)

    def test_workflows_do_not_clone_an_unpinned_chirps_checkout(self) -> None:
        for workflow_path in WORKFLOW_DIR.glob("*.yml"):
            with self.subTest(workflow=workflow_path.name):
                workflow = workflow_path.read_text(encoding="utf-8")
                self.assertNotIn("checkout-chirps.sh", workflow)
                self.assertNotIn("Checkout Chirps dependency", workflow)

        self.assertFalse(
            (WORKFLOW_DIR.parent / "scripts/checkout-chirps.sh").exists()
        )

    def test_self_hosted_linux_jobs_keep_a_private_cargo_home(self) -> None:
        cargo_home = "CARGO_HOME: ${{ github.workspace }}/../.alopex-cargo-home"
        for name in ("ci.yml", "alopex-py.yml", "alopex-cli.yml", "compatibility.yml"):
            with self.subTest(workflow=name):
                workflow = self.workflow(name)
                self.assertIn(cargo_home, workflow)
                self.assertIn(
                    '["self-hosted","Linux","X64","alopex","alopex-ci"]',
                    workflow,
                )
        compatibility = self.workflow("compatibility.yml")
        self.assertIn('mkdir -p "${CARGO_HOME}/bin"', compatibility)
        self.assertIn('echo "${CARGO_HOME}/bin" >> "$GITHUB_PATH"', compatibility)
        self.assertIn(
            "path: ${{ github.workspace }}/../.alopex-cargo-home/registry",
            compatibility,
        )
        self.assertIn(
            "path: ${{ github.workspace }}/../.alopex-cargo-home/git",
            compatibility,
        )
        self.assertIn("compat-registry-v2-", compatibility)
        self.assertIn("compat-git-v2-", compatibility)
        self.assertNotIn("path: ~/.cargo/registry", compatibility)
        self.assertNotIn("path: ~/.cargo/git", compatibility)
        self.assertNotIn("jetli/wasm-pack-action", compatibility)
        self.assertNotIn('echo "$HOME/.cargo/bin" >> "$GITHUB_PATH"', compatibility)
        self.assertIn(
            "c09f971ecaed9a2efc80fdcea7a00ef6b53c7fadc8c57d1f61b53a6aa66b668a",
            compatibility,
        )
        proxy_path = 'echo "${HOME}/.cargo/bin" >> "$GITHUB_PATH"'
        proxy_export = 'export PATH="${HOME}/.cargo/bin:${PATH}"'
        private_path = 'echo "${CARGO_HOME}/bin" >> "$GITHUB_PATH"'
        private_export = 'export PATH="${CARGO_HOME}/bin:${PATH}"'
        fallback = (
            'echo "rust-toolchain will install cargo into the private CARGO_HOME"'
        )
        for name in ("ci.yml", "alopex-py.yml", "alopex-cli.yml"):
            with self.subTest(workflow=name):
                workflow = self.workflow(name)
                path_at = workflow.index(proxy_path)
                export_at = workflow.index(proxy_export)
                cargo_at = workflow.index(
                    'for tool in cargo rustc python3; do "$tool" --version; done'
                )
                self.assertLess(path_at, cargo_at)
                self.assertLess(export_at, cargo_at)
                self.assertLess(workflow.index(private_path), cargo_at)
                self.assertLess(workflow.index(private_export), cargo_at)
                self.assertIn(
                    'echo "rustup cargo proxy is missing: ${HOME}/.cargo/bin/cargo"',
                    workflow,
                )
                self.assertIn(fallback, workflow)
                self.assertNotIn("exit 127", workflow)

    def test_self_hosted_jobs_select_private_rustup_and_pip_homes(self) -> None:
        script = REPOSITORY_ROOT / "scripts/ci/select-runner-homes.sh"
        source = script.read_text(encoding="utf-8")
        self.assertIn('rustup_home="${parent}/.alopex-rustup-home"', source)
        self.assertIn('pip_cache="${parent}/.alopex-pip-cache"', source)
        self.assertNotRegex(source, r"(?m)^(?:export )?HOME=")
        self.assertNotIn("nim-sql-parser", source)
        marker = "bash scripts/ci/select-runner-homes.sh"
        for name in ("ci.yml", "alopex-py.yml", "alopex-cli.yml", "compatibility.yml"):
            workflow = self.workflow(name)
            self.assertIn(marker, workflow)
            lines = workflow.splitlines()
            starts = [
                index for index, line in enumerate(lines)
                if re.match(r"^  [A-Za-z0-9_-]+:\s*$", line)
            ]
            ranges = list(zip(starts, starts[1:] + [len(lines)]))
            for start, end in ranges:
                job = lines[start:end]
                uses_tool = [
                    offset for offset, line in enumerate(job)
                    if "dtolnay/rust-toolchain@" in line or "pip install" in line
                ]
                if not uses_tool:
                    continue
                selectors = [
                    offset for offset, line in enumerate(job) if marker in line
                ]
                self.assertTrue(selectors, lines[start].strip())
                self.assertLess(min(selectors), min(uses_tool), lines[start].strip())
                self.assertTrue(
                    any("actions/checkout@" in line for line in job[:min(selectors)]),
                    lines[start].strip(),
                )
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            workspace = root / "work" / "alopex" / "alopex"
            workspace.mkdir(parents=True)
            env_file = root / "github.env"
            env_file.write_text("", encoding="utf-8")
            base_env = {
                "PATH": os.environ["PATH"],
                "GITHUB_WORKSPACE": str(workspace),
                "GITHUB_ENV": str(env_file),
            }
            hosted = subprocess.run(
                ["bash", str(script)],
                check=False,
                capture_output=True,
                text=True,
                env={**base_env, "RUNNER_ENVIRONMENT": "github-hosted"},
            )
            self.assertEqual(hosted.returncode, 0, hosted.stderr)
            self.assertEqual(env_file.read_text(encoding="utf-8"), "")
            isolated = subprocess.run(
                ["bash", str(script)],
                check=False,
                capture_output=True,
                text=True,
                env={**base_env, "RUNNER_ENVIRONMENT": "self-hosted"},
            )
            self.assertEqual(isolated.returncode, 0, isolated.stderr)
            recorded = env_file.read_text(encoding="utf-8")
            parent = workspace.parent
            self.assertIn(f"RUSTUP_HOME={parent / '.alopex-rustup-home'}\n", recorded)
            self.assertIn(f"PIP_CACHE_DIR={parent / '.alopex-pip-cache'}\n", recorded)
            self.assertTrue((parent / ".alopex-rustup-home").is_dir())
            self.assertTrue((parent / ".alopex-pip-cache").is_dir())
            refused = subprocess.run(
                ["bash", str(script)],
                check=False,
                capture_output=True,
                text=True,
                env={"PATH": os.environ["PATH"], "RUNNER_ENVIRONMENT": "self-hosted"},
            )
            self.assertNotEqual(refused.returncode, 0)


if __name__ == "__main__":
    unittest.main()
