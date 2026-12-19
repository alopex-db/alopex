"""Native verification must attest the tools it actually asks the builders to use."""

import os
from pathlib import Path
import shutil
import tempfile
import unittest

from scripts.ci.local_tool_identity import parser_tool, pin_parser_tools, rust_tools


class NativeToolIdentityTests(unittest.TestCase):
    def test_requested_rust_toolchain_and_shadow_compiler(self):
        if not shutil.which("rustup"):
            self.skipTest("rustup unavailable")
        env = dict(os.environ, RUSTUP_TOOLCHAIN="stable")
        actual = rust_tools(env)
        self.assertIn("rustc", actual)
        self.assertTrue(Path(actual["rustc"]["executable"]).is_file())
        with tempfile.TemporaryDirectory() as directory:
            shadow = Path(directory) / "rustc"
            shadow.write_text("#!/bin/sh\nexec /usr/bin/true\n")
            shadow.chmod(0o755)
            env["PATH"] = directory + os.pathsep + env["PATH"]
            with self.assertRaisesRegex(ValueError, "rustc does not select"):
                rust_tools(env)

    def test_parser_probe_uses_builders_pinned_executables(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("nim", "nimble"):
                tool = root / name
                tool.write_text(f"#!/bin/sh\necho pinned-{name}\n")
                tool.chmod(0o755)
            env = dict(os.environ, NIM_PARSER_BACKEND="host", PATH=directory + os.pathsep + os.environ["PATH"])
            pin_parser_tools(env)
            for name in ("nim", "nimble"):
                self.assertEqual(env[f"ALOPEX_{name.upper()}_BIN"], str(root / name))
            other = root / "other-nim"
            other.write_text("#!/bin/sh\necho wrong-nim\n")
            other.chmod(0o755)
            env["NIM_BIN"] = str(other)
            self.assertEqual(parser_tool("nim", env)["version"], "pinned-nim")
            env["ALOPEX_NIM_BIN"] = str(other)
            self.assertEqual(parser_tool("nim", env)["version"], "wrong-nim")
