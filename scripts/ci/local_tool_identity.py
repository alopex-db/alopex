"""Resolve the real native tools used by local verification."""

import hashlib
import os
from pathlib import Path
import shutil
import subprocess


def _output(argv, env):
    return subprocess.check_output(argv, env=env, text=True).strip()


def _digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def parser_tool(name, env):
    candidate = env.get(f"ALOPEX_{name.upper()}_BIN") or name
    if "/" not in candidate:
        candidate = shutil.which(candidate, path=env.get("PATH"))
    if not candidate:
        raise ValueError(f"{name} is required")
    if name == "nim" and "/.asdf/shims/" in str(candidate):
        candidate = _output(["asdf", "which", "nim"], env)
    path = Path(candidate).resolve(strict=True)
    if name == "nimble" and path.parent.name == "shim":
        sibling = path.parent.parent / "bin" / path.name
        if sibling.is_file():
            path = sibling.resolve(strict=True)
    if not path.is_file() or not os.access(path, os.X_OK):
        raise ValueError(f"{name} is not executable")
    return {"executable": str(path), "sha256": _digest(path),
            "version": _output([str(path), "--version"], env)}


def pin_parser_tools(env):
    if env.get("NIM_PARSER_BACKEND") != "host":
        return
    for name in ("nim", "nimble"):
        env[f"ALOPEX_{name.upper()}_BIN"] = parser_tool(name, env)["executable"]


def rust_tools(env):
    toolchain = env.get("RUSTUP_TOOLCHAIN")
    if not toolchain:
        raise ValueError("an explicit Rust toolchain is required")
    rustup = shutil.which("rustup", path=env.get("PATH"))
    if not rustup:
        raise ValueError("rustup is required")
    shim = Path(rustup).resolve(strict=True)
    result = {}
    for name, flags in (("cargo", ("--version",)), ("rustc", ("-vV",))):
        selected = shutil.which(name, path=env.get("PATH"))
        if not selected:
            raise ValueError(f"{name} is required")
        actual = Path(selected).resolve(strict=True)
        expected = Path(_output([rustup, "which", name, "--toolchain", toolchain], env)).resolve(strict=True)
        if actual not in (shim, expected):
            raise ValueError(f"{name} does not select requested Rust toolchain")
        version = _output([selected, *flags], env)
        if version != _output([rustup, "run", toolchain, name, *flags], env):
            raise ValueError(f"{name} resolves to another Rust toolchain")
        result[name] = {"executable": str(expected), "sha256": _digest(expected),
                        "version": version}
    return result
