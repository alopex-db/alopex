"""Execute the pinned upstream maturin action under the host storage watchdog."""
from __future__ import annotations

import argparse
import hashlib
import zipfile
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

ACTION_SHA = "e83996d129638aa358a18fbd1dfb82f0b0fb5d3b"
MATURIN_VERSION = "1.14.1"
IMAGE = "quay.io/pypa/manylinux2014_x86_64:latest"
PROFILES = {
    "linux": ("build", "-m crates/alopex-py/Cargo.toml --release --out dist", "x86_64", "auto"),
    "macos": ("build", "-m crates/alopex-py/Cargo.toml --release --auditwheel repair --out dist", "aarch64", ""),
    "windows": ("build", "-m crates/alopex-py/Cargo.toml --release --out dist", "", ""),
    "sdist": ("sdist", "-m crates/alopex-py/Cargo.toml --out dist", "", ""),
}


def output(*command):
    return subprocess.check_output(command, text=True, timeout=30).strip()


def action_environment(kind, owner):
    command, args, target, manylinux = PROFILES[kind]
    env = dict(os.environ)
    env.update({"INPUT_COMMAND": command, "INPUT_ARGS": args, "INPUT_TARGET": target,
                "INPUT_MANYLINUX": manylinux, "INPUT_MATURIN-VERSION": MATURIN_VERSION,
                "INPUT_SCCACHE": "false", "INPUT_CONTAINER": IMAGE if kind == "linux" else "off",
                "INPUT_WORKING-DIRECTORY": "", "INPUT_BEFORE-SCRIPT-LINUX": "",
                "INPUT_HOST-HOME-MOUNT": "", "INPUT_DOCKER-OPTIONS": ""})
    if kind == "linux":
        env["INPUT_DOCKER-OPTIONS"] = (
            f"--name alopex-python-{owner} --label alopex.release-owner={owner} --init"
        )
    return env


def cleanup_docker(workspace, owner, image_was_present):
    name = f"alopex-python-{owner}"
    found = output("docker", "ps", "-aq", "--filter", f"name=^/{name}$")
    if found:
        label = output("docker", "inspect", "--format", '{{index .Config.Labels "alopex.release-owner"}}', name)
        if label != owner:
            raise RuntimeError("refusing to remove a Docker container owned by another run")
        subprocess.run(["docker", "rm", "--force", name], check=True, timeout=30)
    # A killed Docker client can leave a running container and root-owned bind
    # outputs. Remove only our labelled container, then repair only our outputs.
    paths = [workspace / name for name in ("target", "dist")]
    if any(path.is_symlink() for path in paths):
        raise RuntimeError("refusing symlinked Python release outputs")
    existing = [str(path) for path in paths if path.exists()]
    if existing:
        subprocess.run(["sudo", "-n", "chown", "-R", f"{os.getuid()}:{os.getgid()}", "--", *existing],
                       check=True, timeout=60)
    if image_was_present is False and output("docker", "image", "ls", "--quiet", "--no-trunc", IMAGE):
        subprocess.run(["docker", "image", "rm", IMAGE], check=True, timeout=60)


HELPER = "scripts/release/retarget_python_parser_source.py"
SUPPORT = "crates/alopex-sql/build_support.rs"
VENDOR = "crates/alopex-sql/nim-sql-parser/vendor"


def replay_transformation(workspace, sha, manifest):
    """Derive outputs from committed inputs in an isolated directory."""
    def committed(path):
        mode = output("git", "-C", str(workspace), "ls-tree", sha, "--", path).split()[0]
        if mode != "100644":
            raise RuntimeError("unsafe committed transformation input")
        return subprocess.check_output(["git", "-C", str(workspace), "show", sha + ":" + path])
    helper = committed(HELPER)
    names = output("git", "-C", str(workspace), "ls-tree", "-r", "--name-only", sha, "--", VENDOR).splitlines()
    candidates = [p for p in names if re.fullmatch(r"parser-vendor-manifest(?:-v[0-9]+\.[0-9]+\.[0-9]+)?\.json", Path(p).name)]
    if len(candidates) != 1:
        raise RuntimeError("expected one committed vendor manifest")
    vendor = candidates[0]
    committed(vendor)
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        script, support, dest, source = [root / p for p in ('helper.py', 'support.rs', 'vendor.json', 'source.json')]
        script.write_bytes(helper)
        support.write_bytes(committed(SUPPORT))
        source.write_bytes(Path(manifest).read_bytes())
        subprocess.run([sys.executable, str(script), '--manifest', str(source), '--vendor-manifest', str(dest), '--build-support', str(support)], check=True, capture_output=True)
        files = {SUPPORT: support.read_bytes(), vendor: dest.read_bytes()}
    proof = {'helper_sha256': hashlib.sha256(helper).hexdigest(),
             'manifest_sha256': hashlib.sha256(Path(manifest).read_bytes()).hexdigest(),
             'files': {p: hashlib.sha256(raw).hexdigest() for p, raw in files.items()}}
    return files, proof


def source_identity(workspace):
    workspace = Path(workspace)
    sha = output("git", "-C", str(workspace), "rev-parse", "HEAD")
    lock = subprocess.check_output(["git", "-C", str(workspace), "show", "HEAD:Cargo.lock"])
    if (workspace / "Cargo.lock").is_symlink() or (workspace / "Cargo.lock").read_bytes() != lock:
        raise RuntimeError("dirty tracked build lock differs from committed lock")
    identity = {"sha": sha, "tree": output("git", "-C", str(workspace), "rev-parse", "HEAD^{tree}"),
                "lock_sha256": hashlib.sha256(lock).hexdigest()}
    changed = set(output("git", "-C", str(workspace), "diff", "HEAD", "--name-only").splitlines())
    if output('git', '-C', str(workspace), 'ls-files', '--others', '--exclude-standard', '--', VENDOR):
        raise RuntimeError('extra vendor files')
    if output('git', '-C', str(workspace), 'diff', 'HEAD', '--summary'):
        raise RuntimeError('tracked source mode or path changed')
    if changed:
        manifest = Path(os.environ['PARSER_MANIFEST'])
        if not manifest.is_absolute():
            manifest = workspace / manifest
        if manifest.is_symlink():
            raise RuntimeError("symlink parser manifest")
        files, proof = replay_transformation(workspace, sha, manifest)
        expected_changed = {p for p, raw in files.items() if raw != subprocess.check_output(['git', '-C', str(workspace), 'show', sha + ':' + p])}
        if changed != expected_changed:
            raise RuntimeError("dirty tracked source cannot establish provenance")
        for p, raw in files.items():
            path = workspace / p
            if path.is_symlink() or any(parent.is_symlink() for parent in (workspace / Path(p).parents[i] for i in range(len(Path(p).parents)))) or path.read_bytes() != raw:
                raise RuntimeError("transformed source differs from committed helper replay")
        actual = {p.name for p in (workspace / VENDOR).iterdir() if p.name.startswith('parser-vendor-manifest')}
        if actual != {Path(p).name for p in files if p.startswith(VENDOR + '/')}:
            raise RuntimeError("extra vendor manifest")
        identity['transformation'] = proof
    return identity

BUILD_FLAGS = ('RUSTFLAGS', 'CARGO_ENCODED_RUSTFLAGS', 'CARGO_INCREMENTAL',
               'CARGO_PROFILE_RELEASE_DEBUG', 'CARGO_PROFILE_RELEASE_OPT_LEVEL',
               'CARGO_FEATURE_DEBUG_HOOKS', 'ALOPEX_DEBUG_HOOKS')


def parser_identity(workspace):
    manifest = Path(os.environ['PARSER_MANIFEST'])
    if not manifest.is_absolute():
        manifest = workspace / manifest
    envelope_name = manifest.name.replace('parser-vendor-manifest-', 'parser-assets-')
    envelope = manifest.with_name(envelope_name)
    if envelope == manifest:
        raise RuntimeError('unexpected parser manifest name')
    result = {}
    for label, path in (('manifest', manifest), ('envelope', envelope)):
        if path.is_symlink() or not path.is_file():
            raise RuntimeError('unsafe parser provenance input')
        result[label + '_sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
    import parser_asset_manifest as parser
    m = parser.load_canonical_json(manifest, 'parser manifest')
    parser.validate_manifest_shape(m)
    e = parser.load_canonical_json(envelope, 'parser envelope')
    parser.require_exact_keys(e, {'schema', 'alopex_version', 'contract_version', 'source', 'manifest', 'assets'}, 'parser envelope')
    sha = output('git', '-C', str(workspace), 'rev-parse', 'HEAD')
    if (e['schema'] != parser.RELEASE_ENVELOPE_SCHEMA
        or e['source'] != {'tag': 'v' + m['alopex_version'], 'tag_sha': sha}
        or e['alopex_version'] != m['alopex_version']
        or e['contract_version'] != m['contract_version']
        or e['manifest'] != {'filename': manifest.name, 'sha256': result['manifest_sha256'], 'size': manifest.stat().st_size}
        or e['assets'] != [dict(filename=a['archive']['filename'], sha256=a['archive']['sha256'], size=a['archive']['size'], target=a['target']) for a in m['assets']]):
        raise RuntimeError('parser envelope identity mismatch')
    return result


def wheel_inventory(wheel):
    if wheel.is_symlink() or not wheel.is_file():
        raise RuntimeError("unsafe wheel file")
    with zipfile.ZipFile(wheel) as archive:
        names = archive.namelist()
        if len(names) != len(set(names)):
            raise RuntimeError("duplicate wheel member")
        result = []
        for info in sorted(archive.infolist(), key=lambda item: item.filename):
            name = info.filename
            if (not name or name.startswith('/') or '\\' in name or ':' in name
                or any(part in ('', '.', '..') for part in name.rstrip('/').split('/'))
                or (info.external_attr >> 16) & 0o170000 == 0o120000):
                raise RuntimeError("unsafe wheel member")
            result.append({"name": name, "sha256": hashlib.sha256(archive.read(info)).hexdigest()})
        return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kind", choices=PROFILES, required=True)
    parser.add_argument("--cleanup", action="store_true")
    args = parser.parse_args(argv)
    if os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
        raise RuntimeError("bounded maturin requires an isolated GitHub-hosted runner")
    if sys.platform != {"linux": "linux", "macos": "darwin", "windows": "win32", "sdist": "linux"}[args.kind]:
        raise RuntimeError("qualification profile does not match this host")
    workspace = Path(os.environ["GITHUB_WORKSPACE"])
    if not workspace.is_absolute() or Path(os.environ["CARGO_TARGET_DIR"]) != workspace / "target":
        raise RuntimeError("Python release requires the single workspace Cargo target")
    owner = os.environ["GITHUB_RUN_ID"] + "-" + os.environ["GITHUB_RUN_ATTEMPT"]
    if not re.fullmatch(r"[1-9][0-9]*-[1-9][0-9]*", owner):
        raise RuntimeError("invalid run identity")
    directory = workspace / "artifacts/python-release"
    receipt = directory / "maturin.json"
    if args.cleanup:
        if args.kind == "linux" and receipt.is_file():
            record = json.loads(receipt.read_text(encoding="utf-8"))
            if record["owner"] != owner or record["kind"] != args.kind:
                raise RuntimeError("cleanup receipt belongs to another run")
            cleanup_docker(workspace, owner, record["image_was_present"])
        return 0
    action = workspace / ".maturin-action"
    if output("git", "-C", str(action), "rev-parse", "HEAD") != ACTION_SHA:
        raise RuntimeError("unexpected maturin action source")
    subprocess.run(["git", "-C", str(action), "diff", "--exit-code", "HEAD", "--", "dist/index.js", "action.yml"], check=True)
    if not output("node", "--version").startswith("v24."):
        raise RuntimeError("the pinned action requires Node 24")
    directory.mkdir(parents=True, exist_ok=True)
    record = {"owner": owner, "kind": args.kind, "action_sha": ACTION_SHA,
              "maturin_version": MATURIN_VERSION, "source_sha": output("git", "rev-parse", "HEAD"),
              "image_was_present": None, "build_exit": None}
    if args.kind == "linux":
        if sys.platform != "linux":
            raise RuntimeError("manylinux qualification requires Linux")
        if output("docker", "ps", "-aq", "--filter", f"name=^/alopex-python-{owner}$"):
            raise RuntimeError("owned container name already exists; inspect before retry")
        record["image_was_present"] = bool(output("docker", "image", "ls", "--quiet", "--no-trunc", IMAGE))
    receipt.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    command = [sys.executable, str(Path(__file__).with_name("release_storage.py"))]
    if args.kind == "linux":
        command.append("--docker")
    command += ["--log", str(directory / "build.jsonl"), "--additional-bytes",
                "2000000000" if args.kind == "sdist" else "20000000000",
                "--", "node", str(action / "dist/index.js")]
    # Capture inputs before invocation; never infer build success from caller labels.
    try:
        identity = source_identity(workspace)
        if args.kind != "sdist" and list((workspace / "dist").glob("*.whl")):
            raise RuntimeError("remove stale wheels before producer invocation")
        parser_binding = parser_identity(workspace) if args.kind != "sdist" else None
        build_env = action_environment(args.kind, owner)
        result = subprocess.run(command, cwd=workspace, env=build_env)
        record["build_exit"] = result.returncode
        if result.returncode == 0 and args.kind != "sdist":
            if source_identity(workspace) != identity or parser_identity(workspace) != parser_binding:
                raise RuntimeError("source changed during wheel production")
            wheels = []
            for wheel in sorted((workspace / "dist").glob("*.whl")):
                inventory = wheel_inventory(wheel)
                wheels.append({"name": wheel.name, "sha256": hashlib.sha256(wheel.read_bytes()).hexdigest(),
                               "files": inventory})
            if not wheels:
                raise RuntimeError("successful producer emitted no wheels")
            record["producer"] = {"schema": "bounded-maturin-v1", "source": identity, "argv": command,
                                  "parser": parser_binding,
                                  "build_flags": {key: build_env.get(key) for key in BUILD_FLAGS},
                                  "action_inputs": {k: v for k, v in build_env.items() if k.startswith("INPUT_")},
                                  "wheels": wheels}

        return result.returncode
    finally:
        record["cleanup"] = "failure"
        try:
            if args.kind == "linux":
                try:
                    image_ids = output("docker", "image", "ls", "--quiet", "--no-trunc", IMAGE)
                    if image_ids:
                        record["image_identity"] = json.loads(output("docker", "image", "inspect", IMAGE))[0]["RepoDigests"]
                finally:
                    cleanup_docker(workspace, owner, record["image_was_present"])
            record["cleanup"] = "success"
        finally:
            receipt.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    sys.exit(main())
