"""Preflight installed public payload against pinned distribution bytes; no build."""

import hashlib
import subprocess
import zipfile
from pathlib import Path


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def verify(wheel, expected, native, version=None):
    if sha(wheel) != expected:
        raise ValueError("wheel digest mismatch")
    with zipfile.ZipFile(wheel) as z:
        if version is not None:
            from email.parser import BytesParser

            metadata = [n for n in z.namelist() if n.endswith(".dist-info/METADATA")]
            if (
                len(metadata) != 1
                or BytesParser().parsebytes(z.read(metadata[0])).get("Version")
                != version
            ):
                raise ValueError("distribution version mismatch")
        names = [
            n
            for n in z.namelist()
            if n.startswith("alopex/_alopex.") and n.endswith((".so", ".pyd"))
        ]
        if len(names) != 1:
            raise ValueError("native member missing/ambiguous")
        if hashlib.sha256(z.read(names[0])).hexdigest() != sha(native):
            raise ValueError("imported native differs from wheel")
        site = Path(native).parent.parent
        for name in z.namelist():
            if name.endswith(("/", ".dist-info/RECORD")):
                continue
            parts = Path(name).parts
            if Path(name).is_absolute() or ".." in parts:
                raise ValueError("unsafe wheel payload path")
            target = site / name
            if (
                target.is_symlink()
                or not target.is_file()
                or target.read_bytes() != z.read(name)
            ):
                raise ValueError("installed payload differs from wheel")
    return {"wheel_sha256": expected, "native_sha256": sha(native)}


def imported_native(python):
    return subprocess.check_output(
        [str(python), "-I", "-c", "import alopex._alopex as n; print(n.__file__)"],
        text=True,
    ).strip()
