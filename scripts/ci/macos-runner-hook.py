"""Installed beside the runner; invoke with 'start' or 'finish' from a job hook."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys


def reclaim(root, phase):
    config = json.loads((root / ".runner").read_text(encoding="utf-8-sig"))
    if config["agentName"] != (root / ".alopex-hook-owner").read_text().strip():
        raise RuntimeError("Unexpected runner")
    work = root / config["workFolder"]
    if not work.is_absolute() or work.resolve() != work or work == root or work.parent != root:
        raise RuntimeError("Unexpected work folder")
    before = shutil.disk_usage(work).free
    mount = work / "_alopex_job"
    image = root / "alopex-job.sparseimage"
    if os.path.ismount(mount):
        subprocess.run(["hdiutil", "detach", str(mount)], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if image.exists():
        image.unlink()
    # Only the runner's repository checkout and isolated job cache are disposable.
    for name in ("alopex", "_alopex_job"):
        directory = work / name
        if directory.is_symlink():
            directory.unlink()
        elif directory.exists():
            shutil.rmtree(directory)
    after = shutil.disk_usage(work).free
    with (root / "alopex-capacity.jsonl").open("a") as log:
        print(json.dumps(dict(run=os.getenv("GITHUB_RUN_ID"), phase=phase,
                              before=before, after=after)), file=log)
    if phase == "start" and after < 64 * 1024**3:
        raise RuntimeError("Insufficient space for build")

    if phase == "start":
        # The runner creates its checkout directory before invoking the hook.
        (work / "alopex" / "alopex").mkdir(parents=True)
        mount.mkdir()
        subprocess.run(["hdiutil", "create", "-size", "40g", "-type", "SPARSE",
                        "-fs", "APFS", "-volname", "AlopexJob", str(image)], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        subprocess.run(["hdiutil", "attach", "-nobrowse", "-mountpoint",
                        str(mount), str(image)], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


if __name__ == "__main__":
    if sys.argv[1:] not in (["start"], ["finish"]):
        raise SystemExit("Expected start or finish")
    reclaim(Path(__file__).resolve().parent, sys.argv[1])
