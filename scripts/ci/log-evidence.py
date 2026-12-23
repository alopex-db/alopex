import glob
import hashlib
import os
import sys
from pathlib import Path
files = sorted(Path(p) for p in glob.glob(os.path.expandvars(sys.argv[1]), recursive=True) if Path(p).is_file())
if not files:
    raise SystemExit("Missing evidence files")
for path in files:
    with path.open("rb") as stream:
        digest = hashlib.sha256()
        for chunk in iter(lambda: stream.read(1048576), b""):
            digest.update(chunk)
    print(path.name, path.stat().st_size, digest.hexdigest())
