"""Gate direct publisher entry points using an explicitly selected controller."""
import os,subprocess
from pathlib import Path
def require_closure(version=None):
 root=Path(os.environ["RELEASE_TRUSTED_CONTROLLER"])
 sha=os.environ["RELEASE_TARGET_SHA"]
 if version is None:version=os.environ["RELEASE_TARGET_VERSION"]
 subprocess.run(["python3",str(root/"scripts/release/live_gate.py"),"--version",version,"--sha",sha],check=True)
