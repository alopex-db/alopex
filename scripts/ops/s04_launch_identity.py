"""Check the system manager's launch record for a directly connected daemon."""
import json
from pathlib import Path
import re
import subprocess


def check_record(peer, unit, journal, boot):
    """Only accept peer PID, root identity and executable in one service invocation."""
    pid = peer.get("pid")
    invocation = unit.get("InvocationID", "")
    if not (peer.get("pid_lifecycle") == "stable" and peer.get("peer_pidfd") == "bound"
            and type(pid) is int and pid > 1 and peer.get("uid") == 0
            and unit.get("Id") == "docker.service" and unit.get("ActiveState") == "active"
            and unit.get("MainPID") == unit.get("ExecMainPID") == str(pid)
            and re.fullmatch("[0-9a-f]{32}", invocation)):
        return False
    expected = {"_PID": str(pid), "_UID": "0", "_SYSTEMD_UNIT": "docker.service",
                "_SYSTEMD_INVOCATION_ID": invocation, "_BOOT_ID": boot,
                "_EXE": "/usr/bin/dockerd"}
    return any(all(row.get(k) == v for k, v in expected.items()) for row in journal)


def _observe(peer):
    keys = "Id,ActiveState,MainPID,ExecMainPID,InvocationID"
    def unit():
        result = subprocess.check_output(
            ["/usr/bin/systemctl", "show", "docker.service", "--property=" + keys],
            stderr=subprocess.DEVNULL, text=True, timeout=5)
        return dict(line.split("=", 1) for line in result.splitlines() if "=" in line)
    before = unit()
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip().replace("-", "")
    if before.get("MainPID") != str(peer.get("pid")):
        return False
    result = subprocess.check_output(
        ["/usr/bin/journalctl", "--boot", "--no-pager", "--quiet", "-n", "8",
         "--output=json", "--output-fields=_PID,_UID,_SYSTEMD_UNIT,_SYSTEMD_INVOCATION_ID,_BOOT_ID,_EXE",
         "_SYSTEMD_INVOCATION_ID=" + before.get("InvocationID", ""),
         "_EXE=/usr/bin/dockerd", "_PID=" + str(peer["pid"])], stderr=subprocess.DEVNULL, timeout=5)
    return before == unit() and check_record(peer, before,
        [json.loads(line) for line in result.splitlines()], boot)


def observe(peer):
    try:
        return _observe(peer)
    except (OSError, ValueError, subprocess.SubprocessError):
        return False
