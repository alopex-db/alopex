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
    return _journal_matches(pid, invocation, journal, boot)


def _journal_matches(pid, invocation, journal, boot):
    expected = {"_PID": str(pid), "_UID": "0", "_SYSTEMD_UNIT": "docker.service",
                "_SYSTEMD_INVOCATION_ID": invocation, "_BOOT_ID": boot,
                "_EXE": "/usr/bin/dockerd"}
    return any(all(row.get(k) == v for k, v in expected.items()) for row in journal)


def manager_socket_matches(peer, service, socket_unit, endpoint):
    listen = socket_unit.get("Listen", "").removesuffix(" (Stream)")
    return (peer.get("pid") == 1 and peer.get("uid") == 0
            and peer.get("pid_lifecycle") == "stable" and peer.get("peer_pidfd") == "bound"
            and socket_unit.get("Id") == "docker.socket"
            and socket_unit.get("ActiveState") == "active" and socket_unit.get("Accept") == "no"
            and socket_unit.get("Triggers") == "docker.service"
            and "docker.socket" in service.get("TriggeredBy", "").split()
            and socket_unit.get("Listen", "").endswith(" (Stream)")
            and Path(listen).is_absolute() and Path(listen).resolve(strict=True) == endpoint
            and service.get("Id") == "docker.service" and service.get("ActiveState") == "active"
            and service.get("MainPID", "").isdigit() and int(service["MainPID"]) > 1
            and service["MainPID"] == service.get("ExecMainPID")
            and re.fullmatch("[0-9a-f]{32}", service.get("InvocationID", "")) is not None)


def _observe(peer, endpoint):
    keys = "Id,ActiveState,MainPID,ExecMainPID,InvocationID,TriggeredBy"
    def unit(name="docker.service", properties=keys):
        result = subprocess.check_output(
            ["/usr/bin/systemctl", "show", name, "--property=" + properties],
            stderr=subprocess.DEVNULL, text=True, timeout=5)
        return dict(line.split("=", 1) for line in result.splitlines() if "=" in line)
    before = unit()
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip().replace("-", "")
    manager = peer.get("pid") == 1
    if manager:
        def socket_record():
            return unit("docker.socket", "Id,ActiveState,Accept,Triggers,Listen,InvocationID")
        socket_before = socket_record()
        if not manager_socket_matches(peer, before, socket_before, endpoint):
            return "socket_activation_unverified"
    elif before.get("MainPID") != str(peer.get("pid")):
        return "manager_peer" if peer.get("pid") == 1 else "different_peer"
    result = subprocess.check_output(
        ["/usr/bin/journalctl", "--boot", "--no-pager", "--quiet", "-n", "8",
         "--output=json", "--output-fields=_PID,_UID,_SYSTEMD_UNIT,_SYSTEMD_INVOCATION_ID,_BOOT_ID,_EXE",
         "_SYSTEMD_INVOCATION_ID=" + before.get("InvocationID", ""),
         "_EXE=/usr/bin/dockerd", "_PID=" + before["MainPID"]], stderr=subprocess.DEVNULL, timeout=5)
    if before != unit() or (manager and socket_before != socket_record()):
        return "invocation_changed"
    rows = [json.loads(line) for line in result.splitlines()]
    if not rows:
        return "journal_record_missing"
    if manager:
        return "verified" if _journal_matches(int(before["MainPID"]), before["InvocationID"], rows, boot) else "record_mismatch"
    return "verified" if check_record(peer, before, rows, boot) else "record_mismatch"


def observe(peer, endpoint):
    try:
        return _observe(peer, Path(endpoint).resolve(strict=True))
    except (OSError, ValueError, subprocess.SubprocessError):
        return "observation_unavailable"
