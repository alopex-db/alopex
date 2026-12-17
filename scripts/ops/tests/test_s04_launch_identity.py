import unittest
from scripts.ops.s04_launch_identity import check_record


class LaunchIdentityTests(unittest.TestCase):
    def test_only_same_direct_peer_and_invocation(self):
        peer = dict(pid=24, uid=0, pid_lifecycle="stable", peer_pidfd="bound")
        unit = dict(Id="docker.service", ActiveState="active", MainPID="24",
                    ExecMainPID="24", InvocationID="1"*32)
        row = dict(_PID="24", _UID="0", _SYSTEMD_UNIT="docker.service", _EXE="/usr/bin/dockerd",
                   _BOOT_ID="2"*32, _SYSTEMD_INVOCATION_ID="1"*32)
        self.assertTrue(check_record(peer, unit, [row], "2"*32))
        for key in row:
            self.assertFalse(check_record(peer, unit, [dict(row, **{key:"different"})], "2"*32))
        self.assertFalse(check_record(dict(peer, pid=1), unit, [row], "2"*32))
        self.assertFalse(check_record(peer, unit, [], "2"*32))

    def test_manager_needs_named_socket_and_reciprocal_service(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from scripts.ops.s04_launch_identity import manager_socket_matches
        peer = dict(pid=1, uid=0, pid_lifecycle="stable", peer_pidfd="bound")
        service = dict(Id="docker.service", ActiveState="active", MainPID="24",
                       ExecMainPID="24", InvocationID="1"*32, TriggeredBy="docker.socket")
        with TemporaryDirectory() as root:
            endpoint = Path(root).resolve() / "endpoint"
            endpoint.touch()
            unit = dict(Id="docker.socket", ActiveState="active", Accept="no",
                        Triggers="docker.service", Listen=f"{endpoint} (Stream)")
            self.assertTrue(manager_socket_matches(peer, service, unit, endpoint))
            for key in unit:
                self.assertFalse(manager_socket_matches(peer, service, dict(unit, **{key:"other"}), endpoint))
            self.assertFalse(manager_socket_matches(peer, dict(service, TriggeredBy=""), unit, endpoint))
