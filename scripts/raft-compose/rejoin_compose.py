"""Same-container restart for the isolated fixed-read fixture only."""
import json
import shlex
import subprocess

import fixed_read as f
from fixed_overlap import check


# The marker is in this container's writable layer, outside the named DB volume.
# The Rust member independently checks the existing DBs, shard and epoch.
BOOT = """if test -e /tmp/fixed-started; then
    cd /var/lib/raft
    test -f serving.json
    test ! -e rejoin.json
    rm serving.json
    export FIXED_REOPEN=1
else
    touch /tmp/fixed-started
fi
exec """


def check_restart(before, stopped, after):
    for field in ("container", "volume"):
        check(before[field] and before[field] == stopped[field] == after[field], field)
    check(before["running"] and after["running"] and not stopped["running"]
          and stopped["exit"] == 137 and not stopped["oom"]
          and before["started"] == stopped["started"] != after["started"],
          "expected SIGKILL and a new start in the same container")
    check(len(before["db"]) == 2 and before["db"] == after["db"], "DB directories changed")


class RejoinCompose(f.ManagedCompose):
    def configure(self, root, member):
        super().configure(root, member)
        path = root / "fixed-compose.json"
        overlay = json.loads(path.read_text())
        for name, shard, _ in f.MEMBERS:
            if shard == 7:
                service = overlay["services"][name]
                service["entrypoint"] = ["/bin/sh", "-ec", BOOT + shlex.join(service["entrypoint"])]
        path.write_text(json.dumps(overlay))
        self.stops = {}

    def sample(self, name):
        cid = self.ids[name]
        info, = json.loads(subprocess.check_output(["docker", "inspect", cid], timeout=10))
        state = info["State"]
        volume, = [m["Name"] for m in info["Mounts"]
                   if m["Type"] == "volume" and m["Destination"] == "/var/lib/raft"]
        check(info["Id"] == cid and volume == f"{self.project}_data-{name}", "foreign storage")
        result = dict(container=cid, volume=volume, started=state["StartedAt"],
                      running=state["Running"], exit=state["ExitCode"], oom=state["OOMKilled"])
        if result["running"]:
            result["db"] = self.compose("exec", "-T", name, "stat", "-c", "%d:%i",
                                        "/var/lib/raft/data/raft.db", "/var/lib/raft/data/state.db",
                                        text=True, capture_output=True, timeout=10).stdout.splitlines()
        return result

    def kill(self, name):
        before = self.sample(name)
        check(before["running"], name)
        super().kill(name)
        stopped = self.sample(name)
        check(not stopped["running"] and stopped["exit"] == 137 and not stopped["oom"], stopped)
        self.stops[name] = before, stopped

    def restart_voter(self, name):
        before, stopped = self.stops.pop(name)
        self.compose("start", name, timeout=20)
        after = self.sample(name)
        check_restart(before, stopped, after)
        # exec replaces the shell. PID 1 is local to each container. StartedAt
        # and a freshly created rejoin record distinguish the two lifetimes.
        return dict(before=before, stopped=stopped, after=after, new_pid=1)

    def rejoin(self, name):
        result = self.compose("exec", "-T", name, "sh", "-ec",
                              "if test -f /var/lib/raft/rejoin.json; then cat /var/lib/raft/rejoin.json; fi",
                              capture_output=True, text=True, timeout=5)
        return json.loads(result.stdout) if result.stdout else None
