#!/usr/bin/env python3
"""Run a fresh loopback temporal service and Go workload. Pass Go flags after --."""
import argparse
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import time


ROOT = Path(__file__).resolve().parents[1]


def environment(args, home):
    env = dict(PATH=os.environ.get("PATH", os.defpath), HOME=home, GOENV="off",
               GOTOOLCHAIN="local", GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1",
               GIT_OPTIONAL_LOCKS="0", GIT_CEILING_DIRECTORIES=str(ROOT.parent))

    def output(*cmd):
        try:
            return subprocess.check_output(cmd, cwd=ROOT, env=env, text=True,
                                           stderr=subprocess.DEVNULL, timeout=5).strip()
        except (OSError, subprocess.SubprocessError):
            return None

    try:
        if sys.platform == "darwin":
            memory = int(output("sysctl", "-n", "hw.memsize") or 0)
        else:
            memory = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
    except (ValueError, OSError):
        memory = 0
    status = output("git", "status", "--porcelain")
    return dict(platform=sys.platform, kernel=os.uname().release, arch=os.uname().machine,
                logical_cpus=os.cpu_count(), physical_memory_bytes=memory if memory > 0 else None,
                python=sys.version.split()[0], go=output("go", "version"),
                rustc=output("rustc", "--version"), revision=output("git", "rev-parse", "HEAD"),
                dirty=None if status is None else bool(status), build_profile=args.build_profile,
                client_args=args.flags, profile_commits=args.profile_commits, watch_stalls=args.watch_stalls)


class Child:
    """Reap only this PID. Popen.poll/wait/terminate can consume its wait4 accounting."""

    def __init__(self, command, directory, name, resources):
        self.name = name
        self.resources = resources
        self.log = Path(directory) / (name + ".out")
        with self.log.open("wb") as out:
            self.wall_start = time.time()
            self.start = self.last_poll = time.monotonic()
            self.clock_gap = self.max_poll = 0.0
            self.poll_gaps = {}
            self.proc = subprocess.Popen(command, stdout=out, cwd=directory)

    def finished(self):
        if self.proc.returncode is None:
            # The workload's monotonic clock may stop during host sleep.
            # Check for wall-clock discontinuities from the parent process
            # without changing the client's schedule or either timeout.
            now = time.monotonic()
            wall = time.time() - self.wall_start
            self.clock_gap = max(self.clock_gap, abs(wall - (now - self.start)))
            self.max_poll = max(self.max_poll, now - self.last_poll)
            # Keep the largest gap between 5 ms polls per elapsed second.
            # This independent signal can show overlapping pauses, not their
            # cause. Bound storage even if the runner timeout is extended.
            if self.name == "client":
                second = int(now - self.start)
                gap_ns = round((now - self.last_poll) * 1e9)
                if second < 8192 and (second not in self.poll_gaps or
                                      gap_ns > self.poll_gaps[second]["gap_ns"]):
                    self.poll_gaps[second] = dict(end_unix_ns=round((self.wall_start + wall) * 1e9),
                                                  gap_ns=gap_ns)
            self.last_poll = now
            pid, status, usage = os.wait4(self.proc.pid, os.WNOHANG)
            if not pid:
                return False
            self.proc.returncode = os.waitstatus_to_exitcode(status)
            elapsed = now - self.start
            cpu = usage.ru_utime + usage.ru_stime
            self.resources[self.name] = dict(
                exit_code=self.proc.returncode, elapsed_s=elapsed, wall_elapsed_s=wall,
                max_clock_divergence_s=self.clock_gap, max_poll_gap_s=self.max_poll,
                user_cpu_s=usage.ru_utime, system_cpu_s=usage.ru_stime,
                cpu_s=cpu, cpu_s_per_elapsed_s=cpu / elapsed,
                peak_rss_bytes=usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024))
            if self.poll_gaps:
                self.resources[self.name]["poll_gaps"] = list(self.poll_gaps.values())
        return True

    def pause(self, milliseconds):
        """Positive control on just this runner's child, before wait4 reaps it."""
        start = time.monotonic()
        try:
            os.kill(self.proc.pid, signal.SIGSTOP)
            time.sleep(milliseconds / 1000)
        finally:
            os.kill(self.proc.pid, signal.SIGCONT)
        return time.monotonic() - start

    def stop(self):
        if self.finished():
            return
        deadline = time.monotonic() + 2
        try:
            os.kill(self.proc.pid, signal.SIGTERM)
            while not self.finished():
                if time.monotonic() >= deadline:
                    os.kill(self.proc.pid, signal.SIGKILL)
                    break
                time.sleep(0.005)
        except ProcessLookupError:
            pass
        while not self.finished():
            time.sleep(0.005)


def read_watch(path):
    # Completed lines only. The observer can be partway through the last
    # write. The service emits at most 8192 windows, with at most 201
    # samples in a window. Never wait on the monitor to drain the workload.
    windows = []
    with path.open("rb") as stream:
        stream.readline(128)
        while line := stream.readline(32769):
            if len(line) > 32768 or len(windows) >= 8192:
                raise ValueError("watch output exceeds limits")
            if not line.endswith(b"\n"):
                break
            window = json.loads(line)
            if (not isinstance(window, dict) or not isinstance(window.get("samples"), list)
                    or len(window["samples"]) > 201):
                raise ValueError("invalid writer samples")
            windows.append(window)
    return windows


def run(args, directory, report):
    deadline = time.monotonic() + args.timeout
    resources = report["resources"]
    server_args = [args.server, Path(directory) / "db"]
    if args.profile_commits:
        server_args.append("--profile-commits")
    if args.watch_stalls:
        server_args.append("--watch-stalls")
    server = Child(server_args, directory, "server", resources)
    client = None
    try:
        while not server.finished():
            if time.monotonic() >= deadline:
                raise TimeoutError("workload deadline exceeded")
            if client is None:
                with server.log.open("rb") as stream:
                    line = stream.readline(128)
                if line.endswith(b"\n") or len(line) == 128:
                    match = re.fullmatch(rb"http://127\.0\.0\.1:([0-9]{1,5})\n", line)
                    if not match or not 1 <= int(match[1]) <= 65535:
                        raise ValueError("expected a loopback endpoint from the Rust service")
                    endpoint = line.decode().strip()
                    client = Child([args.client, "-endpoint", endpoint, *args.flags],
                                   directory, "client", resources)
            elif client.finished():
                try:
                    workload = json.loads(client.log.read_bytes())
                    if not isinstance(workload, dict):
                        raise ValueError("expected a JSON object from the Go client")
                    report["workload"] = workload
                    if args.watch_stalls:
                        report["watch"] = read_watch(server.log)
                except ValueError as exc:
                    report["error"] = str(exc)
                if args.pause_process and "pause" not in report:
                    report["error"] = "client finished before the requested pause"
                return client.proc.returncode or int("error" in report)
            elif args.pause_process and "pause" not in report:
                since_start = time.monotonic() - client.start
                if since_start >= args.pause_at_ms / 1000:
                    child = client if args.pause_process == "client" else server
                    report["pause"] = dict(process=child.name, after_client_start_s=since_start,
                                           requested_ms=args.pause_ms, elapsed_s=child.pause(args.pause_ms))
            time.sleep(0.005)
        report["error"] = "service exited before workload completion"
        return server.proc.returncode or 1
    finally:
        if client is not None:
            client.stop()
        server.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=ROOT / "target/release/examples/temporal_http")
    parser.add_argument("--client", type=Path, default=ROOT / "target/temporal-mixed")
    parser.add_argument("--build-profile", default="release")
    parser.add_argument("--timeout", type=int, default=180, help="total run deadline in seconds")
    parser.add_argument("--profile-commits", action="store_true",
                        help="enable DB-local RocksDB statistics for traced WAL sync measurements")
    parser.add_argument("--watch-stalls", action="store_true",
                        help="sample only the benchmark writer and Rust wakeup gaps")
    parser.add_argument("--pause-process", choices=("client", "server"),
                        help="diagnostic only: suspend this child once, then resume it")
    parser.add_argument("--pause-at-ms", type=int, default=2000,
                        help="pause offset from Go process start, including ingestion")
    parser.add_argument("--pause-ms", type=int, default=40, help="diagnostic hold time (1..1000 ms)")
    parser.add_argument("flags", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.flags[:1] == ["--"]:
        args.flags = args.flags[1:]
    if any(flag.split("=", 1)[0] in ("-endpoint", "--endpoint") for flag in args.flags):
        parser.error("the runner supplies the fresh loopback endpoint")
    if sys.platform not in ("linux", "darwin") or args.timeout < 1:
        parser.error("requires Linux or macOS and a positive timeout")
    if args.watch_stalls and not args.profile_commits:
        parser.error("--watch-stalls requires --profile-commits")
    if args.pause_process and (args.pause_at_ms < 0 or not 1 <= args.pause_ms <= 1000 or
                               args.pause_at_ms + args.pause_ms >= args.timeout * 1000):
        parser.error("invalid diagnostic pause or pause exceeds runner deadline")
    args.server, args.client = args.server.resolve(), args.client.resolve()
    with tempfile.TemporaryDirectory(prefix="temporal-mixed-") as directory:
        report = dict(environment=environment(args, directory), workload=None, resources=dict(
            scope="process lifetimes including setup, ingestion, warm-up, measurement and drain"))
        try:
            code = run(args, directory, report)
        except (OSError, ValueError) as exc:
            report["error"] = str(exc)
            code = 124 if isinstance(exc, TimeoutError) else 1
    print(json.dumps(report))
    return code if code >= 0 else 128 - code


if __name__ == "__main__":
    sys.exit(main())
