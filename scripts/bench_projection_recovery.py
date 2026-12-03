#!/usr/bin/env python3
"""Run each synthetic recovery case as a fresh process; emit comparable JSONL."""
import argparse
import json
import os
import platform
from pathlib import Path
import subprocess
import sys
import tempfile
import time


def disk_usage(root):
    # Hard-linked RocksDB checkpoints share blocks.
    seen = set()
    total = 0
    for base, _, files in os.walk(root):
        for name in files:
            try:
                info = (Path(base) / name).stat()
            except FileNotFoundError:
                continue
            key = (info.st_dev, info.st_ino)
            if key not in seen:
                total += info.st_blocks * 512
                seen.add(key)
    return total


def run(binary, args, repeat, mode, copies):
    with tempfile.TemporaryDirectory() as root, tempfile.TemporaryFile() as log:
        env = dict(os.environ, TMPDIR=root, PROJECTION_BENCH_MODE=mode,
                   PROJECTION_BENCH_ROWS=str(args.rows), PROJECTION_BENCH_COPIES=str(copies))
        proc = subprocess.Popen([binary, "--ignored", "--exact", "measure_projection_recovery",
                                 "--nocapture"], stdout=log, stderr=subprocess.STDOUT, env=env)
        start = time.monotonic()
        peak_disk = 0
        timed_out = False
        while True:
            pid, status, usage = os.wait4(proc.pid, os.WNOHANG)
            if pid:
                proc.returncode = os.waitstatus_to_exitcode(status)
                break
            peak_disk = max(peak_disk, disk_usage(root))
            if time.monotonic() - start > args.timeout and not timed_out:
                timed_out = True
                proc.kill()
            time.sleep(0.02)
        log.seek(0)
        output = log.read().decode(errors="replace")
        records = [json.loads(line.removeprefix("RECOVERY_RESULT "))
                   for line in output.splitlines() if line.startswith("RECOVERY_RESULT ")]
        ok = proc.returncode == 0 and len(records) == 1 and not timed_out
        metrics = records[0] if ok else {"error": output[-1600:], "timeout": timed_out}
        metrics.update(mode=mode, copies=copies, repeat=repeat, ok=ok,
                       trial_cpu_seconds=usage.ru_utime + usage.ru_stime,
                       trial_peak_rss_bytes=usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
                       sampled_trial_peak_disk_bytes=peak_disk)
        print(json.dumps(metrics), flush=True)
        return ok


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, help="compiled projection_sets test executable")
    parser.add_argument("--rows", type=int, default=512)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--copies", type=int, nargs="+", default=[1, 2])
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()
    if (not 8 <= args.rows <= 262144 or not 1 <= args.repeats <= 100 or args.timeout < 1
            or any(not 1 <= n <= 8 for n in args.copies)):
        parser.error("invalid benchmark bounds")
    if sys.platform not in ("darwin", "linux"):
        parser.error("resource accounting requires macOS or Linux")
    binary = str(Path(args.binary).resolve(strict=True))
    print(json.dumps(dict(system=platform.platform(), arch=platform.machine(), cpus=os.cpu_count(),
                          revision=subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
                          cache="fresh process and destinations; OS cache uncontrolled",
                          object_store="in-memory", rows_in_large_partition=args.rows)), flush=True)
    passed = True
    for repeat in range(args.repeats):
        modes = ["build", "restore", "reopen"]
        for copies in args.copies:
            for mode in modes[repeat % 3:] + modes[:repeat % 3]:
                passed &= run(binary, args, repeat + 1, mode, copies)
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
