"""Own the five loopback processes for the paired Rust read-selection test."""
from contextlib import ExitStack
import json
from pathlib import Path
import sys
import tempfile

from fixed_overlap import Native, check
import fixed_read as f


def run(member):
    with ExitStack() as stack:
        root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        cluster = Native(stack, root, member)
        old, before, _ = f.routes(cluster, None, 0)
        voters = {n: i for n, s, i in f.MEMBERS if s == 7}
        others = [name for name in voters if name != old]
        endpoints = [[s, i, cluster.port(n, 7001)] for n, s, i in f.MEMBERS]
        print(json.dumps([voters[old], before["term"], endpoints]), flush=True)

        check(input() == "loss", "expected leader loss")
        cluster.kill(old)
        print("stopped", flush=True)
        winner, after, _ = f.routes(cluster, old, before["term"])
        check(winner in others, winner)
        print(json.dumps([voters[winner], after["term"]]), flush=True)

        check(input() == "minority", "expected quorum loss")
        cluster.kill(next(name for name in others if name != winner))
        print("minority", flush=True)
        check(input() == "done", "expected completion")
        check(cluster.children[winner].poll() is None, "survivor exited")


if __name__ == "__main__":
    run(Path(sys.argv[1]).resolve(strict=True))
