#!/usr/bin/env python3
"""Hold two real managed RPC replies while killing an isolated five-member fixture's leader."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from copy import deepcopy
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from urllib.error import HTTPError

import fixed_read as f


def check(ok, detail):
    if not ok:
        raise RuntimeError(str(detail))


def stop(proc):
    if proc.poll() is None:
        proc.kill()
    proc.wait(timeout=5)


class Native:
    def __init__(self, stack, root, member, *, progress=False, members=f.MEMBERS, raft_relay=None):
        self.members = members
        self.progress = progress
        self.reopened = {}
        self.children, self.ports = {}, {}
        self.stack, self.root, self.member = stack, root, member
        self.state = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="member-state-", dir=root)))
        reserved = {}
        for name, _, _ in self.members:
            for port in (7000, 7001, 7002):
                sock = stack.enter_context(socket.socket())
                sock.bind(("127.0.0.1", 0))
                reserved[name, port] = sock
                self.ports[name, port] = f"127.0.0.1:{sock.getsockname()[1]}"
        self.relays = {}
        if raft_relay:
            voters = [(name, node) for name, shard, node in self.members if shard == 7]
            self.relays = {source: {node: raft_relay(source, dest, self.port(dest, 7000))
                               for dest, node in voters if dest != source} for source, _ in voters}
        for name, _, _ in self.members:
            (self.state / name).mkdir()
            for p in (7000, 7001, 7002):
                reserved[name, p].close()
            self.start(name, reopen=False)

    def start(self, name, reopen):
        _, shard, node = next(row for row in self.members if row[0] == name)
        directory = self.state / name
        peers = {i: self.port(n, 7000) for n, s, i in self.members if s == shard}
        env = dict(os.environ, FIXED_SHARD=str(shard), FIXED_NODE=str(node),
                   FIXED_DIRECTORY=str(directory), FIXED_PEERS=json.dumps(peers),
                   FIXED_RAFT=self.port(name, 7000), FIXED_MANAGED=self.port(name, 7001),
                   FIXED_GRAPH=self.port(name, 7002), FIXED_PROGRESS="1" if self.progress else "0",
                   FIXED_REOPEN="1" if reopen else "0")
        env.pop("FIXED_TEST_RAFT_RELAYS", None)
        if name in self.relays:
            env["FIXED_TEST_RAFT_RELAYS"] = json.dumps(self.relays[name])
        suffix = "-reopened" if reopen else ""
        out = self.stack.enter_context((self.root / f"{name}{suffix}.log").open("w"))
        proc = subprocess.Popen([self.member, "compose_fixed::member", "--exact", "--ignored", "--nocapture"],
                                env=env, stdout=out, stderr=out)
        self.children[name] = proc
        self.stack.callback(stop, proc)

    def restart_voter(self, name):
        check(name in {n for n, shard, _ in self.members if shard == 7}, "restart requires a shard-7 voter")
        prior = self.children[name]
        check(prior.poll() == -9, f"{name} was not stopped by this fixture")
        directory = self.state / name
        before = self.db_identity(name)
        for marker in ("serving.json", "local-progress.json"):
            (directory / marker).unlink(missing_ok=True)
        check(not (directory / "rejoin.json").exists(), "refusing reused rejoin observation")
        self.start(name, reopen=True)
        current = self.children[name]
        check(current.pid != prior.pid, "reopen needs a distinct process")
        check(before == self.db_identity(name), "RocksDB directory replaced")
        self.reopened[name] = before
        return dict(rocksdb_directories_reused=True, old_pid=prior.pid, new_pid=current.pid, db_device_inode=before, endpoints=[self.port(name, p) for p in (7000, 7001, 7002)])

    def db_identity(self, name):
        data = self.state / name / "data"
        paths = [data / "raft.db", data / "state.db"]
        check(all(p.is_dir() for p in paths), "prior RocksDB directories missing")
        return [(s.st_dev, s.st_ino) for s in (p.stat() for p in paths)]

    def rejoin(self, name):
        check(self.children[name].poll() is None, f"{name} exited while rejoining")
        check(self.reopened[name] == self.db_identity(name), "reopened RocksDB directory replaced")
        path = self.state / name / "rejoin.json"
        return json.loads(path.read_text()) if path.exists() else None

    def ready(self, name):
        path = self.state / name / "serving.json"
        return json.loads(path.read_text()) if path.exists() else None

    def port(self, name, port):
        return self.ports[name, port]

    def kill(self, name):
        proc = self.children[name]
        check(proc.poll() is None, f"{name} already exited")
        proc.kill()
        check(proc.wait(timeout=5) == -9, f"{name} did not exit from SIGKILL")


@contextmanager
def topology(args, root, evidence):
    if not args.image:
        with ExitStack() as stack:
            native = Native(stack, root, args.member)
            yield native, {k: p.pid for k, p in native.children.items()}
        return
    image = subprocess.check_output(["docker", "image", "inspect", "--format", "{{.Id}}", args.image],
                                    text=True, timeout=10).strip()
    evidence["image_id"] = image
    cluster = f.ManagedCompose(image, None)
    cluster.configure(root, args.member)
    try:
        cluster.compose("up", "-d", timeout=60)
        ids = {n: cluster.compose("ps", "-q", n, text=True, capture_output=True, timeout=10).stdout.strip()
               for n, _, _ in f.MEMBERS}
        check(all(ids.values()) and len(set(ids.values())) == 5, ids)
        yield cluster, ids
    finally:
        cluster.compose("down", "-v", "--remove-orphans", timeout=45)


def marker(path, proc, active=None):
    def probe():
        check(proc.poll() is None, f"witness exited before {path.name}")
        if active and active.done():
            raise RuntimeError(f"call ended before {path}: {active.result()}")
        return json.loads(path.read_text()) if path.exists() else None
    return f.until(probe, str(path), time.monotonic() + 3)


def witness(stack, root, binary, name, endpoint, *, before_prepare=False, coordinator_decision=False):
    directory = root / name
    directory.mkdir()
    if before_prepare:
        (directory / "hold-before-prepare").touch()
    log = stack.enter_context((directory / "witness.log").open("w"))
    env = dict(os.environ, OVERLAP_DIRECTORY=str(directory), OVERLAP_UPSTREAM=endpoint)
    env.pop("OVERLAP_COORDINATOR_DECISION", None)
    if coordinator_decision:
        env["OVERLAP_COORDINATOR_DECISION"] = "1"
    proc = subprocess.Popen([binary, "fixed_overlap_proxy::serve", "--exact", "--ignored", "--nocapture"],
                            env=env,
                            stdout=log, stderr=log)
    stack.callback(stop, proc)
    return directory, proc, marker(directory / "ready.json", proc)


def http_outcome(fn, *args):
    try:
        return dict(http=200, result=fn(*args))
    except HTTPError as e:
        return dict(http=e.code, error=json.load(e))


def check_submit_outcome(response, expected):
    if response["http"] == 200:
        prior = response["result"]
        visible = prior.get("status", {}).get("visible")
        check(isinstance(visible, bool) and prior == {
            **expected, "status": {**expected["status"], "visible": visible}
        }, (prior, expected))
    else:
        check(response == dict(http=503, error={"api": "velagraph.http.preview1",
                                               "error": {"code": "outcome_unknown"}}), response)


def run(args, root, cluster, evidence):
    events = evidence["events"]
    def record(stage, **details):
        events.append(dict(stage=stage, monotonic_ns=time.monotonic_ns(), **details))

    old, status, config = f.routes(cluster, None, 0)
    record("original_leader", name=old, term=status["term"], routes=config)
    with f.gateway(args.gateway, config, root, "seed", "127.0.0.1:0") as address:
        check(f.seed_label_fixture(address) == 8, "unexpected seed")
        f.read_cut(address, 8, [10])

    body = dict(external_id="15"*16, mutation=f.edge(21))
    with ExitStack() as stack:
        routed = deepcopy(config)
        rd, rp, routed["coordinator"]["endpoint"] = witness(
            stack, root, args.member, "read-witness", config["coordinator"]["endpoint"])
        wd, wp, routed["members"][0]["endpoint"] = witness(
            stack, root, args.member, "write-witness", config["members"][0]["endpoint"])
        address = stack.enter_context(f.gateway(args.gateway, routed, root, "fault", "127.0.0.1:0"))
        for d in (rd, wd):
            (d / "armed").touch()
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=2))
        read = pool.submit(http_outcome, f.read_query, address, 8, f.OUTGOING, f.paths([10], f.SOURCE, f.TARGET))
        terminal = marker(rd / "held.json", rp, read)
        check(terminal['stage'] == 'terminal' and terminal['version'] == 8
              and terminal['shard'] == 9 and terminal['node'] == config["coordinator"]["identity"]["node"], terminal)
        record("read_proof_held", endpoint=address, witness=terminal)
        check(not (wd / "held.json").exists(), "read alone satisfied the prepare witness")
        write = pool.submit(http_outcome, f.post, address, "writes:submit", body)
        prepared = marker(wd / "held.json", wp, write)
        check(prepared['stage'] == 'prepared' and prepared['node'] == status['leader'] and prepared['shard'] == 7, prepared)
        record("target_prepared_reply_held", endpoint=address, witness=prepared)
        sample = cluster.ready(old)
        check(sample and sample["term"] == status["term"] and sample["identity"] == status["identity"], sample)
        live = f.until(lambda: f.find_live(cluster, old, sample), "quorum before kill", time.monotonic() + 2)
        record("leader_quorum_while_held", term=live["term"], sequence=live["sequence"])
        check(not read.done() and not write.done(), "a public request ended before the kill")
        record("kill_begin", target=old)
        fault = events[-1]["monotonic_ns"]
        cluster.kill(old)
        exit_evidence = {}
        if args.image:
            state = json.loads(subprocess.check_output(["docker", "inspect", "--format", "{{json .State}}",
                                 evidence["members"][old]], text=True, timeout=3))
            check(not state["Running"] and state["ExitCode"] == 137, state)
            exit_evidence = dict(container=evidence["members"][old], exit_code=state["ExitCode"])
        record("leader_exited", target=old, **exit_evidence)
        check(not read.done() and not write.done(), "a public request ended before exit confirmation")
        for d in (rd, wd):
            (d / "release").touch()
        check(marker(rd / "released.json", rp) == terminal and marker(wd / "released.json", wp) == prepared,
              "witness lost a held RPC before release")
        record("released_after_exit")
        old_read, old_write = read.result(timeout=7), write.result(timeout=7)
        record("original_responses", read=old_read, write=old_write)
        if old_read['http'] != 200:
            check((old_read['http'], old_read['error']) in [
                (http, {"api": "velagraph.http.preview1", "error": {"code": code}})
                for http, code in ((503, "outcome_unknown"), (503, "query_unavailable"), (504, "query_deadline"))
            ], old_read)
        expected = dict(type="write", external_id=body["external_id"], transaction_id=bytes(prepared["transaction"]).hex(),
                        status=dict(type="committed", ordinal="9", visible=True))
        check_submit_outcome(old_write, expected)

    new, promoted, config = f.routes(cluster, old, status["term"])
    record("replacement_leader", name=new, term=promoted["term"], routes=config)
    with f.gateway(args.gateway, config, root, "recovered", "127.0.0.1:0") as addr:
        def timed(fn, *parameters):
            value = fn(*parameters)
            return time.monotonic_ns(), value

        with ThreadPoolExecutor(max_workers=2) as pool:
            full_read = pool.submit(timed, f.read_cut, addr, 8, [10])
            retry = pool.submit(timed, f.post, addr, "writes:submit", body)
            read_at, evidence["recovered_v8"] = full_read.result(timeout=15)
            ack_at, receipt = retry.result(timeout=7)
        check(receipt == expected and receipt["status"]["visible"] is True, (receipt, expected))
        events.extend(sorted([
            dict(stage="v8_complete", monotonic_ns=read_at, elapsed_ms=(read_at-fault)/1e6),
            dict(stage="original_id_visible", monotonic_ns=ack_at, elapsed_ms=(ack_at-fault)/1e6, receipt=receipt),
        ], key=lambda event: event["monotonic_ns"]))
        evidence["duplicate_receipt"] = f.post(addr, "writes:submit", body)
        check(evidence["duplicate_receipt"] == receipt, "duplicate changed receipt")
        evidence["v9"] = f.read_cut(addr, 9, [10, 21])
        evidence["reread_v8"] = f.read_cut(addr, 8, [10])
        latest = f.post(addr, "queries:open", dict(read=dict(type="latest"), ttl_millis=60000,
                                                  query=f.OUTGOING, page_size=64))
        check(latest["session"]["version"] == "9" and latest["page"] == evidence["v9"]["outgoing"]["actual"], latest)
        f.post(addr, "queries:close", dict(session=latest["session"]))
        evidence["minority"] = f.verify_quorum_loss(addr, cluster, old, new)
        record("minority_rejected")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--member", required=True, type=Path)
    parser.add_argument("--gateway", required=True, type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--native", action="store_true")
    mode.add_argument("--image", help="local, compatible Linux image for the existing Compose topology")
    args = parser.parse_args()
    args.member, args.gateway = args.member.resolve(), args.gateway.resolve()
    root = Path(tempfile.mkdtemp(prefix="fixed-overlap-"))
    print(f"Evidence: {root}", flush=True)
    evidence = dict(environment="single-host Docker Compose" if args.image else "single-host loopback processes",
                    member_sha256=f.sha256(args.member), gateway_sha256=f.sha256(args.gateway), events=[], passed=False)
    if args.image:
        evidence.update(f.compose_provenance())
    try:
        with topology(args, root, evidence) as (cluster, ids):
            evidence["members"] = ids
            run(args, root, cluster, evidence)
        evidence["passed"] = True
    except Exception as error:
        evidence["failure"] = str(error)
        raise
    finally:
        (root / "overlap.json").write_text(json.dumps(evidence, indent=2))
    print("PASS", flush=True)


if __name__ == "__main__":
    main()
