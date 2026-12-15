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
import fixed_writes
from verify_hosted_evidence import label_paths
from fixed_traffic import ReadTraffic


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
def topology(args, root, evidence, *, compose_type=f.ManagedCompose):
    if not args.image:
        with ExitStack() as stack:
            native = Native(stack, root, args.member)
            yield native, {k: p.pid for k, p in native.children.items()}
        return
    image = subprocess.check_output(["docker", "image", "inspect", "--format", "{{.Id}}", args.image],
                                    text=True, timeout=10).strip()
    evidence["image_id"] = image
    cluster = compose_type(image, None)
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


def witness(stack, root, binary, name, endpoint, hold_ms=4000, *, before_prepare=False,
            coordinator_decision=False, trace_voters=False):
    directory = root / name
    directory.mkdir()
    if before_prepare:
        (directory / "hold-before-prepare").touch()
    if trace_voters:
        (directory / "trace-voters").touch()
    log = stack.enter_context((directory / "witness.log").open("w"))
    env = dict(os.environ, OVERLAP_DIRECTORY=str(directory), OVERLAP_UPSTREAM=endpoint)
    env["OVERLAP_HOLD_MS"] = str(hold_ms)
    env.pop("OVERLAP_COORDINATOR_DECISION", None)
    if coordinator_decision:
        env["OVERLAP_COORDINATOR_DECISION"] = "1"
    proc = subprocess.Popen([binary, "fixed_overlap_proxy::serve", "--exact", "--ignored", "--nocapture"],
                            env=env,
                            stdout=log, stderr=log)
    stack.callback(stop, proc)
    return directory, proc, marker(directory / "ready.json", proc)


def http_outcome(fn, *args, **kwargs):
    try:
        return dict(http=200, result=fn(*args, **kwargs))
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


def page_case(edge_ids, reverse=False):
    """Independent fixture oracle for the two-hop matching paths (not their distractor)."""
    query = dict(partition=7, text=("g.V(2).in('mentors').in('knows').path()" if reverse else
                                    "g.V(1).out('knows').out('mentors').path()"))
    rows = []
    # The reverse traversal expands the mentors edges first; each edge order is
    # canonical within its own adjacency. Equal local edge IDs remain qualified.
    pairs = ([(knows, mentors) for mentors in (10, 14) for knows in edge_ids] if reverse else
             [(knows, mentors) for knows in edge_ids for mentors in (10, 14)])
    for knows, mentors in pairs:
        path = [dict(type="vertex", **f.SOURCE), dict(type="edge", partition=7, id=str(knows)),
                dict(type="vertex", **f.TARGET), dict(type="edge", partition=8, id=str(mentors)),
                dict(type="vertex", **f.TEAM)]
        rows.append(dict(type="path", elements=path[::-1] if reverse else path))
    return query, rows


def verify_page(reply, query, session, rows, offset, request_cursor=None):
    page = reply["page"]
    next_cursor = page.get("next")
    if offset + 1 < len(rows):
        check(isinstance(next_cursor, str) and bool(next_cursor), reply)
    else:
        check(next_cursor is None, reply)
    check(type(page["offset"]) is int and type(page["total"]) is int, reply)
    expected = dict(query=query, session=session, page_size=1,
                    page=dict(rows=[rows[offset]], total=len(rows), offset=offset,
                              next=next_cursor, completeness="unverified"))
    if request_cursor is None:
        expected["type"] = "query_opened"
    else:
        expected.update(type="query_page", cursor=request_cursor)
    check(type(reply["page_size"]) is int and reply == expected, reply)
    return next_cursor


class PinnedPages:
    def __init__(self, address, version, edge_ids):
        self.address = address
        self.cases = {}
        for direction in ("outgoing", "incoming"):
            query, rows = page_case(edge_ids, reverse=direction == "incoming")
            reply = f.post(address, "queries:open", dict(read=dict(type="exact", version=str(version)),
                           ttl_millis=60000, query=query, page_size=1))
            session = reply["session"]
            check(session["version"] == str(version), session)
            cursor = verify_page(reply, query, session, rows, 0)
            check(cursor is not None, "fixture did not create a cursor")
            self.cases[direction] = (dict(session=session, query=query, cursor=cursor, page_size=1),
                                     rows, reply)
        self.incarnation = self.cases["outgoing"][0]["session"]["incarnation"]
        check(self.incarnation == self.cases["incoming"][0]["session"]["incarnation"],
              "gateway incarnation changed between opens")

    def read(self, *, all_pages=False):
        evidence = {}
        for direction, (request, rows, opened) in self.cases.items():
            pages = [opened]
            sent = request
            for index in range(1, len(rows) if all_pages else 2):
                reply = f.post(self.address, "queries:fetch", sent)
                token = verify_page(reply, sent["query"], sent["session"], rows, index, sent["cursor"])
                pages.append(reply)
                sent = dict(sent, cursor=token)
            evidence[direction] = dict(expected=rows, pages=pages)
        return evidence

    def reject_at(self, other):
        evidence = {}
        for direction, (request, _rows, _opened) in self.cases.items():
            response = http_outcome(f.post, other, "queries:fetch", request)
            check(response == dict(http=410, error={"api": "velagraph.http.preview1",
                                                   "error": {"code": "session_unavailable"}}), response)
            evidence[direction] = response
        return evidence

    def close(self):
        for request, _rows, _opened in self.cases.values():
            f.post(self.address, "queries:close", dict(session=request["session"]))


def run(args, root, cluster, evidence, *, placement=None):
    with ExitStack() as keep_owner:
        run_scenario(args, root, cluster, evidence, keep_owner, placement)


def run_scenario(args, root, cluster, evidence, keep_owner, placement):
    events = evidence["events"]
    def record(stage, **details):
        events.append(dict(stage=stage, monotonic_ns=time.monotonic_ns(), **details))

    load = fixed_writes.Schedule(evidence, http_outcome) if args.write_load else None
    retry_version = 10 if load else 9
    old, status, config = f.routes(cluster, None, 0)
    record("original_leader", name=old, term=status["term"], routes=config)
    with f.gateway(args.gateway, config, root, "seed", "127.0.0.1:0") as address:
        if placement:
            f.verify_fresh_fixture(address)
        check(f.seed_label_fixture(address) == 8, "unexpected seed")
        baseline = f.read_cut(address, 8, [10])
        if placement:
            evidence["before"] = baseline
            evidence["old_leader"] = [old, status]
            evidence["label_paths"] = {"before": f.read_label_paths(address, 8)}
            evidence["placement"] = {"before": placement("before", config, 8)}
        if load:
            load.before(address, baseline)

        if args.read_traffic:
            cases = f.read_label_paths(address, 8)["matching"]
            evidence["traffic_fixture"] = {
                direction: {"query": case["query"], "expected": case["expected"]}
                for direction, case in cases.items()
            }

    traffic = None
    if args.read_traffic:
        old_address = keep_owner.enter_context(f.gateway(args.gateway, config, root, "load-old", "127.0.0.1:0"))
        traffic = ReadTraffic(cases, evidence["read_traffic"])
        keep_owner.callback(traffic.stop)
        traffic.route("before", old_address)
        traffic.wait("before", {200})

    # Insert before the old edge in the paged variant, so merely preserving
    # the old page number against V9 would return different contents.
    new_edge = 9 if args.retained_page else 21
    ids = [10, 20, 21] if load else sorted((10, new_edge))
    retained = None
    if args.retained_page:
        owner = keep_owner.enter_context(f.gateway(args.gateway, config, root, "page-owner", "127.0.0.1:0"))
        retained = PinnedPages(owner, 8, [10])
        record("v8_page_owner_open", endpoint=owner, incarnation=retained.incarnation)
    body = dict(external_id="15"*16, mutation=f.edge(new_edge))
    def recover(stack, fault, expected):
        if traffic:
            traffic.wait("old_exited", {503, 504})
        new, promoted, replacement = f.routes(cluster, old, status["term"])
        record("replacement_leader", name=new, term=promoted["term"], routes=replacement)
        addr = stack.enter_context(f.gateway(args.gateway, replacement, root, "recovered", "127.0.0.1:0"))

        if traffic:
            # Keep the two readers on the same replica routes, but give them a
            # separate gateway from the foreground probes. A third concurrent
            # query on one gateway can exhaust its two execution permits.
            read_addr = stack.enter_context(
                f.gateway(args.gateway, replacement, root, "load-recovered", "127.0.0.1:0"))
            stack.callback(traffic.stop)
            traffic.route("recovered", read_addr)

        def timed(fn, *parameters):
            started = time.monotonic_ns()
            value = fn(*parameters)
            return started, time.monotonic_ns(), value

        with ThreadPoolExecutor(max_workers=2) as pool:
            full_read = pool.submit(timed, f.read_cut, addr, 8, [10])
            if load:
                retry = pool.submit(timed, load.commit, addr, 21)
            else:
                retry = pool.submit(timed, f.post, addr, "writes:submit", body)
            _, read_at, evidence["recovered_v8"] = full_read.result(timeout=15)
            retry_start, ack_at, receipt = retry.result(timeout=7)
        check(receipt == expected and receipt["status"]["visible"] is True, (receipt, expected))
        check(max(read_at, ack_at) - fault <= 30_000_000_000,
              "paired exact read or original receipt exceeded the 30-second recovery target")
        events.extend(sorted([
            dict(stage="v8_complete", monotonic_ns=read_at, elapsed_ms=(read_at-fault)/1e6),
            dict(stage="original_id_visible", monotonic_ns=ack_at, elapsed_ms=(ack_at-fault)/1e6, receipt=receipt),
        ], key=lambda event: event["monotonic_ns"]))
        if placement:
            evidence["new_leader"] = [new, promoted]
            evidence["label_paths"]["after"] = f.read_label_paths(addr, 8)
            elapsed = time.monotonic_ns() - fault
            check(elapsed <= 30_000_000_000, "fixed label paths exceeded the recovery target")
            evidence["labels_recovered_ms"] = elapsed / 1e6
            label_paths(evidence["label_paths"], baseline["incarnation"], evidence["recovered_v8"]["incarnation"])
            # Probe the original cut on the newly observed routes, outside the read timer.
            evidence["placement"]["after"] = placement("after", replacement, 8)
        return new, addr, receipt, (read_addr, retry_start, ack_at) if traffic else None

    # The opt-in schedule must keep the original calls alive across election
    # and explicit recovery. Only the fault fixture gets the longer budgets.
    hold_ms, fault_ms, socket_timeout = (10000, 12000, 13) if args.late_replies else (4000, 5000, 6)
    with ExitStack() as recovery, ExitStack() as stack:
        routed = deepcopy(config)
        rd, rp, routed["coordinator"]["endpoint"] = witness(
            stack, root, args.member, "read-witness", config["coordinator"]["endpoint"], hold_ms)
        wd, wp, routed["members"][0]["endpoint"] = witness(
            stack, root, args.member, "write-witness", config["members"][0]["endpoint"], hold_ms)
        address = stack.enter_context(f.gateway(args.gateway, routed, root, "fault", "127.0.0.1:0",
                                                timeout_ms=fault_ms))
        for d in (rd, wd):
            (d / "armed").touch()
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=2))
        read = pool.submit(http_outcome, f.read_query, address, 8, f.OUTGOING,
                           f.paths([10], f.SOURCE, f.TARGET), socket_timeout=socket_timeout)
        terminal = marker(rd / "held.json", rp, read)
        check(terminal['stage'] == 'terminal' and terminal['version'] == 8
              and terminal['shard'] == 9 and terminal['node'] == config["coordinator"]["identity"]["node"], terminal)
        record("read_proof_held", endpoint=address, witness=terminal)
        check(not (wd / "held.json").exists(), "read alone satisfied the prepare witness")
        if load:
            write = pool.submit(load.attempt, address, 21)
        else:
            write = pool.submit(http_outcome, f.post, address, "writes:submit", body, socket_timeout=socket_timeout)
        prepared = marker(wd / "held.json", wp, write)
        check(prepared['stage'] == 'prepared' and prepared['node'] == status['leader'] and prepared['shard'] == 7, prepared)
        record("target_prepared_reply_held", endpoint=address, witness=prepared)
        expected = dict(type="write", external_id=body["external_id"], transaction_id=bytes(prepared["transaction"]).hex(),
                        status=dict(type="committed", ordinal=str(retry_version), visible=True))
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
        if traffic:
            traffic.route("old_exited", old_address)
        if retained:
            evidence["retained_page_after_exit"] = retained.read()
            check(not read.done() and not write.done(), "a held request ended during pinned continuation")
            record("v8_page_while_replies_held")
        if args.late_replies:
            new, addr, receipt, traffic_times = recover(recovery, fault, expected)
            evidence["before_release_v9"] = f.read_cut(addr, 9, [10, 21])
            check(not read.done() and not write.done()
                  and not any((d / "released.json").exists() for d in (rd, wd)),
                  "an old reply ended before higher-term V8/V9 and original-ID recovery")
            record("higher_term_verified_while_old_replies_held")
            # Terminal was captured first. Release Prepared first, and check
            # Terminal is still outstanding before opening its gate.
            (wd / "release").touch()
            check(marker(wd / "released.json", wp) == prepared, "wrong late Prepared reply")
            record("late_prepared_released", witness=prepared)
            check_submit_outcome(write.result(timeout=5), expected)
            check(not read.done() and not (rd / "released.json").exists(),
                  "Terminal was delivered before the old gateway completed its Submit")
            record("old_submit_completed_before_terminal_release")
            (rd / "release").touch()
            check(marker(rd / "released.json", rp) == terminal, "wrong late Terminal reply")
            record("late_terminal_released", witness=terminal)
        else:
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
        check_submit_outcome(old_write, expected)
        if load:
            load.outage(address)
        stack.close()
        if not args.late_replies:
            new, addr, receipt, traffic_times = recover(recovery, fault, expected)
        evidence["duplicate_receipt"] = load.commit(addr, 21) if load else f.post(addr, "writes:submit", body)
        check(evidence["duplicate_receipt"] == receipt, "duplicate changed receipt")
        retry_cut = f.read_cut(addr, retry_version, ids)
        evidence[f"v{retry_version}"] = retry_cut
        if args.late_replies:
            check(evidence["v9"] == evidence["before_release_v9"], "late replies changed the verified V9 cut")
        evidence["reread_v8"] = f.read_cut(addr, 8, [10])
        latest = f.post(addr, "queries:open", dict(read=dict(type="latest"), ttl_millis=60000,
                                                  query=f.OUTGOING, page_size=64))
        check(latest["session"]["version"] == str(retry_version) and latest["page"] == retry_cut["outgoing"]["actual"], latest)
        f.post(addr, "queries:close", dict(session=latest["session"]))
        if load:
            load.after(addr)
        if retained:
            fresh = PinnedPages(addr, 9, ids)
            check(fresh.incarnation != retained.incarnation, "fixture did not select a separate gateway")
            evidence["v9_pages"] = fresh.read(all_pages=True)
            evidence["old_token_on_replacement"] = retained.reject_at(addr)
            evidence["new_token_on_original"] = fresh.reject_at(retained.address)
            evidence["retained_page_after_commit"] = retained.read()
            check(evidence["retained_page_after_commit"] == evidence["retained_page_after_exit"],
                  "owner changed the pinned result after the write became visible")
            fresh.close()
        if traffic:
            read_addr, retry_start, ack_at = traffic_times
            remaining = max(0, 30 - (time.monotonic_ns() - fault) / 1e9)
            recovered = traffic.wait("recovered", {200}, timeout=remaining)

            def first_ms_for(field):
                return {direction: (min(row[field] for row in recovered
                                        if row["direction"] == direction) - fault) / 1e6
                        for direction in cases}

            first_ms = first_ms_for("open_finish_ns")
            # Preserve the existing deadline including cleanup.
            check(max(first_ms_for("finish_ns").values()) < 30_000 and (ack_at - fault) < 30_000_000_000,
                  "loaded read or original-ID recovery missed 30 seconds")
            evidence["traffic_recovery"] = dict(first_ms=first_ms, retry_start_ns=retry_start, retry_finish_ns=ack_at)
        if traffic:
            record("quorum_loss_check_started")
        evidence["minority"] = f.verify_quorum_loss(addr, cluster, old, new)
        record("minority_rejected")
        if load:
            fixed_writes.verify(evidence)
        if traffic:
            traffic.route("minority", read_addr)
            traffic.wait("minority", {503, 504})
        if retained:
            evidence["retained_page_at_minority"] = retained.read()
            check(evidence["retained_page_at_minority"] == evidence["retained_page_after_exit"],
                  "owner changed the pinned result after the required partition lost quorum")
            retained.close()
            record("v8_page_while_fresh_read_rejected")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--member", required=True, type=Path)
    parser.add_argument("--gateway", required=True, type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--native", action="store_true")
    mode.add_argument("--image", help="local, compatible Linux image for the existing Compose topology")
    variant = parser.add_mutually_exclusive_group()
    variant.add_argument("--verify-fixture", action="store_true",
                         help="check both V8 inventories and labeled paths during the prepared-write drill")
    variant.add_argument("--write-load", action="store_true", help="check five distinct writes across a handoff")
    variant.add_argument("--read-traffic", action="store_true", help="check concurrent bidirectional V8 reads")
    variant.add_argument("--retained-page", action="store_true", help="retain V8 cursors on the original owner")
    variant.add_argument("--late-replies", action="store_true",
                        help="recover before delivering the old replies in reverse capture order (native only)")
    args = parser.parse_args()
    if args.late_replies and not args.native:
        parser.error("--late-replies requires --native")
    args.member, args.gateway = args.member.resolve(), args.gateway.resolve()
    root = Path(tempfile.mkdtemp(prefix="fixed-overlap-"))
    print(f"Evidence: {root}", flush=True)
    evidence = dict(environment="single-host Docker Compose" if args.image else "single-host loopback processes",
                    member_sha256=f.sha256(args.member), gateway_sha256=f.sha256(args.gateway), events=[], passed=False)
    if args.read_traffic:
        evidence["read_traffic"] = []
    if args.retained_page:
        evidence["retained_page"] = True
    if args.image or args.verify_fixture:
        evidence.update(f.compose_provenance())
    if args.late_replies:
        evidence["reply_schedule"] = "recover-first-prepared-before-terminal"
    try:
        with topology(args, root, evidence) as (cluster, ids):
            evidence["members"] = ids
            def inventory(phase, routes, version):
                rows = f.collect_placement(args.member, root, phase, routes, ids, version)
                if args.native:
                    for row in rows:
                        row["pid"] = row.pop("container")
                return rows

            run(args, root, cluster, evidence, placement=inventory if args.verify_fixture else None)
        evidence["passed"] = True
    except Exception as error:
        evidence["failure"] = str(error)
        raise
    finally:
        (root / "overlap.json").write_text(json.dumps(evidence, indent=2))
    print("PASS", flush=True)


if __name__ == "__main__":
    main()
