#!/usr/bin/env python3
"""Cut a test shard's Raft links without stopping its five local graph processes."""
import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from copy import deepcopy
import json
from pathlib import Path
import tempfile
import threading
import time

import fixed_overlap as overlap
import fixed_read as f


class RaftLinks:
    # Each directed peer link has a private relay. Managed ingress and public query
    # handlers keep their original listeners throughout the exercise.
    def __init__(self):
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()
        self.servers, self.links, self.denied, self.counters = {}, {}, set(), {}

    def call(self, step):
        result = asyncio.run_coroutine_threadsafe(step, self.loop)
        return result.result(timeout=5)

    async def relay(self, name, target, reader, writer):
        stats = self.counters[name]
        if name in self.denied:
            stats["rejected"] += 1
            writer.transport.abort()
            return

        task = asyncio.current_task()
        self.links[name].add(task)
        peer = None
        pumps = []
        try:
            upstream, peer = await asyncio.open_connection("127.0.0.1", target)
            stats["connected"] += 1

            async def forward(source, sink):
                while data := await source.read(65536):
                    sink.write(data)
                    await sink.drain()

            pumps = [asyncio.create_task(forward(reader, peer)),
                     asyncio.create_task(forward(upstream, writer))]
            await asyncio.wait(pumps, return_when=asyncio.FIRST_COMPLETED)
        except OSError:
            pass
        finally:
            # A cut ends established HTTP/2 channels, not only new connects.
            writer.transport.abort()
            if peer:
                peer.transport.abort()
            for pump in pumps:
                pump.cancel()
            if pumps:
                await asyncio.gather(*pumps, return_exceptions=True)
            self.links[name].discard(task)

    async def listen(self, name, endpoint):
        host, port = endpoint.rsplit(":", 1)
        if host != "127.0.0.1" or name in self.servers:
            raise ValueError("expected a unique loopback peer")
        self.links[name] = set()
        self.counters[name] = dict(connected=0, rejected=0, interrupted=0)
        server = await asyncio.start_server(
            lambda reader, writer: self.relay(name, int(port), reader, writer), "127.0.0.1", 0)
        self.servers[name] = server
        return f"127.0.0.1:{server.sockets[0].getsockname()[1]}"

    async def set_cut(self, names):
        if not names <= self.servers.keys():
            raise ValueError("unknown peer in cut")
        self.denied = set(names)
        tasks = []
        for name in sorted(names):
            for task in self.links[name]:
                if not task.cancelling():
                    self.counters[name]["interrupted"] += 1
                    task.cancel()
                tasks.append(task)
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        return await self.snapshot()

    async def snapshot(self):
        return dict(blocked=sorted(self.denied),
                    links={n: {**c, "active": len(self.links[n])}
                             for n, c in sorted(self.counters.items())})

    async def shutdown(self):
        for server in self.servers.values():
            server.close()
        await asyncio.gather(*(s.wait_closed() for s in self.servers.values()))
        await self.set_cut(set(self.servers))

    def close(self):
        try:
            self.call(self.shutdown())
        finally:
            self.loop.call_soon_threadsafe(self.loop.stop)
            self.thread.join(timeout=5)
            self.loop.close()


def check_query_rejected(outcome):
    code = outcome.get("error", {}).get("error", {}).get("code")
    allowed = {(503, "outcome_unknown"), (503, "query_unavailable"), (504, "query_deadline")}
    overlap.check((outcome["http"], code) in allowed and
                  outcome == dict(http=outcome["http"], error=dict(
                      api="velagraph.http.preview1", error=dict(code=code))), outcome)


def confirm_liveness(cluster, leader, evidence, other_samples):
    evidence["processes"] = {n: p.pid for n, p in cluster.children.items()}
    overlap.check(all(p.poll() is None for p in cluster.children.values()),
                  "a member process exited")
    evidence["old_graph_handler"] = f.probe_fixed_handler(cluster.port(leader, 7002))
    deadline = time.monotonic() + 5
    evidence["unaffected_quorums"] = {
        n: f.until(lambda: f.find_live(cluster, n, sample), f"{n} quorum during cut", deadline)
        for n, sample in other_samples.items() if sample}
    overlap.check(len(evidence["unaffected_quorums"]) == 2, "missing healthy quorum evidence")


def run(args, root, cluster, ingress, evidence):
    shard = {n for n, s, _ in f.MEMBERS if s == 7}
    all_links = {f"{source}>{dest}" for source in shard for dest in shard if source != dest}

    def isolated(member):
        return {link for link in all_links if member in link.split(">")}

    original, before, config = f.routes(cluster, None, 0)
    sources = {n: cluster.ready(n) for n, s, _ in f.MEMBERS if s != 7}
    body = dict(external_id="15"*16, mutation=f.edge(21))
    with ExitStack() as services:
        through_gate = deepcopy(config)
        gate, process, through_gate["members"][0]["endpoint"] = overlap.witness(
            services, root, args.member, "prepare-witness", config["members"][0]["endpoint"],
            before_prepare=True)
        old_addr = services.enter_context(
            f.gateway(args.gateway, through_gate, root, "before", "127.0.0.1:0"))
        overlap.check(f.seed_label_fixture(old_addr, evidence=evidence) == 8, "unexpected seed version")
        evidence["v8_before"] = f.read_cut(old_addr, 8, [10])
        evidence["labels_before"] = f.read_label_paths(old_addr, 8)
        control = f.until(lambda: f.find_live(cluster, original, before), "original quorum",
                          time.monotonic() + 4)
        evidence["original"] = dict(name=original, status=control)
        (gate / "armed").touch()
        with ThreadPoolExecutor(max_workers=3) as callers:
            submitted = callers.submit(overlap.http_outcome, f.post, old_addr, "writes:submit", body)
            prepared = overlap.marker(gate / "held.json", process, submitted)
            overlap.check(prepared["stage"] == "before_prepare" and
                          prepared["node"] == control["identity"]["node"], prepared)
            evidence["request"] = body
            evidence["held_prepare"] = prepared
            clock = evidence["clock"] = dict(held=time.monotonic())
            evidence["held_sha256"] = f.sha256(gate / "held.json")
            started = clock["cut"] = time.monotonic()
            evidence["cut"] = ingress.call(ingress.set_cut(all_links))
            overlap.check(sum(s["interrupted"] for s in evidence["cut"]["links"].values()) >= 2 and
                          all(s["active"] == 0 for s in evidence["cut"]["links"].values()),
                          "expected to interrupt two or more established Raft connections")
            overlap.check(not submitted.done(), "write ended before the network cut")
            clock["blocked"] = time.monotonic()
            (gate / "release").touch()
            overlap.check(overlap.marker(gate / "released.json", process) == prepared,
                          "Prepare request changed at the gate")
            clock["released"] = time.monotonic()
            evidence["released_sha256"] = f.sha256(gate / "released.json")
            reads = {direction: callers.submit(overlap.http_outcome, f.open_query, old_addr, 8, query)
                     for direction, query in [("outgoing", f.OUTGOING), ("incoming", f.INCOMING)]}
            evidence["queries_during_cut"] = {n: req.result(timeout=7) for n, req in reads.items()}
            for value in evidence["queries_during_cut"].values():
                check_query_rejected(value)
            evidence["write_during_cut"] = submitted.result(timeout=7)
            overlap.check(evidence["write_during_cut"] in [dict(http=503, error=dict(
                api="velagraph.http.preview1", error=dict(code=code)))
                for code in ("outcome_unknown", "rejected_outcome_uncertain")],
                evidence["write_during_cut"])
        pending = f.post(old_addr, "writes:status", body)
        overlap.check(pending["external_id"] == body["external_id"]
                      and pending["status"] == dict(type="pending")
                      and pending["transaction_id"] == bytes(prepared["transaction"]).hex(), pending)
        evidence["status_during_cut"] = pending
        confirm_liveness(cluster, original, evidence, sources)
        evidence["during_cut"] = ingress.call(ingress.snapshot())
        overlap.check(sum(s["rejected"] for s in evidence["during_cut"]["links"].values()) > 0,
                      "cut did not reject any subsequent Raft connect")

        # Restore only links between the two survivors. The original process and
        # its graph RPC remain live; do not pick it from its stale serving file.
        evidence["heal_pair"] = ingress.call(ingress.set_cut(isolated(original)))
        pair_start = clock["pair"] = time.monotonic()
        replacement, status, pair_config = f.routes(cluster, original, control["term"])
        evidence["replacement"] = dict(name=replacement, status=status)
        with f.gateway(args.gateway, pair_config, root, "pair", "127.0.0.1:0") as pair_addr:
            evidence["status_before_retry"] = f.post(pair_addr, "writes:status", body)
            overlap.check(evidence["status_before_retry"] == pending, "pending identity changed")
            with ThreadPoolExecutor(max_workers=3) as callers:
                def timed(fn, *params):
                    result = fn(*params)
                    return time.monotonic(), result
                old_route = callers.submit(overlap.http_outcome, f.open_query, old_addr, 8, f.INCOMING)
                read = callers.submit(timed, f.read_cut, pair_addr, 8, [10])
                write = callers.submit(timed, f.post, pair_addr, "writes:submit", body)
                read_at, evidence["v8_after_election"] = read.result(timeout=14)
                wrote_at, receipt = write.result(timeout=7)
                rejected = old_route.result(timeout=7)
            check_query_rejected(rejected)
            evidence["old_route_after_election"] = rejected
            evidence["timing_seconds"] = dict(
                cut_to_read=read_at-started, cut_to_write=wrote_at-started,
                pair_to_read=read_at-pair_start, pair_to_write=wrote_at-pair_start)
            overlap.check(max(read_at, wrote_at) <= pair_start + 30, evidence["timing_seconds"])
            overlap.check(receipt["external_id"] == body["external_id"] and
                          receipt["transaction_id"] == pending["transaction_id"] and
                          receipt["status"] == dict(type="committed", ordinal="9", visible=True), receipt)
            evidence["original_retry"] = receipt
            evidence["duplicate_retry"] = f.post(pair_addr, "writes:submit", body)
            overlap.check(evidence["duplicate_retry"] == receipt, "duplicate changed receipt")
            evidence["v9_pair"] = f.read_cut(pair_addr, 9, [10, 21])

            # Return the former leader and remove the replacement's Raft links.
            # A new successful barrier now needs a quorum on the restored pair.
            clock.update(read=read_at, write=wrote_at, rotate=time.monotonic())
            evidence["rotate_cut"] = ingress.call(ingress.set_cut(all_links))
            evidence["rotate_pair"] = ingress.call(ingress.set_cut(isolated(replacement)))
            third, last, third_config = f.routes(cluster, replacement, status["term"])
            evidence["second_election"] = dict(name=third, status=last)
            with f.gateway(args.gateway, third_config, root, "restored", "127.0.0.1:0") as restored:
                evidence["restored_retry"] = f.post(restored, "writes:submit", body)
                overlap.check(evidence["restored_retry"] == receipt,
                              "recovered request identity/decision changed")
                evidence["v9_restored"] = f.read_cut(restored, 9, [10, 21])
                evidence["labels_restored"] = f.read_label_paths(restored, 8)
                overlap.check(f.submit(restored, 22, f.edge(22)) == 10, "new write did not advance")
                evidence["v10"] = f.read_cut(restored, 10, [10, 21, 22])
        confirm_liveness(cluster, original, evidence["after_rotation"], sources)
        evidence["all_links_restored"] = ingress.call(ingress.set_cut(set()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--member", type=Path, required=True)
    parser.add_argument("--gateway", type=Path, required=True)
    parser.add_argument("--record-provenance", action="store_true",
                        help="record Git checkout and Actions run for strict CI verification")
    args = parser.parse_args()
    args.member, args.gateway = args.member.resolve(), args.gateway.resolve()
    root = Path(tempfile.mkdtemp(prefix="fixed-network-cut-"))
    print(f"Evidence: {root}", flush=True)
    evidence = dict(environment="single-host loopback directed Raft relay cut",
                    member_sha256=f.sha256(args.member), gateway_sha256=f.sha256(args.gateway),
                    after_rotation={}, passed=False)
    try:
        if args.record_provenance:
            evidence.update(f.compose_provenance())
        with ExitStack() as stack:
            ingress = RaftLinks()
            stack.callback(ingress.close)
            cluster = overlap.Native(stack, root, args.member,
                                     raft_relay=lambda a, b, endpoint: ingress.call(ingress.listen(f"{a}>{b}", endpoint)))
            run(args, root, cluster, ingress, evidence)
        evidence["passed"] = True
    except Exception as error:
        evidence["failure"] = str(error)
        raise
    finally:
        (root / "network-cut.json").write_text(json.dumps(evidence, indent=2)+"\n")


if __name__ == "__main__":
    main()
