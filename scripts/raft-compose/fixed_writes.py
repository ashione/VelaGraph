"""Bounded write schedule for fixed_overlap. All times use the driver's monotonic clock."""
import argparse
import json
from pathlib import Path
import re
import time

import fixed_read as f
import verify_hosted_evidence as gate
from verify_hosted_evidence import require


def command(key):
    return dict(external_id=bytes([key] * 16).hex(), mutation=f.edge(key))


UNAVAILABLE = dict(http=503, error={"api": "velagraph.http.preview1", "error": {"code": "outcome_unknown"}})


class Schedule:
    def __init__(self, evidence, http_outcome):
        self.http_outcome = http_outcome
        self.data = evidence["write_load"] = dict(attempts=[], cuts={}, labels={})

    def attempt(self, address, key):
        body = command(key)
        start = time.monotonic_ns()
        reply = self.http_outcome(f.post, address, "writes:submit", body)
        self.data["attempts"].append(dict(start=start, end=time.monotonic_ns(), endpoint=address,
                                          request=body, response=reply))
        return reply

    def commit(self, address, key):
        reply = self.attempt(address, key)
        require(reply["http"] == 200, f"write {key} failed: {reply}")
        return reply["result"]

    def before(self, address, baseline):
        self.data["baseline"] = baseline
        self.data["labels"]["before"] = f.read_label_paths(address, 8)
        self.commit(address, 20)
        self.data["cuts"]["9"] = f.read_cut(address, 9, [10, 20])

    def outage(self, address):
        # The first leader is dead, but the old gateway still accepts HTTP.
        require(self.attempt(address, 22) == UNAVAILABLE, "expected uncertain write on the stale route")

    def after(self, address):
        for key in (22, 23, 24):
            self.commit(address, key)
            version = key - 11
            self.data["cuts"][str(version)] = f.read_cut(address, version, [10, *range(20, key + 1)])
        for key in range(20, 25):
            self.commit(address, key)
        self.data["final_v8"] = f.read_cut(address, 8, [10])
        self.data["labels"]["after"] = f.read_label_paths(address, 8)
        latest = f.post(address, "queries:open", dict(read=dict(type="latest"), ttl_millis=60000,
                                                      query=f.OUTGOING, page_size=64))
        f.post(address, "queries:close", dict(session=latest["session"]))
        self.data["latest"] = latest
        self.data["final"] = f.read_cut(address, 13, [10, 20, 21, 22, 23, 24])


def verify_attempts(attempts, events):
    # Pre-fault, held, stale route, recovery, duplicate, fresh/retried writes, full replay.
    keys = [20, 21, 22, 21, 21, 22, 23, 24, 20, 21, 22, 23, 24]
    receipts = {}
    previous = events["original_leader"]["monotonic_ns"]
    for i, (key, row) in enumerate(zip(keys, attempts, strict=True)):
        require(type(row["start"]) is int and type(row["end"]) is int
                and previous < row["start"] < row["end"], "invalid write interval")
        previous = row["end"]
        # Derive IDs and qualified mutations independently of the recorded body.
        require(row["request"] == dict(external_id=f"{key:02x}" * 16, mutation=f.edge(key)),
                "wrong command or external ID")
        reply = row["response"]
        if i == 1:
            require(reply == events["original_responses"]["write"], "held reply mismatch")
            continue
        if i == 2:
            require(reply == UNAVAILABLE, "stale attempt counted as success")
            continue
        require(reply["http"] == 200, "missing visible receipt")
        tx = reply["result"]["transaction_id"]
        require(re.fullmatch("[0-9a-f]{32}", tx), "malformed transaction")
        expected = dict(type="write", external_id=f"{key:02x}" * 16, transaction_id=tx,
                        status=dict(type="committed", ordinal=str(key - 11), visible=True))
        require(reply == dict(http=200, result=expected) and reply["result"]["status"]["visible"] is True,
                "unexpected receipt or ordinal")
        require(receipts.setdefault(key, expected) == expected, "replay changed transaction")
    require(len({r["transaction_id"] for r in receipts.values()}) == 5, "transaction reused across IDs")
    before, held, stale, retry, duplicate = attempts[:5]
    t = {k: v["monotonic_ns"] for k, v in events.items()}
    require(before["end"] < t["read_proof_held"] < held["start"] < t["target_prepared_reply_held"]
            < t["kill_begin"] < t["leader_exited"] < held["end"] <= t["original_responses"]
            < stale["start"] < stale["end"] < t["replacement_leader"] < retry["start"]
            < retry["end"] <= t["original_id_visible"] < duplicate["start"]
            and previous < t["minority_rejected"], "write outside handoff window")
    marker = events["target_prepared_reply_held"]
    require(held["endpoint"] == stale["endpoint"] == marker["endpoint"]
            and all(a["endpoint"] == retry["endpoint"] for a in attempts[3:]), "wrong gateway")
    require(events["original_id_visible"]["receipt"] == receipts[21]
            and bytes(marker["witness"]["transaction"]).hex() == receipts[21]["transaction_id"],
            "retry did not recover the prepared transaction")
    return receipts


def verify(run):
    events = {e["stage"]: e for e in run["events"]}
    data = run["write_load"]
    receipts = verify_attempts(data["attempts"], events)
    require(receipts[21] == run["duplicate_receipt"], "changed duplicate")
    first, last = data["baseline"]["incarnation"], data["final"]["incarnation"]
    require(first != last, "missing gateway change")
    gate.fixed_cut(data["baseline"], 8, [10])
    gate.label_paths(data["labels"], first, last)
    for cut in (run["recovered_v8"], run["reread_v8"], data["final_v8"]):
        gate.fixed_cut(cut, 8, [10])
        require(cut["incarnation"] == last, "V8 gateway changed")
    for version in range(9, 14):
        cut = run["v10"] if version == 10 else data["cuts"][str(version)]
        gate.fixed_cut(cut, version, [10, *range(20, version + 12)])
        require(cut["incarnation"] == (first if version == 9 else last), "cut from another gateway")
    gate.fixed_cut(data["final"], 13, [10, 20, 21, 22, 23, 24])
    latest = data["latest"]
    require(latest["session"]["version"] == "13" and latest["session"]["incarnation"] == last
            and latest["query"] == f.OUTGOING and latest["page"] == data["final"]["outgoing"]["actual"],
            "replay changed latest")
    require(run["minority"]["version"] == 16, "unexpected decision before quorum loss")
    gate.quorum(run["minority"], events["original_leader"]["name"], events["replacement_leader"]["name"])


def main():
    parser = argparse.ArgumentParser(description="Verify one hosted bounded write run")
    parser.add_argument("folder", type=Path)
    for flag in ("revision", "tree", "member-sha256", "gateway-sha256", "image-id"):
        parser.add_argument("--" + flag, required=True)
    parser.add_argument("--actions-run", nargs=2, required=True)
    args = parser.parse_args()
    path = gate.only(args.folder, "fixed-overlap-*/overlap.json")
    run = gate.load(path)
    require(run["environment"] == "single-host Docker Compose" and "failure" not in run
            and run["image_id"] == args.image_id, "wrong environment or failed run")
    gate.containers(run["members"])
    gate.verify_build([run], args.revision, args.tree, args.actions_run,
                      args.member_sha256, args.gateway_sha256)
    read, retry = gate.overlap(run, path.parent, variant="write-load")
    verify(run)
    print(json.dumps(dict(read_seconds=read, retry_seconds=retry, distinct_visible_writes=5,
                          final_version=13, minority_http=run["minority"]["rejected"]["http"],
                          physical_hosts_verified=False)))


if __name__ == "__main__":
    main()
