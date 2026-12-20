#!/usr/bin/env python3
"""Check two single-host Compose runs and optionally the native relay drill offline."""
import argparse
import json
import math
from pathlib import Path
import re

import fixed_read as f
from placement import graph_keys


def require(ok, label):
    if not ok:
        raise ValueError(label)


def load(path):
    def unique(pairs):
        fields = {}
        for key, value in pairs:
            require(key not in fields, f"duplicate JSON key {key} in {path.name}")
            fields[key] = value
        return fields
    return json.loads(path.read_text(), object_pairs_hook=unique)


def only(root, pattern):
    paths = list(root.glob(pattern))
    require(len(paths) == 1, f"expected exactly one {pattern}")
    return paths[0]


def containers(ids):
    require(set(ids) == {name for name, _, _ in f.MEMBERS}, "wrong service roster")
    require(len(set(ids.values())) == 5 and all(re.fullmatch("[0-9a-f]{64}", v) for v in ids.values()),
            "expected five distinct container IDs")
    return set(ids.values())


def page(rows):
    return dict(rows=rows, total=len(rows), offset=0, next=None, completeness="unverified")


def fixed_cut(cut, version, ids):
    require(cut["version"] == version, "wrong graph version")
    for direction, query, origin, end in (("outgoing", f.OUTGOING, f.SOURCE, f.TARGET),
                                          ("incoming", f.INCOMING, f.TARGET, f.SOURCE)):
        read = cut[direction]
        require((read["version"], read["incarnation"], read["query"]) ==
                (version, cut["incarnation"], query), f"{direction} read identity drifted")
        require(read["actual"] == page(f.paths(ids, origin, end)), f"incorrect {direction} result")


def label_paths(record, before, after):
    for phase in ("before", "after"):
        for name, first, second, edges in (("matching", "knows", "mentors", [(10, 10), (10, 14)]),
                                           ("distractor", "ignores", "ignores", [(11, 15)])):
            paths = [dict(type="path", elements=[
                dict(type="vertex", **f.SOURCE), dict(type="edge", partition=7, id=str(a)),
                dict(type="vertex", **f.TARGET), dict(type="edge", partition=8, id=str(b)),
                dict(type="vertex", **f.TEAM)]) for a, b in edges]
            queries = {
                "outgoing": f"g.V(1).out('{first}').out('{second}').path()",
                "incoming": f"g.V(2).in('{second}').in('{first}').path()",
            }
            for direction, text in queries.items():
                read = record[phase][name][direction]
                rows = paths if direction == "outgoing" else [
                    dict(type="path", elements=p["elements"][::-1]) for p in paths]
                require(read["incarnation"] == (before if phase == "before" else after) and
                        read["version"] == 8 and read["query"] == dict(partition=7, text=text)
                        and read["actual"] == page(rows), f"{phase} {name} {direction} paths differ")


def quorum(loss, old, new):
    local = f.paths([11], f.TARGET, dict(partition=8, id="2"), owner=8)
    cross = f.paths([12], f.TARGET, f.SOURCE, owner=8)
    require(loss["baseline"]["version"] == loss["version"] and
            loss["baseline"]["query"] == loss["query"] == {"partition": 8, "text": "g.V(1).out('links').path()"} and
            loss["baseline"]["actual"] == page(local + cross) and loss["healthy_path"] == local[0],
            "missing two-path quorum-loss control")
    require(loss["minority"] == new and loss["killed_follower"] ==
            next(name for name, shard, _ in f.MEMBERS if shard == 7 and name not in (old, new)),
            "incorrect minority topology")
    require(set(loss["healthy"]) == {"meta", "other"}, "healthy quorum controls missing")
    for name, shard in (("meta", 9), ("other", 8)):
        seen = loss["healthy"][name]
        require(seen["identity"]["group"] == shard and seen["identity"]["node"] == seen["leader"] == 1 and
                seen["voters"] == [1] and seen["sequence"] > 0, "missing healthy quorum observation")
    require(error_only(loss["rejected"]["http"], loss["rejected"]["body"]),
            "required-shard outage did not produce an error-only response")


def error_only(status, body):
    code = body["error"]["code"]
    return ((status, code) in {(503, "outcome_unknown"), (503, "query_unavailable"), (504, "query_deadline")}
            and body == {"api": "velagraph.http.preview1", "error": {"code": code}})


def placement(result, root):
    vertices = [(v["partition"], int(v["id"])) for _, v, _ in f.LABEL_VERTICES]
    edges = [(s["partition"], int(s["id"]), label, eid, t["partition"], int(t["id"]))
             for _, eid, s, t, label in f.LABEL_EDGES]
    for phase, leader in (("before", result["old_leader"]), ("after", result["new_leader"])):
        rows = load(root / f"{phase}-placement.json")
        require(len(rows) == 2 and {r["shard"] for r in rows} == {7, 8}, f"{phase} roster")
        summary = {r["shard"]: r for r in result["placement"][phase]}
        require(set(summary) == {7, 8} and len(result["placement"][phase]) == 2, f"{phase} summary roster")
        for r in rows:
            shard = r["shard"]
            name, node = (leader[0], leader[1]["leader"]) if shard == 7 else ("other", 1)
            expected = graph_keys(shard, vertices, edges)
            item = summary[shard]
            require(r["version"] == 8 and r["applied_prefix"] >= 8 and
                    (r["identity"]["group"], r["identity"]["node"]) == (shard, node) and
                    r["identity"]["target"]["shard"] == shard and
                    item["identity"] == r["identity"] and item["version"] == r["version"] and
                    item["endpoint"] == r["endpoint"] and item["service"] == name and
                    item["container"] == result["containers"][name] and
                    sorted(bytes(k).hex() for k in r["keys"]) == expected == item["actual_keys"],
                    f"{phase} shard {shard} inventory does not match exact V8 or owner")

    # The producer keeps the post-election inventories and a copy with edge
    # record 10 exchanged between owners. Compare the actual raw mutation.
    control = load(root / "wrong-owner-placement.json")
    swapped = load(root / "after-placement.json")
    indices = []
    for report in swapped:
        key = b"graph/v2/p/" + report["shard"].to_bytes(4, "big") + b"/edge/" + (10).to_bytes(8, "big")
        indices.append(report["keys"].index(list(key)))
    left, right = (r["keys"] for r in swapped)
    i, j = indices
    left[i], right[j] = right[j], left[i]
    require(control["version"] == 8 and control["swapped_edge_id"] == 10 and control["reports"] == swapped,
            "wrong-owner control is not the observed pair with edge 10 exchanged")


def overlap(run, root, *, variant=None):
    require(run["passed"] is True, "overlap did not finish")
    events = run["events"]
    names = [e["stage"] for e in events]
    middle = {"v8_complete", "original_id_visible"}
    prefix = ["original_leader"]
    if variant == "retained-page":
        prefix.append("v8_page_owner_open")
    prefix += ["read_proof_held", "target_prepared_reply_held", "leader_quorum_while_held",
               "kill_begin", "leader_exited"]
    if variant == "retained-page":
        prefix.append("v8_page_while_replies_held")
    prefix += ["released_after_exit", "original_responses", "replacement_leader"]
    suffix = {None: ["minority_rejected"], "write-load": ["minority_rejected"],
              "read-traffic": ["quorum_loss_check_started", "minority_rejected"],
              "retained-page": ["minority_rejected", "v8_page_while_fresh_read_rejected"]}[variant]
    n = len(prefix)
    require(names[:n] == prefix and set(names[n:n+2]) == middle and names[n+2:] == suffix,
            "incomplete overlap timeline")
    times = [e["monotonic_ns"] for e in events]
    require(all(type(t) is int for t in times) and all(a < b for a, b in zip(times, times[1:])),
            "overlap timeline was not monotonic")
    d = {e["stage"]: e for e in events}
    old, new = d["original_leader"], d["replacement_leader"]
    old_name, new_name = old["name"], new["name"]
    voters = {name: node for name, shard, node in f.MEMBERS if shard == 7}
    require(old_name in voters and new_name in voters and old_name != new_name and new["term"] > old["term"] and
            d["leader_quorum_while_held"]["term"] == old["term"] and
            d["kill_begin"]["target"] == d["leader_exited"]["target"] == old_name and
            d["leader_exited"]["exit_code"] == 137 and
            d["leader_exited"]["container"] == run["members"][old_name], "inconsistent leader replacement")
    read, write = d["read_proof_held"], d["target_prepared_reply_held"]
    require(read["endpoint"] == write["endpoint"], "requests did not share one gateway")
    for path, witness in (("read-witness", read["witness"]), ("write-witness", write["witness"])):
        require(all(load(root / path / f"{state}.json") == witness for state in ("held", "released")),
                f"{path} did not preserve the same RPC reply")
    write_marker, read_marker = write["witness"], read["witness"]
    require((read_marker["stage"], read_marker["shard"], read_marker["version"]) == ("terminal", 9, 8) and
            (write_marker["stage"], write_marker["shard"], write_marker["node"]) ==
            ("prepared", 7, voters[old_name]), "witness types or owners differ")
    for ev in (old, new):
        ident = ev["routes"]["members"][0]["identity"]
        require((ident["group"], ident["node"]) == (7, voters[ev["name"]]), "gateway route names a different leader")
    require(read_marker["node"] == old["routes"]["coordinator"]["identity"]["node"] == 1
            and all(type(w["nonce"]) is int and w["nonce"] > 0 for w in (read_marker, write_marker))
            and len(write_marker["transaction"]) == 16, "invalid held reply identity")
    version = 10 if variant == "write-load" else 9
    receipt = d["original_id_visible"]["receipt"]
    require(receipt["external_id"] == "15" * 16 and receipt["type"] == "write" and
            receipt["transaction_id"] == bytes(write_marker["transaction"]).hex() and
            receipt["status"] == dict(type="committed", ordinal=str(version), visible=True), "retry did not recover original write")
    original_read = d["original_responses"]["read"]
    if original_read["http"] == 200:
        read_result = original_read["result"]
        require(read_result["version"] == 8 and read_result["query"] == f.OUTGOING
                and read_result["actual"] == page(f.paths([10], f.SOURCE, f.TARGET)), "invalid original read")
    else:
        require(error_only(original_read["http"], original_read["error"]), "invalid original read error")
    original = d["original_responses"]["write"]
    if original["http"] == 200:
        prior = original["result"]
        visible = prior["status"]["visible"]
        require(type(visible) is bool and prior == {**receipt, "status": {**receipt["status"], "visible": visible}},
                "pre-cutover reply differs from recovered receipt")
    else:
        require(original == {"http": 503, "error": {"api": "velagraph.http.preview1", "error": {
            "code": "outcome_unknown"}}}, "unexpected pre-cutover write response")
    for stage in middle:
        elapsed = (d[stage]["monotonic_ns"] - d["kill_begin"]["monotonic_ns"]) / 1e6
        require(0 < elapsed < 30_000 and math.isclose(elapsed, d[stage]["elapsed_ms"], abs_tol=0.001),
                f"{stage} timing inconsistent or exceeds 30 seconds")
    ids = {"retained-page": [9, 10], "write-load": [10, 20, 21]}.get(variant, [10, 21])
    key = f"v{version}"
    fixed_cut(run[key], version, ids)
    for name in ("recovered_v8", "reread_v8"):
        fixed_cut(run[name], 8, [10])
        require(run[name]["incarnation"] == run[key]["incarnation"], "recovery gateway changed")
    quorum(run["minority"], old_name, new_name)
    return (d["v8_complete"]["elapsed_ms"] / 1000, d["original_id_visible"]["elapsed_ms"] / 1000)


def verify_fixture(run, root, placement_sessions):
    """Check the extra observations against this overlap's own election."""
    events = {e["stage"]: e for e in run["events"]}
    placement({**run, "containers": run["members"]}, root)
    for phase, key, stage in (("before", "old_leader", "original_leader"),
                              ("after", "new_leader", "replacement_leader")):
        name, status = run[key]
        event = events[stage]
        routes = event["routes"]
        require(name == event["name"] and status["term"] == event["term"]
                and status["identity"] == routes["members"][0]["identity"]
                and status["voters"] == [1, 2, 3], f"{phase} election mismatch")
        rows = load(root / f"{phase}-placement.json")
        require(f.fixed_inventory(rows, routes, run["members"], 8) == run["placement"][phase],
                f"{phase} inventory differs from overlap routes")

    original = events["original_leader"]["routes"]
    replacement = events["replacement_leader"]["routes"]
    require(original["coordinator"] == replacement["coordinator"]
            and original["binding"] == replacement["binding"]
            and original["members"][1] == replacement["members"][1], "mixed overlap routes")
    fixed_cut(run["before"], 8, [10])
    before, after = run["before"]["incarnation"], run["recovered_v8"]["incarnation"]
    require(before not in placement_sessions and after not in placement_sessions, "borrowed placement session")
    require(before != after and run["minority"]["baseline"]["incarnation"] == after
            and run["minority"]["version"] == 12, "mixed fixture sessions or version")
    label_paths(run["label_paths"], before, after)
    require(events["original_id_visible"]["receipt"]["status"]["visible"] is True
            and run["duplicate_receipt"]["status"]["visible"] is True, "missing visible retry")
    end = (events["minority_rejected"]["monotonic_ns"] - events["kill_begin"]["monotonic_ns"]) / 1e6
    elapsed = run["labels_recovered_ms"]
    require(max(events[k]["elapsed_ms"] for k in ("v8_complete", "original_id_visible"))
            <= elapsed <= min(end, 30_000), "label recovery outside the paired recovery window")
    return elapsed / 1000


def verify_build(reports, revision, tree, actions_run, member_sha, gateway_sha):
    require(isinstance(tree, str) and re.fullmatch("[0-9a-f]{40}", tree), "expected checkout tree required")
    require(actions_run and len(actions_run) == 2 and
            all(re.fullmatch("[1-9][0-9]*", n) for n in actions_run), "expected Actions run and attempt required")
    for report in reports:
        require((report.get("revision"), report.get("tree")) == (revision, tree), "checkout provenance mismatch")
        require((report.get("run_id"), report.get("attempt")) == tuple(actions_run), "Actions run/attempt mismatch")
        for key, expected in (("member_sha256", member_sha), ("gateway_sha256", gateway_sha)):
            require(isinstance(expected, str) and re.fullmatch("[0-9a-f]{64}", expected)
                    and report[key] == expected, f"mismatched {key} against independent build")


def placement_retry(result):
    writes = result["writes"]
    failure, recovered = result["interrupted_write"], result["recovered_write"]
    edge = failure["edge"]
    require(type(edge) is int and 20 <= edge < 80 and failure in writes, "interrupted write missing")
    successes = [r for r in writes if "version" in r]
    require([r["edge"] for r in successes] == list(range(20, 20 + len(successes)))
            and all(a["version"] < b["version"] for a, b in zip(successes, successes[1:])), "nonsequential visible writes")
    require(any(recovered == dict(external_id=bytes([edge] * 16).hex(), **r)
                for r in successes if r["edge"] == edge), "placement retry receipt mismatch")
    require((failure["http"] == 503 and failure["code"] == "outcome_unknown")
            or (failure["http"] == 200 and failure["visible"] is False and failure["ordinal"] == recovered["version"]),
            "interrupted decision mismatch")
    current = result["current"]["version"]
    require(recovered["version"] <= current and any(r["version"] == current for r in successes),
            "unexpected latest fixed cut")
    fixed_cut(result["current"], current, [10, *(r["edge"] for r in successes if r["version"] <= current)])


def network_prepare(run, root, leader):
    marker = run["held_prepare"]
    txn, nonce = marker["transaction"], marker["nonce"]
    require(type(nonce) is int and 0 < nonce < 2**64 and
            type(txn) is list and len(txn) == 16 and any(txn) and
            all(type(n) is int and 0 <= n <= 255 for n in txn) and
            type(marker["node"]) is int and type(marker["shard"]) is int and
            marker == dict(stage="before_prepare", shard=7, node=leader,
                           nonce=nonce, transaction=txn), "invalid pre-forward Prepare identity")
    for phase in ("held", "released"):
        path = root / "prepare-witness" / f"{phase}.json"
        raw = load(path)
        require(json.dumps(raw, sort_keys=True) == json.dumps(marker, sort_keys=True)
                and f.sha256(path) == run[f"{phase}_sha256"], f"{phase} Prepare witness differs")

    external = "15" * 16
    require(run["request"] == dict(external_id=external, mutation=f.edge(21)), "wrong original request")
    pending = dict(type="write", external_id=external, transaction_id=bytes(txn).hex(),
                   status=dict(type="pending"))
    require(run["status_during_cut"] == run["status_before_retry"] == pending,
            "Prepare does not match pending transaction")
    committed = dict(pending, status=dict(type="committed", ordinal="9", visible=True))
    for key in ("original_retry", "duplicate_retry", "restored_retry"):
        require(run[key] == committed and run[key]["status"]["visible"] is True,
                f"{key} did not recover the same visible decision")


def network_elections(run):
    voters = {name: node for name, shard, node in f.MEMBERS if shard == 7}
    links = {f"{a}>{b}" for a in voters for b in voters if a != b}
    leaders = []
    term = 0
    for phase in ("original", "replacement", "second_election"):
        name, status = run[phase]["name"], run[phase]["status"]
        ident = status["identity"]
        require(name in voters and (not leaders or name != leaders[-1]) and
                type(ident["node"]) is int and type(status["leader"]) is int and
                type(status["term"]) is int and status["term"] > term and
                status["voters"] == sorted(voters.values()) and status["sequence"] > 0 and
                ident["group"] == ident["target"]["shard"] == 7 and
                ident["node"] == status["leader"] == voters[name], f"invalid {phase} leader")
        leaders.append(name)
        term = status["term"]

    for phase, isolated in (("cut", None), ("during_cut", None), ("heal_pair", leaders[0]),
                            ("rotate_cut", None), ("rotate_pair", leaders[1])):
        state = run[phase]
        blocked = sorted(link for link in links if not isolated or isolated in link.split(">"))
        require(state["blocked"] == blocked and set(state["links"]) == links and
                all(state["links"][link]["active"] == 0 for link in blocked), f"invalid blocked links at {phase}")
    for previous, current in (("heal_pair", "rotate_cut"), ("rotate_pair", "all_links_restored")):
        pair = links - set(run[previous]["blocked"])
        require(any(run[current]["links"][link]["connected"] > run[previous]["links"][link]["connected"]
                    for link in pair), f"no reconnection after {previous}")
    require(sum(v["interrupted"] for v in run["cut"]["links"].values()) >= 2 and
            sum(v["rejected"] for v in run["during_cut"]["links"].values()) > 0 and
            run["all_links_restored"]["blocked"] == [], "missing link interruption or restoration")
    for stage in (run, run["after_rotation"]):
        for name, group in (("meta", 9), ("other", 8)):
            seen = stage["unaffected_quorums"][name]
            require(seen["identity"]["group"] == group and seen["identity"]["node"] == seen["leader"] == 1
                    and seen["voters"] == [1] and seen["sequence"] > 0, f"missing {name} quorum")
    processes = run["processes"]
    require(set(processes) == {name for name, _, _ in f.MEMBERS} and
            len(set(processes.values())) == 5 and all(type(p) is int and p > 0 for p in processes.values())
            and run["after_rotation"]["processes"] == processes, "network cut changed processes")
    return voters[leaders[0]], leaders


def network_cut(root, revision, tree, actions_run, member_sha, gateway_sha):
    path = only(root, "fixed-network-cut-*/network-cut.json")
    run = load(path)
    verify_build([run], revision, tree, actions_run, member_sha, gateway_sha)
    require(run["environment"] == "single-host loopback directed Raft relay cut" and
            run["passed"] is True and "failure" not in run, "incomplete native network cut")
    leader, leaders = network_elections(run)
    network_prepare(run, path.parent, leader)
    clock = run["clock"]
    times = [clock[k] for k in ("held", "cut", "blocked", "released", "pair", "rotate")]
    require(all(type(t) in (int, float) and math.isfinite(t) for t in times) and
            all(a < b for a, b in zip(times, times[1:])), "invalid Prepare/cut order")
    for operation in ("read", "write"):
        at = clock[operation]
        require(clock["pair"] < at < clock["rotate"] and at - clock["pair"] <= 30,
                f"invalid pair recovery time for {operation}")
        for origin in ("cut", "pair"):
            require(math.isclose(at - clock[origin], run["timing_seconds"][f"{origin}_to_{operation}"],
                                 rel_tol=0, abs_tol=1e-6), "network cut clock mismatch")

    rejected = run["queries_during_cut"]
    require(set(rejected) == {"outgoing", "incoming"}, "missing partitioned query")
    for response in [*rejected.values(), run["old_route_after_election"]]:
        require(set(response) == {"http", "error"} and error_only(response["http"], response["error"]),
                "network cut leaked a query result")
    require(run["write_during_cut"] in [
        dict(http=503, error=dict(api="velagraph.http.preview1", error=dict(code=code)))
        for code in ("outcome_unknown", "rejected_outcome_uncertain")], "unexpected cut write")
    for key, version, ids in (("v8_before", 8, [10]), ("v8_after_election", 8, [10]),
                               ("v9_pair", 9, [10, 21]), ("v9_restored", 9, [10, 21]),
                               ("v10", 10, [10, 21, 22])):
        fixed_cut(run[key], version, ids)
    before, pair, restored = (run[k]["incarnation"] for k in ("v8_before", "v9_pair", "v9_restored"))
    require(len({before, pair, restored}) == 3 and run["v8_after_election"]["incarnation"] == pair and
            run["v10"]["incarnation"] == restored, "network cut gateway mismatch")
    label_paths(dict(before=run["labels_before"], after=run["labels_restored"]), before, restored)
    return dict(environment=run["environment"], leaders=leaders,
                ordinal=run["restored_retry"]["status"]["ordinal"],
                pair_to_read=run["timing_seconds"]["pair_to_read"],
                pair_to_write=run["timing_seconds"]["pair_to_write"])


def verify(root, revision, *, allow_legacy_overlap=False, tree=None, actions_run=None,
           member_sha=None, gateway_sha=None, image_id=None, excluded_containers=(), require_fixture=False):
    fixed = only(root, "velagraph-fixed-compose-*/result.json")
    held = only(root, "fixed-overlap-*/overlap.json")
    result, run = load(fixed), load(held)
    require(result["revision"] == revision and re.fullmatch("[0-9a-f]{40}", revision), "wrong checkout revision")
    if allow_legacy_overlap:
        require(all(v is None for v in (tree, actions_run, member_sha, gateway_sha, image_id)) and "revision" not in run
                and not any(k in r for r in (result, run) for k in ("tree", "run_id", "attempt")),
                "legacy inspection applies only to pre-revision overlap records")
    else:
        verify_build((result, run), revision, tree, actions_run, member_sha, gateway_sha)
    require(result["environment"] == run["environment"] == "single-host Docker Compose",
            "not two Compose runs")
    placement_ids, overlap_ids = containers(result["containers"]), containers(run["members"])
    require(placement_ids.isdisjoint(overlap_ids), "runs reused a container")
    require((placement_ids | overlap_ids).isdisjoint(excluded_containers),
            "default and optional runs reused a container")
    if image_id is not None:
        require(result["image"] == image_id, "unexpected default runtime image")
    for key in ("member_sha256", "gateway_sha256"):
        require(re.fullmatch("[0-9a-f]{64}", result[key]) and result[key] == run[key], f"mismatched {key}")
    require(result["placement_probe_sha256"] == result["member_sha256"] and result["image"] == run["image_id"]
            and re.fullmatch("sha256:[0-9a-f]{64}", result["image"]),
            "placement probe or runtime differs")
    old, new = result["old_leader"], result["new_leader"]
    voters = {name: node for name, shard, node in f.MEMBERS if shard == 7}
    require(voters[old[0]] == old[1]["leader"] and voters[new[0]] == new[1]["leader"] and old[0] != new[0] and new[1]["term"] > old[1]["term"] and
            result["exit_code"] == 137 and result["killed_container"] == result["containers"][old[0]],
            "placement run lacks a confirmed leader change")
    placement(result, fixed.parent)
    for key in ("before", "first", "reread"):
        fixed_cut(result[key], 8, [10])
    loss = result["quorum_loss"]
    require(loss["running_container"] == result["containers"][new[0]] and
            loss["killed_container"] == result["containers"][loss["killed_follower"]] and
            loss["exit_code"] == 137, "incorrect recorded minority container state")
    before, after = result["before"]["incarnation"], result["first"]["incarnation"]
    require(before != after and after == result["reread"]["incarnation"] == result["current"]["incarnation"],
            "placement gateway phases mixed")
    label_paths(result["label_paths"], before, after)
    placement_retry(result)
    quorum(loss, old[0], new[0])
    for key in ("kill_to_old_seconds", "kill_to_write_ack_seconds", "kill_to_verified_seconds"):
        require(type(result[key]) in (float, int) and 0 < result[key] < 30, f"{key} outside recovery bound")
    if not allow_legacy_overlap:
        clock = result["recovery_clock"]
        for stamp, interval in ((clock["first_v8"], "kill_to_old_seconds"),
                                (result["recovered_write"]["received"], "kill_to_write_ack_seconds"),
                                (clock["verified"], "kill_to_verified_seconds")):
            measured = stamp - clock["kill_begin"]
            require(0 < measured < 30 and math.isclose(measured, result[interval], rel_tol=0, abs_tol=1e-6),
                    f"placement {interval} differs from monotonic observations")
        require(clock["first_v8"] <= clock["verified"], "invalid placement timing order")
    read_s, write_s = overlap(run, held.parent)
    if not allow_legacy_overlap:
        visible = next(e["receipt"] for e in run["events"] if e["stage"] == "original_id_visible")
        require(run["duplicate_receipt"] == visible, "duplicate acknowledgement mismatch")
    extra = {}
    if require_fixture:
        require(not allow_legacy_overlap, "verified fixture requires strict build provenance")
        extra["overlap_labels_seconds"] = verify_fixture(run, held.parent, (before, after))
    return {**extra, "mode": "legacy-content-only" if allow_legacy_overlap else "strict",
            "environment": result["environment"], "revision": revision,
            "overlap_revision_recorded": "revision" in run,
            "placement_fixed_v8_seconds": result["kill_to_old_seconds"],
            "placement_original_id_seconds": result["kill_to_write_ack_seconds"],
            "overlap_fixed_v8_seconds": read_s, "overlap_original_id_seconds": write_s}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="runner evidence directory or extracted Actions ZIP")
    parser.add_argument("--revision", required=True, help="exact expected Git checkout SHA")
    parser.add_argument("--tree", help="Git tree of the expected checkout")
    parser.add_argument("--actions-run", nargs=2, metavar=("RUN_ID", "ATTEMPT"))
    parser.add_argument("--member-sha256", help="digest of the fixture executable selected by Cargo")
    parser.add_argument("--gateway-sha256", help="digest of the graph-service executable")
    parser.add_argument("--image-id", help="independent Docker image ID expected in both Compose reports")
    parser.add_argument("--require-fixture", action="store_true",
                        help="require same-election V8 inventories and label paths in the overlap")
    parser.add_argument("--require-network-cut", action="store_true",
                        help="also require the native link-cut drill from this exact build and run")
    parser.add_argument("--allow-legacy-overlap", action="store_true",
                        help="allow older archives without a revision field in overlap.json")
    args = parser.parse_args()
    try:
        if args.require_network_cut and args.allow_legacy_overlap:
            raise ValueError("network cut requires strict build provenance")
        summary = verify(args.root, args.revision, allow_legacy_overlap=args.allow_legacy_overlap,
                         tree=args.tree, actions_run=args.actions_run, member_sha=args.member_sha256,
                         gateway_sha=args.gateway_sha256, image_id=args.image_id,
                         require_fixture=args.require_fixture)
        if args.require_network_cut:
            summary["network_cut"] = network_cut(args.root, args.revision, args.tree, args.actions_run,
                                                 args.member_sha256, args.gateway_sha256)
        if args.image_id is not None:
            summary["verified_image_id"] = args.image_id
        print(json.dumps(summary))
    except (OSError, ValueError, KeyError, TypeError, IndexError, StopIteration, OverflowError) as exc:
        parser.exit(1, f"Invalid Compose evidence: {exc}\n")


if __name__ == "__main__":
    main()
