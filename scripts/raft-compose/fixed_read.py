#!/usr/bin/env python3
"""Reopen a certified cut after a data leader is killed in five managed containers."""
import argparse
from contextlib import contextmanager
import http.client
import json
import os
from pathlib import Path
from queue import Empty, Queue
import signal
import subprocess
import tempfile
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from placement import graph_keys
from run import Cluster, NODES, sha256, until

# The managed gateway's fixed mapping is partition == shard. Group 9 coordinates 7 and 8.
MEMBERS = [(name, {1: 9, 2: 7, 3: 8}[group], node) for name, group, node in NODES]
OUTGOING = {"partition": 7, "text": "g.V(1).out('knows').path()"}
INCOMING = {"partition": 8, "text": "g.V(1).in('knows').path()"}
SOURCE = dict(partition=7, id="1")
TARGET = dict(partition=8, id="1")

TEAM = dict(partition=7, id="2")
# External write ID, qualified endpoints and source-owned edge IDs. The two
# mentors edges represent distinct paths even though both end at the same team.
LABEL_VERTICES = [(1, SOURCE, ["person"]), (2, TARGET, ["person"]), (4, TEAM, ["team"])]
LABEL_EDGES = [(3, 10, SOURCE, TARGET, "knows"), (5, 11, SOURCE, TARGET, "ignores"),
               (6, 10, TARGET, TEAM, "mentors"), (7, 14, TARGET, TEAM, "mentors"),
               (8, 15, TARGET, TEAM, "ignores")]


def compose_provenance():
    checkout = Path(__file__).resolve().parent
    revision, tree = subprocess.check_output(
        ["git", "-C", str(checkout), "rev-parse", "HEAD", "HEAD^{tree}"], text=True).splitlines()
    return dict(revision=revision, tree=tree, run_id=os.getenv("GITHUB_RUN_ID"),
                attempt=os.getenv("GITHUB_RUN_ATTEMPT"))


def post(address, action, body, *, socket_timeout=6):
    request = Request(f"http://{address}/preview1/{action}", json.dumps(body).encode(),
                      {"Content-Type": "application/json"})
    with urlopen(request, timeout=socket_timeout) as response:
        return json.load(response)["result"]


def write_id(external):
    return bytes([external] * 16).hex()


def write_once(address, external, mutation):
    external_id = write_id(external)
    reply = post(address, "writes:submit", dict(external_id=external_id, mutation=mutation))
    status = reply["status"]
    if (reply["external_id"] != external_id or status["type"] != "committed"
            or not isinstance(status["visible"], bool)):
        raise RuntimeError(f"expected a commit for the original request: {reply}")
    return int(status["ordinal"]), status["visible"]


def submit(address, external, mutation):
    ordinal, visible = write_once(address, external, mutation)
    if not visible:
        raise RuntimeError(f"fixture write {external} committed at {ordinal} but is not visible")
    return ordinal


def edge(local_id, origin=SOURCE, end=TARGET, label="knows"):
    return {"type": "create_edge", "edge": {"id": str(local_id), "from": origin, "to": end,
                                            "label": label, "properties": {}}}


def paths(ids, origin, end, owner=7):
    return [dict(type="path", elements=[dict(type="vertex", **origin),
                                        dict(type="edge", partition=owner, id=str(i)),
                                        dict(type="vertex", **end)]) for i in ids]


def open_query(address, version, query, *, socket_timeout=6):
    return post(address, "queries:open", dict(read=dict(type="exact", version=str(version)),
                ttl_millis=60000, query=query, page_size=64), socket_timeout=socket_timeout)


def read_query(address, version, query, expected, *, socket_timeout=6):
    reply = open_query(address, version, query, socket_timeout=socket_timeout)
    session, page = reply["session"], reply["page"]
    if (session["version"] != str(version) or reply["query"] != query
            or page != dict(rows=expected, total=len(expected), offset=0,
                            next=None, completeness="unverified")):
        raise RuntimeError(f"wrong fixed cut at {version}: {reply}")
    post(address, "queries:close", dict(session=session))
    return dict(version=version, incarnation=session["incarnation"], query=query, expected=expected, actual=page)


def read_cut(address, version, ids):
    outgoing = read_query(address, version, OUTGOING, paths(ids, SOURCE, TARGET))
    incoming = read_query(address, version, INCOMING, paths(ids, TARGET, SOURCE))
    if incoming["incarnation"] != outgoing["incarnation"]:
        raise RuntimeError("gateway changed during a paired read")
    return dict(version=version, incarnation=outgoing["incarnation"], outgoing=outgoing, incoming=incoming)


def _seed_error_code(error):
    # Retain only known preview1 write codes, never headers, reason or raw body.
    try:
        with error:
            body = error.read(4097)
        if len(body) > 4096:
            return None
        reply = json.loads(body)
        code = reply["error"]["code"]
        if reply["api"] == "velagraph.http.preview1" and code in (
                "unknown_graph", "invalid_argument", "identity_mismatch", "resource_exhausted",
                "rejected_outcome_uncertain", "precondition_failed", "outcome_unknown"):
            return code
    except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError, RecursionError):
        pass
    return None


def seed_label_fixture(address, *, evidence=None):
    versions = []

    def seed(request_id, mutation):
        try:
            versions.append(submit(address, request_id, mutation))
        except HTTPError as error:
            if evidence is None:
                raise
            external_id = write_id(request_id)
            evidence["seed_failure"] = dict(
                stage="seed", operation=mutation["type"], position=len(versions) + 1,
                visible_ordinals=versions.copy(), external_id=external_id,
                http=error.code, error_code=_seed_error_code(error))
            raise RuntimeError(f"seed write {external_id} returned HTTP {error.code}") from None

    for request_id, vertex, labels in LABEL_VERTICES:
        seed(request_id, dict(type="create_vertex", partition=vertex["partition"],
                              vertex=dict(id=vertex["id"], labels=labels, properties={})))
    for request_id, local_id, source, target, label in LABEL_EDGES:
        seed(request_id, edge(local_id, source, target, label))
    if versions != list(range(1, 9)):
        raise RuntimeError(f"expected fixture commit versions 1 through 8, got {versions}")
    return versions[-1]


def read_label_paths(address, version):
    evidence = {}
    cases = [("matching", "knows", "mentors", 2), ("distractor", "ignores", "ignores", 1)]
    for name, first_label, second_label, count in cases:
        # Reverse traversal reverses the path, but retains the canonical edge owners.
        expected = []
        for _, first, source, via, label in LABEL_EDGES:
            if source != SOURCE or label != first_label:
                continue
            for _, second, start, target, next_label in LABEL_EDGES:
                if start == via and next_label == second_label and target == TEAM:
                    expected.append([dict(type="vertex", **source),
                                     dict(type="edge", partition=source["partition"], id=str(first)),
                                     dict(type="vertex", **via),
                                     dict(type="edge", partition=via["partition"], id=str(second)),
                                     dict(type="vertex", **target)])
        if len(expected) != count:
            raise RuntimeError(f"{name} fixture requires {count} qualifying paths, found {len(expected)}")
        outgoing = dict(partition=SOURCE["partition"], text=f"g.V(1).out('{first_label}').out('{second_label}').path()")
        incoming = dict(partition=TEAM["partition"], text=f"g.V(2).in('{second_label}').in('{first_label}').path()")
        evidence[name] = dict(
            outgoing=read_query(address, version, outgoing, [dict(type="path", elements=p) for p in expected]),
            incoming=read_query(address, version, incoming, [dict(type="path", elements=p[::-1]) for p in expected]))
    return evidence


@contextmanager
def gateway(binary, config, root, phase, address, *, grpc=False, timeout_ms=5000):
    with gateway_process(binary, config, root, phase, address,
                         grpc=grpc, timeout_ms=timeout_ms) as (bound, _):
        yield bound


@contextmanager
def gateway_process(binary, config, root, phase, address, *, grpc=False, timeout_ms=5000):
    path = root / f"{phase}-config.json"
    path.write_text(json.dumps(config))
    ready = root / f"{phase}-gateway.json"
    with ready.open("w") as out, (root / f"{phase}-gateway.log").open("w") as err:
        proc = subprocess.Popen([binary, "--allow-insecure-development", "--config", path,
                                "--http", address, *(["--grpc", "127.0.0.1:0"] if grpc else []),
                                "--timeout-ms", str(timeout_ms), "--drain-timeout-ms", "1000"],
                                stdout=out, stderr=err)
        try:
            def started():
                if proc.poll() is not None:
                    raise RuntimeError(f"{phase} gateway exited: see {err.name}")
                line = ready.read_text()
                return json.loads(line)["http"] if line.endswith("\n") else None
            bound = until(started, phase, time.monotonic() + 15)
            if phase == "before":
                verify_fresh_fixture(bound)
            yield bound, proc
        finally:
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(8)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def unavailable_write(error, edge_id, started):
    detail = json.load(error)["error"]["code"]
    if error.code != 503 or detail != "outcome_unknown":
        raise RuntimeError(f"unexpected write error {error.code} {detail}") from error
    return dict(edge=edge_id, started=started, http=503, code=detail, unavailable=time.monotonic())


def writer(address, commits, stop, attempts, interruptions):
    try:
        for local_id in range(20, 80):
            decided = None
            while not stop.is_set():
                started = time.monotonic()
                try:
                    version, visible = write_once(address, local_id, edge(local_id))
                except HTTPError as error:
                    observation = unavailable_write(error, local_id, started)
                except (ConnectionResetError, http.client.RemoteDisconnected):
                    observation = None
                except URLError as error:
                    if not isinstance(error.reason, (ConnectionRefusedError, ConnectionResetError)):
                        raise
                    observation = None
                else:
                    if decided is not None and decided != version:
                        raise RuntimeError(f"retry of edge {local_id} changed ordinal {decided} to {version}")
                    if visible:
                        stamp = time.monotonic()
                        commits.put((stamp, local_id, version))
                        attempts.append(dict(edge=local_id, version=version, received=stamp))
                        break
                    decided = version
                    observation = dict(edge=local_id, started=started, http=200,
                                       ordinal=version, visible=False, received=time.monotonic())
                if observation is not None:
                    interruptions.put(observation)
                    attempts.append(observation)
                else:
                    attempts.append(dict(edge=local_id, unavailable=time.monotonic()))
                stop.wait(0.05)
            if stop.wait(0.1):
                return
        raise RuntimeError("fixture write limit exhausted")
    except Exception as error:
        commits.put(error)
        interruptions.put(error)


def committed_after(commits, start, deadline):
    while time.monotonic() < deadline:
        try:
            item = commits.get(timeout=max(0, deadline - time.monotonic()))
        except Empty:
            break
        if isinstance(item, Exception):
            raise item
        if item[0] > start:
            return item
    raise RuntimeError("no visible write before recovery deadline")


def probe_fixed_handler(endpoint):
    # The empty protobuf message reaches the fixed-read handler but cannot open
    # a session. A published port, connection error or unimplemented RPC cannot pass.
    method = "/velagraph.internal.query.v1.FixedQueryService/OpenFixed"
    headers = subprocess.check_output(
        ["curl", "--silent", "--show-error", "--noproxy", "*", "--http2-prior-knowledge", "--max-time", "3",
         "--header", "content-type: application/grpc", "--header", "te: trailers", "--data-binary", "@-",
         "--dump-header", "-", "--output", os.devnull, f"http://{endpoint}{method}"],
        input=bytes(5), timeout=5).decode("ascii").lower().splitlines()
    if not headers or headers[0].strip() != "http/2 200":
        raise RuntimeError(f"minority endpoint returned unexpected HTTP status: {headers}")
    if "grpc-status: 3" not in headers:
        raise RuntimeError(f"minority fixed-read handler did not return INVALID_ARGUMENT: {headers}")
    return dict(endpoint=endpoint, method=method, grpc_status="INVALID_ARGUMENT")


def verify_quorum_loss(address, topology, old_name, leader, *, mixed_probe=None, suspend=None):
    # Both edges are owned by shard 8. One full path is local and the other
    # needs shard 7 to validate the endpoint and reverse record.
    local_vertex = dict(partition=8, id="2")
    submit(address, 110, dict(type="create_vertex", partition=8,
                              vertex=dict(id="2", labels=["team"], properties={})))
    submit(address, 111, edge(11, TARGET, local_vertex, "links"))
    version = submit(address, 112, edge(12, TARGET, SOURCE, "links"))
    query = dict(partition=8, text="g.V(1).out('links').path()")
    local_path = paths([11], TARGET, local_vertex, owner=8)
    cross_path = paths([12], TARGET, SOURCE, owner=8)
    baseline = read_query(address, version, query, local_path + cross_path)

    follower, = [name for name, shard, _ in MEMBERS if shard == 7 and name not in (old_name, leader)]
    if mixed_probe:
        mixed_probe("healthy", version)
    if suspend:
        suspend(follower)
    else:
        topology.kill(follower)
    start = time.monotonic()
    try:
        returned = open_query(address, version, query)
    except HTTPError as error:
        body = json.load(error)
        code = body.get("error", {}).get("code")
        # The preview1 outer request timer can expire before the shard returns
        # its query-specific status. Both paths must return only an error.
        allowed = {(503, "outcome_unknown"), (503, "query_unavailable"), (504, "query_deadline")}
        if ((error.code, code) not in allowed
                or body != {"api": "velagraph.http.preview1", "error": {"code": code}}):
            raise RuntimeError(f"unexpected quorum-loss response: HTTP {error.code} {body}") from error
        rejected = dict(http=error.code, body=body, seconds=time.monotonic()-start)
    else:
        raise RuntimeError(f"fresh fixed query succeeded without a required quorum: {returned}")
    controls = {name: topology.ready(name) for name, shard, _ in MEMBERS if shard in (8, 9)}
    if not all(controls.values()):
        raise RuntimeError("coordinator or healthy participant has no quorum sample")
    deadline = time.monotonic() + 5
    healthy = {name: until(lambda: find_live(topology, name, sample), f"{name} quorum", deadline)
               for name, sample in controls.items()}
    if mixed_probe:
        mixed_probe("minority", version)
    fault = {"suspended_follower" if suspend else "killed_follower": follower}
    return dict(**fault, version=version, query=query, baseline=baseline, healthy_path=local_path[0],
                minority=leader, minority_rpc=probe_fixed_handler(topology.port(leader, 7002)), healthy=healthy, rejected=rejected)


def verify_fresh_fixture(address):
    query = dict(partition=7, text="g.V(1)")
    reply = post(address, "queries:open", dict(read=dict(type="latest"), ttl_millis=60000,
                                               query=query, page_size=1))
    session = reply["session"]
    try:
        empty = dict(rows=[], total=0, offset=0, next=None, completeness="unverified")
        if session["version"] != "0" or reply["query"] != query or reply["page"] != empty:
            raise RuntimeError(f"fixture must start at empty version 0, observed version {session['version']}")
    finally:
        post(address, "queries:close", dict(session=session))


def fixed_inventory(reports, config, containers, version):
    vertices = [(v["partition"], int(v["id"])) for _, v, _ in LABEL_VERTICES]
    edges = [(s["partition"], int(s["id"]), label, eid, t["partition"], int(t["id"]))
             for _, eid, s, t, label in LABEL_EDGES]
    roles = {(shard, node): name for name, shard, node in MEMBERS}
    by_shard = {r["shard"]: r for r in reports}
    if len(reports) != 2 or len(config["members"]) != 2 or set(by_shard) != {7, 8}:
        raise ValueError("expected exactly two participant inventories")
    inventory = []
    for route in config["members"]:
        identity = route["identity"]
        partition = identity["target"]["shard"]
        report = by_shard[partition]
        service = roles[(partition, identity["node"])]
        expected = graph_keys(partition, vertices, edges)
        actual = sorted(bytes(k).hex() for k in report["keys"])
        if (report["identity"] != identity or identity["group"] != partition or report["endpoint"] != route["endpoint"]
                or report["epoch"] != identity["target"]["epoch"] or report["version"] != version
                or report["applied_prefix"] < version or actual != expected):
            raise ValueError(f"incorrect placement on {service} at V{version}: {report}")
        inventory.append(dict(service=service, container=containers[service], partition=partition,
                              vertices=[dict(vertex=v, labels=labels) for _, v, labels in LABEL_VERTICES
                                        if v["partition"] == partition],
                              owned_edges=[edge(i, s, t, label)["edge"] for _, i, s, t, label in LABEL_EDGES
                                           if s["partition"] == partition],
                              expected_keys=expected, actual_keys=actual,
                              **{k: v for k, v in report.items() if k != "keys"}))
    if {r["partition"] for r in inventory} != {7, 8} or len({r["container"] for r in inventory}) != 2:
        raise ValueError("expected two distinct owners")
    return inventory


def collect_placement(helper, root, phase, config, containers, version):
    path = root / f"{phase}-placement.json"
    env = dict(os.environ, FIXED_PLACEMENT_ROUTES=json.dumps(config),
               FIXED_PLACEMENT_VERSION=str(version), FIXED_PLACEMENT_OUTPUT=str(path))
    with (root / f"{phase}-placement.log").open("w") as log:
        subprocess.run([helper, "compose_fixed::placement", "--exact", "--ignored", "--nocapture"],
                       env=env, stdout=log, stderr=subprocess.STDOUT, timeout=25, check=True)
    reports = json.loads(path.read_text())
    inventory = fixed_inventory(reports, config, containers, version)
    if phase == "after":
        # Keep the real reports intact. Both partitions own an edge numbered 10.
        swapped = [dict(r, keys=r["keys"].copy()) for r in reports]
        indices = []
        for r in swapped:
            canonical = b"graph/v2/p/" + r["shard"].to_bytes(4, "big") + b"/edge/" + (10).to_bytes(8, "big")
            indices.append(r["keys"].index(list(canonical)))
        left, right = (r["keys"] for r in swapped)
        i, j = indices
        left[i], right[j] = right[j], left[i]
        try:
            fixed_inventory(swapped, config, containers, version)
        except ValueError as exc:
            (root / "wrong-owner-placement.json").write_text(json.dumps(
                dict(version=version, swapped_edge_id=10, rejection=str(exc), reports=swapped), indent=2))
        else:
            raise AssertionError("equal-ID edge records on the wrong shards were accepted")
    return inventory


def scenario(binary, root, topology, placement=None, *, go_probe=None, mixed_probe=None, suspend=None):
    inventories = {}
    # Discover the elected identity before constructing each gateway route.
    old_name, old_status, config = routes(topology, None, 0)
    stop, commits, attempts, interruptions = threading.Event(), Queue(), [], Queue()
    worker = None
    try:
        with gateway(binary, config, root, "before", "127.0.0.1:0", grpc=bool(go_probe or mixed_probe)) as address:
            old_version = seed_label_fixture(address)
            before = read_cut(address, old_version, [10])
            labels_before = read_label_paths(address, old_version)
            if go_probe:
                go_probe("before", "before")
            if placement:
                inventories["before"] = placement("before", config, old_version)
            worker = threading.Thread(target=writer, args=(address, commits, stop, attempts, interruptions))
            worker.start()
            committed_after(commits, 0, time.monotonic() + 10)
            sample = topology.ready(old_name)
            if not sample or sample["term"] != old_status["term"]:
                raise RuntimeError("original leader changed before fault injection")
            victim = until(lambda: find_live(topology, old_name, sample), "original leader", time.monotonic() + 5)
            if victim["identity"] != old_status["identity"]:
                raise RuntimeError("original identity changed before fault injection")
            start = time.monotonic()
            topology.kill(old_name)
            killed = time.monotonic()
            # The old HTTP listener must observe the bad route before it is stopped.
            while True:
                try:
                    failure = interruptions.get(timeout=max(0, start + 20 - time.monotonic()))
                except Empty:
                    raise RuntimeError("live gateway never reported an interrupted write") from None
                if isinstance(failure, Exception):
                    raise failure
                if failure["started"] >= killed:
                    break
            unavailable = failure
            if failure["http"] == 200:
                # An already-decided write can report visible=false on the old
                # route. Require a separate write with a fresh identity to get 503.
                started = time.monotonic()
                try:
                    write_once(address, 113, edge(13, label="outage-probe"))
                except HTTPError as error:
                    unavailable = unavailable_write(error, 13, started)
                    unavailable["external_id"] = 113
                else:
                    raise RuntimeError("fresh write succeeded through the dead route")
        new_name, new_status, config = routes(topology, old_name, old_status["term"])
        with gateway(binary, config, root, "after", address, grpc=bool(go_probe or mixed_probe)) as recovered:
            first = read_cut(recovered, old_version, [10])
            if before["incarnation"] == first["incarnation"]:
                raise RuntimeError("gateway incarnation did not change")
            first_done = time.monotonic()
            committed_after(commits, first_done, start + 30)
            _, last, new_version = committed_after(commits, first_done, start + 30)
            again = read_cut(recovered, old_version, [10])
            if new_version <= old_version:
                raise RuntimeError("writer did not advance the certified version")
            current = read_cut(recovered, new_version, [10, *range(20, last + 1)])
            verified = time.monotonic()
            elapsed = verified - start
            stop.set()
            worker.join(8)
            if worker.is_alive() or elapsed > 30:
                raise RuntimeError(f"writer or recovery exceeded its bound ({elapsed:.3f}s)")
            # Surface a background failure even if the reader already obtained its receipts.
            while not commits.empty():
                item = commits.get_nowait()
                if isinstance(item, Exception):
                    raise item
            recovered_writes = [r for r in attempts if r["edge"] == failure["edge"] and "version" in r]
            if len(recovered_writes) != 1 or not start <= recovered_writes[0]["received"] <= start + 30:
                raise RuntimeError(f"missing timely visible retry for interrupted edge {failure['edge']}")
            retry = recovered_writes[0]
            labels_after = read_label_paths(recovered, old_version)
            if go_probe:
                go_probe("after", "after")
            if placement:
                inventories["after"] = placement("after", config, old_version)
            quorum_loss = verify_quorum_loss(recovered, topology, old_name, new_name,
                                             mixed_probe=mixed_probe, suspend=suspend)
            if go_probe:
                go_probe("minority", "after")
            return dict(**({"placement": inventories} if placement else {}),
                        quorum_loss=quorum_loss, before=before, first=first, reread=again, current=current, writes=attempts,
                        label_paths=dict(vertices=[dict(vertex=v, labels=labels) for _, v, labels in LABEL_VERTICES],
                                         edges=[edge(i, s, t, label)["edge"] for _, i, s, t, label in LABEL_EDGES],
                                         before=labels_before, after=labels_after),
                        interrupted_write=failure, unavailable_write=unavailable,
                        old_leader=[old_name, victim], new_leader=[new_name, new_status],
                        recovered_write=dict(external_id=bytes([retry["edge"]] * 16).hex(), **retry),
                        recovery_clock=dict(kill_begin=start, first_v8=first_done, verified=verified),
                        kill_to_write_ack_seconds=retry["received"]-start,
                        kill_to_old_seconds=first_done-start, kill_to_verified_seconds=elapsed)
    finally:
        stop.set()
        if worker is not None:
            worker.join(8)


def find_live(topology, name, previous):
    current = topology.ready(name)
    if (current and current["term"] == previous["term"] and current["identity"] == previous["identity"]
            and current["sequence"] > previous["sequence"]):
        return current


class ManagedCompose(Cluster):
    def configure(self, root, member):
        services = {}
        for name, shard, node in MEMBERS:
            peers = {i: f"{n}:7000" for n, s, i in MEMBERS if s == shard}
            services[name] = dict(entrypoint=["/fixture/member", "compose_fixed::member", "--exact",
                                              "--ignored", "--nocapture"], command=[],
                                  volumes=[dict(type="bind", source=str(member.resolve()),
                                                target="/fixture/member", read_only=True)],
                                  environment=dict(FIXED_SHARD=str(shard), FIXED_NODE=str(node),
                                      FIXED_PEERS=json.dumps(peers), FIXED_DIRECTORY="/var/lib/raft",
                                      FIXED_RAFT="0.0.0.0:7000", FIXED_MANAGED="0.0.0.0:7001",
                                      FIXED_GRAPH="0.0.0.0:7002"))
        overlay = root / "fixed-compose.json"
        overlay.write_text(json.dumps(dict(services=services)))
        self.command.extend(["-f", str(overlay)])

    def ready(self, name):
        res = subprocess.run([*self.command, "exec", "-T", name, "cat", "/var/lib/raft/serving.json"],
                             env=self.env, capture_output=True, text=True, timeout=5)
        return json.loads(res.stdout) if res.returncode == 0 else None


def routes(topology, exclude, previous_term):
    deadline = time.monotonic() + 30
    seen = {}
    def find(shard):
        for name, s, node in MEMBERS:
            if shard != s or name == exclude:
                continue
            status = topology.ready(name)
            if status is None:
                continue
            identity = status["identity"]
            if (identity["group"] != shard or identity["node"] != node or status["leader"] != node
                    or status["voters"] != [i for _, group, i in MEMBERS if group == shard]):
                raise RuntimeError(f"wrong serving replica: {name} {status}")
            previous = seen.get(name)
            seen[name] = status
            if (previous and previous["term"] == status["term"] and status["sequence"] > previous["sequence"]
                    and (shard != 7 or status["term"] > previous_term)):
                return name, status
    roles = [until(lambda: find(shard), f"managed shard {shard}", deadline) for shard in (9, 7, 8)]
    endpoints = [dict(identity=status["identity"], endpoint=topology.port(name, 7001))
                 for name, status in roles]
    for item, (name, _) in zip(endpoints[1:], roles[1:]):
        item["graph_endpoint"] = topology.port(name, 7002)
    return roles[1][0], roles[1][1], dict(binding=roles[0][1]["binding"], coordinator=endpoints[0], members=endpoints[1:])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--member", required=True, type=Path, help="Linux managed_process test executable")
    parser.add_argument("--gateway", required=True, type=Path, help="host graph-service executable")
    parser.add_argument("--image", required=True, help="compatible local Linux runtime image")
    parser.add_argument("--placement-probe", type=Path, help="host managed_process executable for exact-version key checks")
    args = parser.parse_args()
    if not all(os.access(p, os.X_OK) for p in [args.member, args.gateway]):
        parser.error("both binaries must be executable")
    if args.placement_probe and not os.access(args.placement_probe, os.X_OK):
        parser.error("placement probe must be executable on the host")
    root = Path(tempfile.mkdtemp(prefix="velagraph-fixed-compose-"))
    print(f"Evidence directory: {root}", flush=True)
    image_id = subprocess.check_output(["docker", "image", "inspect", "--format", "{{.Id}}", args.image], text=True).strip()
    cluster = ManagedCompose(image_id, None)
    cluster.configure(root, args.member)
    try:
        cluster.compose("up", "-d", timeout=60)
        containers = {name: cluster.compose("ps", "-q", name, text=True, capture_output=True).stdout.strip()
                      for name, _, _ in MEMBERS}
        if len(set(containers.values())) != 5 or not all(containers.values()):
            raise RuntimeError(f"expected five distinct running containers: {containers}")
        def placement(phase, config, version):
            return collect_placement(args.placement_probe.resolve(), root, phase, config, containers, version)

        result = scenario(args.gateway.resolve(), root, cluster, placement if args.placement_probe else None)
        if args.placement_probe:
            result["placement_probe_sha256"] = sha256(args.placement_probe)
        victim = containers[result["old_leader"][0]]
        follower = containers[result["quorum_loss"]["killed_follower"]]
        for killed_id in (victim, follower):
            state = json.loads(subprocess.check_output(["docker", "inspect", "--format",
                               "{{json .State}}", killed_id], text=True))
            if state["Running"] or state["ExitCode"] != 137:
                raise RuntimeError(f"voter {killed_id} did not exit on SIGKILL: {state}")
        survivor = containers[result["quorum_loss"]["minority"]]
        running = subprocess.check_output(["docker", "inspect", "--format", "{{.State.Running}}", survivor],
                                          text=True).strip()
        if running != "true":
            raise RuntimeError(f"minority voter {survivor} is no longer running")
        result["quorum_loss"]["running_container"] = survivor
        result.update(containers=containers, killed_container=victim, exit_code=137)
        result["quorum_loss"].update(killed_container=follower, exit_code=137)
        result.update(image=image_id, member_sha256=sha256(args.member), gateway_sha256=sha256(args.gateway),
                      **compose_provenance(),
                      environment="single-host Docker Compose")
        (root / "result.json").write_text(json.dumps(result, indent=2))
        print(f"PASS: fixed V={result['before']['version']}, newer V={result['current']['version']}")
    finally:
        try:
            with (root / "containers.log").open("w") as log:
                cluster.compose("logs", "--no-color", stdout=log, timeout=30)
        finally:
            cluster.compose("down", "-v", timeout=60)


if __name__ == "__main__":
    main()
