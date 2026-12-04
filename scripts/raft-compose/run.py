#!/usr/bin/env python3
"""Check observed cross-partition graph paths through a containerized Raft election."""

import argparse
import hashlib
from collections import Counter
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
sys.path.insert(0, str(HERE.parent))
from graph_client_demo import expect_failure, invoke, run_client
from write_retry import build_compose_helper, retry_original, submit_with_lost_reply, verify_retry_state

# Service name, group, replica. Partitions 10 and 20 are assigned explicitly.
NODES = [("meta", 1, 1), ("voter1", 2, 1), ("voter2", 2, 2), ("voter3", 2, 3), ("other", 3, 1)]
P1, P2 = 10, 20
VERTICES = [(P1, 1, "person"), (P2, 1, "team")]
# Owner is the source partition. Local vertex 1 exists on both partitions.
EDGES = [(P2, "knows", 7, P1), (P1, "returns", 7, P2),
         (P2, "ignores", 8, P1), (P2, "knows", 9, P2)]


class Cluster:
    def __init__(self, image, ctl):
        self.env = dict(os.environ, VELAGRAPH_NODE_IMAGE=image)
        self.project = f"velagraph-raft-{uuid.uuid4().hex}"
        self.command = ["docker", "compose", "-p", self.project, "-f", str(HERE / "compose.yaml")]
        self.ctl = ctl
        self.control = {}
        self.graph = {}

    def compose(self, *args, **options):
        return subprocess.run([*self.command, *args], env=self.env, check=True, **options)

    def port(self, service, port):
        return self.compose("port", service, str(port), capture_output=True,
                            text=True, timeout=10).stdout.strip()

    def status(self, name, timeout=6):
        result = subprocess.run([self.ctl, self.control[name], "status"],
                                capture_output=True, text=True, timeout=timeout, check=True)
        return json.loads(result.stdout)["Status"]

    def kill(self, name):
        self.compose("kill", "-s", "SIGKILL", name, timeout=10)


def until(probe, description, deadline):
    last = ""
    while time.monotonic() < deadline:
        try:
            result = probe()
        except subprocess.CalledProcessError as error:
            last = error.stderr
        else:
            if result and time.monotonic() <= deadline:
                return result
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    raise RuntimeError(f"timed out waiting for {description}: {last}")


def elected(cluster, candidates, deadline, previous_term=0):
    for replica in candidates:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            status = cluster.status(f"voter{replica}", timeout=min(6, remaining))
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            continue
        if (status["id"] == status["leader"] == replica and status["raft"]["role"] == "Leader"
                and status["raft"]["term"] > previous_term):
            return status
    return None


def recover_leader(cluster, root, client, before, survivors, start, request_id):
    deadline = start + 30
    candidates = list(survivors)

    def probe():
        leader = elected(cluster, candidates, deadline, before["raft"]["term"])
        if leader is None:
            return None
        if request_id is None:
            return leader, {}
        duplicate = retry_original(cluster, root, client, leader["id"], start, deadline, request_id)
        if duplicate is not None:
            return leader, {"write_retry": duplicate}
        # A survivor can briefly still report itself as leader after rejecting a write.
        candidates.remove(leader["id"])
        candidates.append(leader["id"])
        return None

    return until(probe, "new leader and original write" if request_id is not None else "new leader",
                 deadline)


def prepare(cluster, root, client):
    routes = []
    for name, group, replica in NODES:
        cluster.control[name] = cluster.port(name, 7001)
        cluster.graph[name] = cluster.port(name, 7002)
        routes.append(dict(group=group, node=replica, endpoint=cluster.graph[name]))
        until(lambda: cluster.status(name)["id"] == replica, f"{name} control", time.monotonic() + 30)

    config = root / "client.json"
    config.write_text(json.dumps(dict(version=1, timeout_ms=5000,
        metadata=dict(group=1, shard=101, epoch=1, replicas=[1]), metadata_node=1,
        metadata_nodes=routes[:1], data_nodes=routes[1:])))
    # Graph service readiness includes the applied ownership and bound RPC identity.
    def metadata(route):
        group, node, address = route["group"], route["node"], route["endpoint"]
        shard = 100 + group
        result = subprocess.run(
            [client, "--allow-insecure-development", "rpc", "metadata", "--endpoint", address,
             "--group", str(group), "--node", str(node), "--shard", str(shard)],
            capture_output=True, text=True, timeout=7, check=True,
        )
        output = json.loads(result.stdout)["output"]
        if (output["shard"], output["epoch"]) != (shard, 1):
            raise RuntimeError(f"wrong shard ownership on {route}: {output}")
        return True

    for route in routes:
        until(lambda: metadata(route), f"graph endpoint {route}", time.monotonic() + 30)
    for partition, group, replicas in [(P1, 2, [1, 2, 3]), (P2, 3, [1])]:
        placement = dict(version=1, group=group, shard=100 + group, epoch=1, replicas=replicas)
        path = root / f"placement-{partition}.json"
        path.write_text(json.dumps(placement))
        invoke(client, config, "catalog", "register", "--partition", str(partition), "--file", str(path))
        lookup = invoke(client, config, "catalog", "lookup", "--partition", str(partition))
        if lookup["placement"] != {k: v for k, v in placement.items() if k != "version"}:
            raise RuntimeError(f"incorrect partition placement: {lookup}")
    for partition, vertex, label in VERTICES:
        path = root / f"vertex-{partition}.json"
        path.write_text(json.dumps(dict(version=1, id=vertex, labels=[label], properties={})))
        invoke(client, config, "experimental", "vertex", "create", "--partition", str(partition), "--file", str(path))
    for source, label, edge, target in EDGES:
        invoke(client, config, "experimental", "edge", "create", "--from", f"{source}:1",
               "--to", f"{target}:1", "--id", str(edge), "--label", label)
    return config


def paths(partitions, edges):
    elements = [dict(type="vertex", partition=partitions[0], id=1)]
    for partition, (owner, edge) in zip(partitions[1:], edges):
        elements.extend([dict(type="edge", partition=owner, id=edge),
                         dict(type="vertex", partition=partition, id=1)])
    return dict(type="path", elements=elements)


CASES = [
    ("g.V(1).out('knows').path()", [paths([P2, P1], [(P2, 7)]), paths([P2, P2], [(P2, 9)])]),
    ("g.V(1).hasLabel('team').out('knows').hasLabel('person').out('returns').path()", [paths([P2, P1, P2], [(P2, 7), (P1, 7)])]),
    ("g.V(1).in('returns').in('knows').path()", [paths([P2, P1, P2], [(P1, 7), (P2, 7)])]),
]


def query_args(query):
    return ["experimental", "observed-query", "--start-partition", str(P2), "--query", query]


def unavailable(failure):
    error = failure.get("error", {})
    return (failure.get("ok") is False and "rows" not in failure
            and error.get("kind") == "command_error"
            and error.get("message", "").startswith("Route(Storage(Unavailable("))


def row_counts(rows):
    return Counter(json.dumps(row, sort_keys=True) for row in rows)


def verify(client, config, deadline=None, replicated_sequence=4):
    evidence = []
    # Each vertex advances its shard once, as does each incident edge. The
    # healthy-partition self-loop advances that shard only once.
    stamps = [dict(group=2, shard=102, epoch=1, sequence=replicated_sequence),
              dict(group=3, shard=103, epoch=1, sequence=5)]
    for query, expected in CASES:
        def read():
            result = run_client(client, config, query_args(query))
            response = json.loads(result.stdout)
            if result.returncode:
                if deadline is not None and unavailable(response):
                    return None
                raise RuntimeError(f"query failed: {response}")
            return response
        response = read() if deadline is None else until(read, query, deadline)
        if (response.get("ok") is not True or response.get("completeness") != "Unverified"
                or row_counts(response["rows"]) != row_counts(expected) or response.get("snapshots") != stamps):
            raise RuntimeError(f"wrong result for {query}: {response}")
        evidence.append(dict(query=query, expected=expected, actual=response))
    return evidence


def verify_placement(cluster, root, client, config, helper, phase, leader, sequence):
    from placement import verify_snapshot_keys

    inventory = []
    for partition, service, group, node, shard, expected_sequence in [
        (P1, f"voter{leader}", 2, leader, 102, sequence),
        (P2, "other", 3, 1, 103, 5),
    ]:
        stamp = dict(identity=dict(group=group, node=node), shard=shard, epoch=1, sequence=expected_sequence)
        physical = verify_snapshot_keys(helper, root, phase, cluster.graph[service], stamp, partition,
                                        VERTICES, EDGES)
        query = "g.V().label()"
        reply = invoke(client, config, "experimental", "server-query",
                       "--group", str(group), "--node", str(node), "--shard", str(shard),
                       "--partition", str(partition), "--query", query)
        output = reply["output"]
        expected = [{"Value": {"source": {"Vertex": {"partition": owner, "id": vertex}},
                               "value": {"Text": label}}} for owner, vertex, label in VERTICES if owner == partition]
        if (reply["scope"] != "single_partition" or reply["execution"] != "server"
                or output["mode"] != "V2Observed" or output["completeness"] != "Unverified"
                or output["partition"] != partition or output["snapshot"] != stamp
                or row_counts(output["rows"]) != row_counts(expected)):
            raise RuntimeError(f"{service} {query}: expected {expected} at {stamp}, got {reply}")
        inventory.append(dict(service=service, endpoint=cluster.graph[service], partition=partition,
                              physical=physical, vertex_labels=output))
    # Resolving an edge also checks its target-side index, which can be on another shard.
    edges = invoke(client, config, *query_args("g.E().label()"))
    expected = [dict(type="value", source=dict(type="edge", partition=source, id=edge),
                     value={"Text": label}) for source, label, edge, _ in EDGES]
    stamps = [dict(group=2, shard=102, epoch=1, sequence=sequence), dict(group=3, shard=103, epoch=1, sequence=5)]
    if (edges["completeness"] != "Unverified" or edges["snapshots"] != stamps
            or row_counts(edges["rows"]) != row_counts(expected)):
        raise RuntimeError(f"unexpected routed edge inventory: {edges}")
    return dict(partitions=inventory, edge_labels=edges)


def scenario(cluster, root, client, helper, write_retry, placement):
    config = prepare(cluster, root, client)
    deadline = time.monotonic() + 30
    before = until(lambda: elected(cluster, [1, 2, 3], deadline), "initial leader", deadline)
    placement_evidence = {}
    if placement:
        placement_evidence["placement_before"] = verify_placement(
            cluster, root, client, config, helper, "before", before["id"], 4)
    baseline = verify(client, config)
    request_id = None
    if write_retry:
        request_id = submit_with_lost_reply(cluster, root, helper, before["id"])
    survivors = [n for n in (1, 2, 3) if n != before["id"]]
    start = time.monotonic()
    cluster.kill(f"voter{before['id']}")
    after, write_evidence = recover_leader(cluster, root, client, before, survivors, start, request_id)
    recovered = verify(client, config, start + 30, replicated_sequence=5 if write_retry else 4)
    elapsed = time.monotonic() - start
    if elapsed > 30:
        raise RuntimeError(f"cross-partition reads recovered in {elapsed:.3f}s, over 30s")
    if placement:
        placement_evidence["placement_after"] = verify_placement(
            cluster, root, client, config, helper, "after", after["id"], 5 if write_retry else 4)
    if write_retry:
        write_evidence["write_retry"].update(verify_retry_state(cluster, root, client, after["id"]))
    other = next(n for n in survivors if n != after["id"])
    cluster.kill(f"voter{other}")
    error = expect_failure(client, config, *query_args(CASES[0][0]))
    if not unavailable(error):
        raise RuntimeError(f"expected an unavailable required partition: {error}")
    # An explicitly addressed graph query on the healthy node must still find
    # the physical row used to produce the local candidate in the rejected query.
    healthy = invoke(client, config, "experimental", "server-query",
                     "--group", "3", "--node", "1", "--shard", "103",
                     "--partition", str(P2), "--query", "g.V(1).hasLabel('team')")
    expected = [{"Element": {"Vertex": {"partition": P2, "id": 1}}}]
    if healthy["output"]["rows"] != expected or healthy["output"]["completeness"] != "Unverified":
        raise RuntimeError(f"wrong result from healthy partition: {healthy}")
    if cluster.status(f"voter{after['id']}")["id"] != after["id"]:
        raise RuntimeError("surviving minority control endpoint disappeared")
    return dict(topology=NODES, vertices=VERTICES, edges=EDGES,
                before=before, after=after, baseline=baseline, recovered=recovered,
                kill_to_verified_queries_seconds=elapsed, minority_error=error, healthy_read=healthy, **write_evidence, **placement_evidence)


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as binary:
        for block in iter(lambda: binary.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def node_image(args, root):
    if args.image:
        return subprocess.check_output(
            ["docker", "image", "inspect", "--format", "{{.Id}}", args.image], text=True
        ).strip()
    # Only transfer the selected prebuilt Linux binary to the Docker builder.
    # A Cargo target directory may also contain unrelated binaries or build caches.
    with tempfile.TemporaryDirectory(prefix="velagraph-node-image-") as staging:
        binary = Path(staging) / "graph-node"
        shutil.copyfile(args.node_binary, binary)
        binary.chmod(0o755)
        with binary.open("rb") as elf:
            if elf.read(4) != b"\x7fELF":
                raise ValueError("--node-binary requires a Linux graph-node ELF executable")
        image_tag = "velagraph-graph-node:" + sha256(binary)[:16]
        build = ["docker", "build", "-f", str(HERE / "Dockerfile"), "-t", image_tag,
                 "--iidfile", str(root / "image.id")]
        if args.platform:
            build.extend(["--platform", args.platform])
        subprocess.run([*build, staging], check=True)
    return (root / "image.id").read_text().strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write-retry", action="store_true",
                        help="withhold a Write RPC reply and retry its original identity after election")
    parser.add_argument("--placement", action="store_true",
                        help="verify the physical graph keys and labels on each data partition")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--image", help="reuse a local image with graph-node on PATH")
    source.add_argument("--node-binary", type=Path, help="package a prebuilt Linux graph-node")
    parser.add_argument("--platform", help="Docker target platform for --node-binary (e.g. linux/amd64)")
    target = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target"))
    parser.add_argument("--client-dir", type=Path, default=target / "debug",
                        help="directory containing host graph-client and d2-ctl")
    args = parser.parse_args()
    if args.image and args.platform:
        parser.error("--platform applies only to packaging a node binary")
    client = args.client_dir.resolve() / "graph-client"
    ctl = args.client_dir.resolve() / "d2-ctl"
    args.node_binary = args.node_binary or (args.client_dir.resolve() / "graph-node")
    for binary in (client, ctl):
        if not os.access(binary, os.X_OK):
            parser.error(f"{binary} is missing; supply --client-dir (see README)")

    root = Path(tempfile.mkdtemp(prefix="velagraph-compose-evidence-"))
    print(f"Evidence directory: {root}", flush=True)
    helper = build_compose_helper(ROOT, root) if args.write_retry or args.placement else None
    image_id = node_image(args, root)
    cluster = Cluster(image_id, ctl)
    provenance = dict(
        image_id=image_id,
        image_platform=subprocess.check_output(
            ["docker", "image", "inspect", "--format", "{{.Os}}/{{.Architecture}}", image_id],
            text=True).strip(),
        docker_server=subprocess.check_output(
            ["docker", "version", "--format", "{{.Server.Version}}"], text=True).strip(),
        client_sha256=sha256(client),
        ctl_sha256=sha256(ctl),
        harness_revision=subprocess.check_output(
            ["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True).strip(),
        host=platform.platform(),
    )
    if not args.image:
        provenance["node_sha256"] = sha256(args.node_binary)
    (root / "environment.json").write_text(json.dumps(provenance, indent=2))
    try:
        cluster.compose("up", "-d", timeout=60)
        evidence = scenario(cluster, root, client, helper, args.write_retry, args.placement)
        evidence.update(provenance)
        (root / "result.json").write_text(json.dumps(evidence, indent=2))
        elapsed = evidence["kill_to_verified_queries_seconds"]
        print(f"PASS: all cross-partition queries recovered in {elapsed:.3f}s; minority read refused")
    finally:
        try:
            with (root / "nodes.log").open("w") as log:
                cluster.compose("logs", "--no-color", stdout=log, timeout=30)
        finally:
            cluster.compose("down", "-v", timeout=60)


if __name__ == "__main__":
    main()
