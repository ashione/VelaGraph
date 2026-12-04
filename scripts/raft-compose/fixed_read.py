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

from run import Cluster, NODES, sha256, until

# The managed gateway's fixed mapping is partition == shard. Group 9 coordinates 7 and 8.
MEMBERS = [(name, {1: 9, 2: 7, 3: 8}[group], node) for name, group, node in NODES]
QUERY = {"partition": 7, "text": "g.V(1).out('knows').path()"}
SOURCE = dict(partition=7, id="1")
TARGET = dict(partition=8, id="1")


def post(address, action, body):
    request = Request(f"http://{address}/preview1/{action}", json.dumps(body).encode(),
                      {"Content-Type": "application/json"})
    with urlopen(request, timeout=6) as response:
        return json.load(response)["result"]


def submit(address, external, mutation):
    external_id = bytes([external] * 16).hex()
    reply = post(address, "writes:submit", dict(external_id=external_id, mutation=mutation))
    status = reply["status"]
    if (reply["external_id"] != external_id or status["type"] != "committed"
            or status["visible"] is not True):
        raise RuntimeError(f"expected visible commit: {reply}")
    return int(status["ordinal"])


def edge(local_id):
    return {"type": "create_edge", "edge": {"id": str(local_id), "from": SOURCE, "to": TARGET,
                                            "label": "knows", "properties": {}}}


def paths(ids):
    return [dict(type="path", elements=[dict(type="vertex", **SOURCE),
                                        dict(type="edge", partition=7, id=str(i)),
                                        dict(type="vertex", **TARGET)]) for i in ids]


def read_cut(address, version, expected):
    reply = post(address, "queries:open", dict(read=dict(type="exact", version=str(version)),
                 ttl_millis=60000, query=QUERY, page_size=64))
    session, page = reply["session"], reply["page"]
    if (session["version"] != str(version) or reply["query"] != QUERY
            or page != dict(rows=expected, total=len(expected), offset=0,
                            next=None, completeness="unverified")):
        raise RuntimeError(f"wrong fixed cut at {version}: {reply}")
    post(address, "queries:close", dict(session=session))
    return dict(version=version, incarnation=session["incarnation"], expected=expected, actual=page)


@contextmanager
def gateway(binary, config, root, phase, address):
    path = root / f"{phase}-config.json"
    path.write_text(json.dumps(config))
    ready = root / f"{phase}-gateway.json"
    with ready.open("w") as out, (root / f"{phase}-gateway.log").open("w") as err:
        proc = subprocess.Popen([binary, "--allow-insecure-development", "--config", path,
                                "--http", address, "--timeout-ms", "5000", "--drain-timeout-ms", "1000"],
                                stdout=out, stderr=err)
        try:
            def started():
                if proc.poll() is not None:
                    raise RuntimeError(f"{phase} gateway exited: see {err.name}")
                line = ready.read_text()
                return json.loads(line)["http"] if line.endswith("\n") else None
            yield until(started, phase, time.monotonic() + 15)
        finally:
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(8)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def writer(address, commits, stop, attempts):
    try:
        for local_id in range(20, 80):
            while not stop.is_set():
                try:
                    version = submit(address, local_id, edge(local_id))
                except HTTPError as error:
                    detail = json.load(error)["error"]["code"]
                    if error.code != 503 or detail != "outcome_unknown":
                        raise RuntimeError(f"unexpected write error {error.code} {detail}") from error
                except (ConnectionResetError, http.client.RemoteDisconnected):
                    pass
                except URLError as error:
                    if not isinstance(error.reason, (ConnectionRefusedError, ConnectionResetError)):
                        raise
                else:
                    stamp = time.monotonic()
                    commits.put((stamp, local_id, version))
                    attempts.append(dict(edge=local_id, version=version, received=stamp))
                    break
                attempts.append(dict(edge=local_id, unavailable=time.monotonic()))
                stop.wait(0.05)
            if stop.wait(0.1):
                return
        raise RuntimeError("fixture write limit exhausted")
    except Exception as error:
        commits.put(error)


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


def scenario(binary, root, topology):
    # topology returns the independently elected identity and its published endpoints.
    old_name, old_status, config = topology.routes(None, 0)
    stop, commits, attempts = threading.Event(), Queue(), []
    worker = None
    try:
        with gateway(binary, config, root, "before", "127.0.0.1:0") as address:
            for external, partition in [(1, 7), (2, 8)]:
                submit(address, external, dict(type="create_vertex", partition=partition,
                       vertex=dict(id="1", labels=["person"], properties={})))
            old_version = submit(address, 3, edge(10))
            before = read_cut(address, old_version, paths([10]))
            worker = threading.Thread(target=writer, args=(address, commits, stop, attempts))
            worker.start()
            committed_after(commits, 0, time.monotonic() + 10)
        start = time.monotonic()
        topology.kill(old_name)
        new_name, new_status, config = topology.routes(old_name, old_status["term"])
        with gateway(binary, config, root, "after", address) as recovered:
            first = read_cut(recovered, old_version, paths([10]))
            if before["incarnation"] == first["incarnation"]:
                raise RuntimeError("gateway incarnation did not change")
            first_done = time.monotonic()
            committed_after(commits, first_done, start + 30)
            _, last, new_version = committed_after(commits, first_done, start + 30)
            again = read_cut(recovered, old_version, paths([10]))
            if new_version <= old_version:
                raise RuntimeError("writer did not advance the certified version")
            current = read_cut(recovered, new_version, paths([10, *range(20, last + 1)]))
            elapsed = time.monotonic() - start
            stop.set()
            worker.join(8)
            if worker.is_alive() or elapsed > 30:
                raise RuntimeError(f"writer or recovery exceeded its bound ({elapsed:.3f}s)")
            # Surface a background failure even if the reader already obtained its receipts.
            while not commits.empty():
                item = commits.get_nowait()
                if isinstance(item, Exception):
                    raise item
            if not any(a.get("unavailable", 0) >= start for a in attempts):
                raise RuntimeError("writer did not observe the service interruption")
            return dict(before=before, first=first, reread=again, current=current, writes=attempts,
                        old_leader=[old_name, old_status], new_leader=[new_name, new_status],
                        kill_to_old_seconds=first_done-start, kill_to_verified_seconds=elapsed)
    finally:
        stop.set()
        if worker is not None:
            worker.join(8)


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

    def routes(self, exclude, previous_term):
        deadline = time.monotonic() + 30
        def find(shard):
            for name, s, node in MEMBERS:
                if shard != s or name == exclude:
                    continue
                status = self.ready(name)
                if status is None:
                    continue
                identity = status["identity"]
                if (identity["group"] != shard or identity["node"] != node or status["leader"] != node
                        or status["voters"] != [i for _, group, i in MEMBERS if group == shard]):
                    raise RuntimeError(f"wrong serving replica: {name} {status}")
                if shard != 7 or status["term"] > previous_term:
                    return name, status
        roles = [until(lambda: find(shard), f"managed shard {shard}", deadline) for shard in (9, 7, 8)]
        endpoints = [dict(identity=status["identity"], endpoint=self.port(name, 7001))
                     for name, status in roles]
        for item, (name, _) in zip(endpoints[1:], roles[1:]):
            item["graph_endpoint"] = self.port(name, 7002)
        return roles[1][0], roles[1][1], dict(binding=roles[0][1]["binding"], coordinator=endpoints[0], members=endpoints[1:])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--member", required=True, type=Path, help="Linux managed_process test executable")
    parser.add_argument("--gateway", required=True, type=Path, help="host graph-service executable")
    parser.add_argument("--image", required=True, help="compatible local Linux runtime image")
    args = parser.parse_args()
    if not all(os.access(p, os.X_OK) for p in [args.member, args.gateway]):
        parser.error("both binaries must be executable")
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
        result = scenario(args.gateway.resolve(), root, cluster)
        victim = containers[result["old_leader"][0]]
        killed = json.loads(subprocess.check_output(["docker", "inspect", "--format",
                            "{{json .State}}", victim], text=True))
        if killed["Running"] or killed["ExitCode"] != 137:
            raise RuntimeError(f"original leader did not exit on SIGKILL: {killed}")
        result.update(containers=containers, killed_container=victim, exit_code=killed["ExitCode"])
        result.update(image=image_id, member_sha256=sha256(args.member), gateway_sha256=sha256(args.gateway),
                      revision=subprocess.check_output(["git", "-C", str(Path(__file__).resolve().parent),
                                                        "rev-parse", "HEAD"], text=True).strip(),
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
