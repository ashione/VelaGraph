"""Verify the documented physical graph/v2 key layout on the Compose fixture."""

import json
import os
import subprocess


def expected_keys(partition, vertices, edges):
    # The observed fixture's edge endpoints all have local ID 1.
    return graph_keys(partition, [(owner, vertex) for owner, vertex, _ in vertices],
                      [(source, 1, label, edge, target, 1) for source, label, edge, target in edges])


def graph_keys(partition, vertices, edges):
    def key(kind, local_id):
        return (b"graph/v2/p/" + partition.to_bytes(4, "big") + b"/" + kind
                + b"/" + local_id.to_bytes(8, "big"))

    keys = [key(b"vertex", vertex) for owner, vertex in vertices if owner == partition]
    for source, origin, label, edge, target, end in edges:
        suffix = b"/" + label.encode() + b"/" + source.to_bytes(4, "big") + edge.to_bytes(8, "big")
        if source == partition:
            keys.extend([key(b"edge", edge), key(b"out", origin) + suffix])
        if target == partition:
            keys.append(key(b"in", end) + suffix)
    return sorted(key.hex() for key in keys)


def verify_snapshot_keys(helper, root, phase, endpoint, stamp, partition, vertices, edges):
    path = root / f"keys-{phase}-{partition}.json"
    env = dict(os.environ, VELAGRAPH_COMPOSE_KEY_OUTPUT=str(path),
               VELAGRAPH_COMPOSE_KEY_ENDPOINT=endpoint,
               VELAGRAPH_COMPOSE_KEY_IDENTITY=json.dumps(stamp["identity"]),
               VELAGRAPH_COMPOSE_KEY_SHARD=str(stamp["shard"]))
    with path.with_suffix(".log").open("w") as log:
        subprocess.run([helper, "compose_graph_keys", "--exact", "--ignored", "--nocapture"],
                       env=env, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=25)
    report = json.loads(path.read_text())
    actual = sorted(bytes(key).hex() for key in report["keys"])
    expected = expected_keys(partition, vertices, edges)
    if report["snapshot"] != stamp or actual != expected:
        raise RuntimeError(f"{endpoint} partition {partition}: expected {expected} at {stamp}, got {report}")
    return dict(snapshot=report["snapshot"], expected_keys=expected, actual_keys=actual)
