"""Verify the documented physical graph/v2 key layout on the Compose fixture."""

import json
import os
import subprocess


def expected_keys(partition, vertices, edges):
    prefix = b"graph/v2/p/" + partition.to_bytes(4, "big") + b"/"
    keys = [prefix + b"vertex/" + vertex.to_bytes(8, "big")
            for owner, vertex, _ in vertices if owner == partition]
    # All fixture edges connect local vertex 1 on the indicated partitions.
    endpoint = (1).to_bytes(8, "big") + b"/"
    for source, label, edge, target in edges:
        edge_id = edge.to_bytes(8, "big")
        qualified = label.encode() + b"/" + source.to_bytes(4, "big") + edge_id
        if source == partition:
            keys.extend([prefix + b"edge/" + edge_id, prefix + b"out/" + endpoint + qualified])
        if target == partition:
            keys.append(prefix + b"in/" + endpoint + qualified)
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
