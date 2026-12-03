# Cross-partition graph reads during a container election

This single-host Docker Compose regression uses five graph-node containers.
A metadata group routes partition 10 to three fixed data voters and partition
20 to a separate single-voter data group. Each node has its own volume. Raft
peers communicate over the project bridge. Only graph and control ports are
published to random loopback ports. Use a trusted development machine.

## Run

Build or reuse graph-node for Linux and graph-client and d2-ctl for the host
from the same source revision. A native Linux build can produce all three
in the existing Cargo target directory:

```sh
cargo build --locked -p replicated-graph -p d2-raft --bin graph-node --bin graph-client --bin d2-ctl
python3 scripts/raft-compose/run.py
```

On a Mac with existing clients and a Linux x86-64 node, run:

```sh
python3 scripts/raft-compose/run.py --client-dir /path/to/host/bin \
  --node-binary /path/to/linux/graph-node --platform linux/amd64
```

Packaging copies just the node into Ubuntu 24.04. Use a compatible Linux
binary and runtime architecture. To reuse an existing local image, pass
`--image IMAGE` in place of `--node-binary` and `--platform`. The image must
provide graph-node on PATH. Each run creates a unique project, retains the
printed evidence directory, and tears down that project's containers and
volumes. The packaged node image remains available for reuse.

## Assertions and evidence

Both partitions contain vertex 1 with different labels. Two edges owned by
different partitions also reuse edge ID 7. A second edge label and a self-loop
on the healthy partition test filtering and multiplicity. Through graph-client
the fixture checks catalog placement, exact forward and reverse paths and their
qualified vertex/edge IDs. Each read must return the expected shard positions
and Unverified completeness.

After terminating the elected leader, the two surviving voters must elect a
leader at a higher term. The 30-second bound covers SIGKILL dispatch through
completion of all three checked queries. After a second voter is terminated,
the cross-partition query must return a routing unavailability error. The
healthy partition must still serve its team vertex directly.

The evidence directory contains the environment and image identity, catalog
and input files, per-call client results, container logs and a successful
run's expected and actual rows, terms and elapsed time. These probes run
against independent observed shard snapshots without concurrent writes.
Certified fixed-V reads under write load and exact prepared-write retries
remain in [#442](https://github.com/ashione/VelaGraph/issues/442).
The physical-host drill is tracked in [#397](https://github.com/ashione/VelaGraph/issues/397).
