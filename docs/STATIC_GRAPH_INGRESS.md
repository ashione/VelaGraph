# Selecting a graph across a gateway replacement

The v0.0.3 design for #381 allows shared hosts with **independent graph
state**. Keep an operator-assigned nonzero GraphID stable for the lifetime
of a graph. An RDS shadow rebuild gets a fresh generation of the same graph.
Another graph gets a different GraphID. Never reuse either identity for
unrelated data.

## What callers can use today

| Entry | Where identity comes from | What survives replacement |
| --- | --- | --- |
| D3 directory | Explicit GraphID in a static host directory. Point reads can discover or require a generation. | Pinned Rust views keep their snapshot and deadline. A preparation for a different graph, generation or layout fails. |
| Managed pages | One configured cohort per gateway. The owner retains the result under its incarnation, token and graph version. | The original owner can continue serving a live session. A replacement at the same address cannot inherit it. |
| Managed writes | The selected coordinator resolves the external ID against the canonical command, including the binding and mutation. | Reconnect to the original backend for status and exact retries while the record is retained. A different backend can have its own matching ID **and command**. |
| [D2 offline restore](OBJECT_STORE_CHECKPOINT_API.md#selecting-a-graph-and-dataset-generation) | Compare the scoped receipt to an independently selected graph and generation, with the expected cut and capture identity. | Keep the original scope. Republish a verified legacy capture to obtain a scoped receipt before migration. |

The [D3 directory](D3_STATIC_CATALOG.md#selecting-a-graph-and-logical-partition)
chooses the layout and resolver. A logical partition is a graph-local key
namespace. A CAT1 snapshot maps registered partitions to shards and records
their groups, epochs and replicas. Its D1 sequence orders metadata within
one authority. It cannot establish GraphID, generation, completeness of a
host's intended layout or the identity of a managed graph. A shard sequence,
Raft term, source offset and a managed graph version each have separate scope.

Managed pages and writes have no GraphID selector. Do not send an old
uncertain write to a replacement on the strength of its address, numeric
binding or a successful status lookup. A conflicting command can be rejected,
a matching command can return the replacement's receipt, and an unused ID
could admit a new write. Preserve the original route and exact command before
first submission. If recovery there is impossible, report an unknown outcome.

## Compatibility and migration requirements for a future shared entry

These are design requirements. There is no durable shared directory or
automatic cutover in the current service.

1. **Register and verify.** A trusted host records a per-graph revision,
   generation, layout, complete placement and the verified managed binding
   together. Check all required partitions against one pinned catalog snapshot,
   disjoint metadata and data groups across graphs, coordinator authority,
   epoch, capacity profile, partition mapping and every member's shard, epoch
   and mode. Require an explicit association with the captured dataset and
   backend identities. Matching numbers across separate stores cannot supply
   this association. Keep incomplete candidates inactive.
2. **Select once.** A legacy unqualified listener can remain dedicated to
   exactly one explicitly configured graph and generation. Pin that association
   before serving traffic. Never infer it from the first or last remaining
   entry. A shared listener requires an explicit GraphID even with one active
   graph. Reject absent, unknown, retired or conflicting selections before
   dispatch. Resolve the active revision once and enforce any expected
   generation. Keep edges and transactions inside one graph.
3. **Pin continuations.** Bind a session to the graph, generation, revision,
   verified cohort, exact graph version, gateway incarnation, token, query,
   page size and expiry. Check cursor and offset against that retained result
   on every fetch. Reject a mismatched owner or selection without reopening
   against latest. Charge retained pages and in-flight work to the original
   graph until release or expiry.
4. **Fence and activate.** Scope retry records to graph, generation, authority
   and external ID. Require the original binding and command for lookup and
   replay. Stop new admissions to the old generation, fence all old writers and
   reconcile outstanding decisions before switching. Block activation if the
   fence or final source cut cannot be verified. Atomically compare the full
   expected active revision and replace only A's entry. A stale contender
   fails. B keeps its revision, owner, sessions and retry records.
5. **Retire.** Allow old pinned reads to drain on their owner or explicitly
   invalidate them. Keep recovery access to the old decisions for the retry
   horizon. Never redirect old retries or legacy traffic to a new generation.
   Retire the old binding after outstanding leases and recovery obligations
   end. Rollback uses a newly verified generation.

v0.0.7 must authorize the principal for the selected graph and operation,
including continuation, recovery and backup access. It must enforce per-graph
and principal limits for requests, retained memory, CPU, storage and I/O.
Current gateway limits and separate storage are insufficient for tenant
security or resource isolation.

## Reproduce the static HTTP boundary

```sh
cargo test --locked -p replicated-graph --test public_service_process \
  graph_page_isolation::rebind_one_graph_preserves_only_its_peers_pages -- --exact --nocapture
```

Three independent local backends use the same numeric binding and reach V5.
A1, B and A2 commit the identical root write at ordinals 1, 2 and 3
respectively. After replacing only A's HTTP gateway with A2 at the same
address, status and exact replay return 3 there, 2 on B and 1 through a
separate recovery gateway to A1. All three remain at V5. Reusing the final
edge ID with another image's command gives 409. Adding an unsupported
`graph_id` to a valid managed HTTP write or query open gives 400.

The retired A1 session fails with 410 even at its recovery gateway. Mixing
its cursor into a current session gives 409. B's retained and fresh pages
still contain edges 201 and 202, while A changes from 101 and 102 to 301
and 302. This tests explicit host routing of separate processes. For
graph-qualified D3 checks see `graph_directory_isolates_overlapping_ids_retries_and_cursors`
and `replacing_one_graph_generation_preserves_the_other_graph` in
`crates/replicated-graph/tests/routing.rs`.
