# goms-2026-t1-tools

Course-provided tools for **Mini 3: Micro-Redis Cluster**, in which students
shard a small Redis-compatible server across storage nodes using a
consistent-hash ring, with routers, a coordinator and live membership changes.

| Crate | What it is |
|---|---|
| [`micro-redis`](micro-redis/) | A reference Micro-Redis: a small Redis-compatible server on `tokio` (RESP2, `GET`/`SET`/`EXISTS`/`RPUSH`/`LPUSH`/`LRANGE`/`LLEN`, database 0 only). Build on your own Mini 2 if you can, and fall back on this or borrow from it as you like. |
| [`mrc-check`](mrc-check/) | A black-box checker for a Micro-Redis Cluster. It runs concurrent clients against your routers while adding and removing nodes and pausing routers, then checks the recorded history for lost writes and lists that don't add up. |

Both are written in Rust and form one Cargo workspace:

```bash
cargo build --release    # binaries land in target/release/
cargo test               # tests for both crates
```

Each crate's README explains how to use it.

## Cluster foundation

`micro-redis::ring::HashRing` provides deterministic consistent-hash placement
using xxh3-64 (seed 0) on raw key bytes and a configurable number of virtual
nodes per address. Virtual-node positions hash the address bytes followed by
the vnode index as an eight-byte big-endian integer. Ring members must be
nonempty and unique. The cluster currently supports fixed membership and
storage-side ownership checks; live migration is not implemented.

### Static router

The `router` binary forwards commands across a fixed list of storage nodes.
First start the coordinator with their addresses and virtual-node count:

```bash
cargo run --release -p micro-redis --bin coordinator -- --bind 127.0.0.1:7000 --node 127.0.0.1:7001 --node 127.0.0.1:7002 --virtual-nodes 100
```

Start two storage nodes in separate terminals:

```bash
cargo run --release -p micro-redis --bin storage-node -- --address 127.0.0.1:7001 --coordinator 127.0.0.1:7000
cargo run --release -p micro-redis --bin storage-node -- --address 127.0.0.1:7002 --coordinator 127.0.0.1:7000
```

Each `--address` must exactly match an address in the coordinator's ring.
For a different local listening address, supply `--bind`; the advertised
`--address` must still be reachable by other processes. The standalone
`micro-redis` binary remains available without cluster ownership checks.

Then start the router and connect with `redis-cli`:

```bash
cargo run --release -p micro-redis --bin router -- --bind 127.0.0.1:6379 --coordinator 127.0.0.1:7000
redis-cli -p 6379 SET greeting hello
redis-cli -p 6379 GET greeting
```

Each router fetches the node addresses, virtual-node count, and epoch from the
coordinator at startup. The old router `--node` and `--virtual-nodes` options
are replaced by `--coordinator`. The router fails to start if it cannot fetch a
valid ring. Each storage node also loads the ring at startup and rejects
commands for keys it does not own with `MRC.MOVED <epoch> <owner>`. On this
explicit refusal, the router refreshes its shared ring from the coordinator and
retries the key command. If the node's epoch is ahead of the coordinator, the
router waits for publication. It rejects inconsistent ring information and
does not retry network failures, since a write may already have taken effect.
The router also waits and retries an explicit `MRC.FROZEN` not-executed
refusal. It can wait indefinitely, even after a client disconnects.

The current coordinator and storage nodes still use fixed membership and do not
perform live updates or migration. The router's refresh behavior is tested with
simulated epoch changes; do not change membership while data is in use.

The [proposed migration protocol](docs/migration-protocol.md) explains the
planned ownership handoff and its limitations; it is not implemented yet.
Routers and storage nodes can decode a partially transferred routing view;
this is tested with a simulated coordinator. The actual coordinator still
publishes only fixed-membership views, and storage nodes do not update their
view after startup.

The database has local interval capture and freeze primitives for baseline
keys, versioned write images, and a final journal watermark. A frozen key
request is refused with `MRC.FROZEN`. Freeze is not connected to the coordinator,
and there is no live handoff. Its journal is unbounded, and capture can
hold the global database lock for long operations; it is not ready for live
migration. A local resume keeps the journal but invalidates the previous freeze
watermark; it must not be used after ownership handoff.

In-memory staging can validate images against a locally frozen source and
reject inspection after resume. An experimental versioned TCP transfer
protocol and receiver can stage images, but are not started by the storage
binary and cannot activate data or transfer ownership. The receiver trusts
the sender's freeze point, is unauthenticated and unbounded, and is not safe
for live migration. Local validation also holds the source database lock.

### Fixed-membership coordinator

With the coordinator running, inspect status:

```bash
cargo run --release -p micro-redis --bin cluster-ctl -- --coordinator 127.0.0.1:7000 status
```

Status reports epoch 0, idle change progress, and each node's current key
count. It queries nodes when requested, so counts can change during traffic
and are not an atomic cluster-wide snapshot. A failed node query makes status
fail rather than displaying a misleading count.

There are no add-node or remove-node commands yet. The internal `MRC.KEYCOUNT` command is
available on storage-node connections without authentication; keep storage
nodes and the coordinator on a trusted network.
