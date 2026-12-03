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
nonempty and unique. The fixed-membership coordinator and router are an
initial foundation; ownership checks

### Static router

The `router` binary forwards commands across a fixed list of running
`micro-redis` nodes. For example, start two nodes in separate terminals:

```bash
cargo run --release -p micro-redis --bin micro-redis -- --port 7001
cargo run --release -p micro-redis --bin micro-redis -- --port 7002
```

Start the coordinator with the node addresses and virtual-node count:

```bash
cargo run --release -p micro-redis --bin coordinator -- --bind 127.0.0.1:7000 --node 127.0.0.1:7001 --node 127.0.0.1:7002 --virtual-nodes 100
```

Then start the router and connect with `redis-cli`:

```bash
cargo run --release -p micro-redis --bin router -- --bind 127.0.0.1:6379 --coordinator 127.0.0.1:7000
redis-cli -p 6379 SET greeting hello
redis-cli -p 6379 GET greeting
```

Each router fetches the node addresses, virtual-node count, and epoch from the
coordinator at startup. The old router `--node` and `--virtual-nodes` options
are replaced by `--coordinator`. The router fails to start if it cannot fetch a
valid ring. It opens a storage connection per operation and does not refresh its
ring after startup; ownership enforcement and migration are not implemented.
Do not change membership while data is in use.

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
