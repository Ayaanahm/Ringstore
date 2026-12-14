# Ringstore

A distributed key-value store in Go. Keys are spread over a cluster with consistent hashing, every key is kept on three nodes, and the cluster keeps accepting reads and writes while a node is down, then repairs itself when it comes back.

![Dashboard with one node down](docs/dashboard-node-down.png)

It is built from the ideas in Amazon's Dynamo paper and the systems that followed it (Cassandra, Riak): a hash ring with virtual nodes, quorum reads and writes, hinted handoff, read repair and Merkle-tree anti-entropy. Everything is written from scratch on the Go standard library, with no third-party dependencies.

## What it does

| Piece | How it works | Where |
|---|---|---|
| Placement | A consistent hash ring (FNV-1a 64 with a mixing step) with 128 virtual nodes per node. A key's replicas are the next N distinct nodes clockwise. | `internal/ring` |
| Replication | N=3 copies. A write returns once W=2 replicas have it; a read asks R=2 and returns the newest. R + W > N, so every read overlaps the latest acknowledged write. | `internal/cluster/node.go` |
| Versions | Hybrid logical clock timestamps; the newest write wins, ties broken by node id. Deletes are tombstones, so a stale replica cannot bring a deleted key back. | `internal/hlc`, `internal/storage` |
| Storage | An in-memory map behind a write-ahead log (`[length][crc32][record]`). On restart the log is replayed; a record torn by a crash is detected by its checksum and cut off. Compaction rewrites the log and drops old tombstones. | `internal/storage` |
| Node failure | Heartbeats every 500 ms; a peer that misses two is treated as down. Writes meant for it are kept as **hints** on another node and replayed when it returns. | `internal/cluster/node.go` |
| Repair | **Read repair** fixes stale copies a read notices. **Anti-entropy** compares Merkle trees (1,024 buckets) between replicas every few seconds and exchanges only the buckets that differ. | `internal/merkle`, `internal/cluster` |
| Membership | A node joins through any running node; the new ring is broadcast and gossiped in heartbeats. Each node then sends keys only to replicas that are new in the ring and drops what it no longer owns. Leaving hands everything off first. | `internal/cluster/node.go` |
| Interfaces | HTTP API, `ringctl` command line, and a live dashboard with the ring, node cards and buttons to kill, revive and add nodes. | `internal/cluster/server.go`, `cmd/`, `internal/web` |

## Results

All from `go run ./cmd/ringbench`, which starts a 5-node cluster talking real HTTP on loopback (4 CPU cores). The full report is in [reports/benchmark.md](reports/benchmark.md).

| Measure | Result |
|---|---|
| Writes / reads per second (32 clients, N=3, W=R=2) | 15,260 / 17,207, p99 11 ms / 12 ms |
| Writes accepted while a node dies halfway through 40,000 writes | 99.993%; the 3 refused were in flight inside the dying node |
| Acknowledged writes lost | 0 |
| Time for the node to catch up from hints once back | 1.15 s |
| Key copies moved when a 6th node joins | 17.5% (ideal 16.7%; `hash % n` would move 83.4%) |
| Busiest node vs average, 1 → 128 virtual nodes | 2.16x → 1.19x |
| Hashes compared to find 1 differing key among 100,000 | 21 |
| Restart: replay 200,000 records after a torn write | 188 ms |

Throughput varied between about 15,000 and 18,000 writes a second across runs on the same machine. Everything runs on one machine, so these numbers show the software's cost, not a real network's.

## Run it

You need Go 1.24 or newer. Nothing else.

```bash
go run ./cmd/ringstore demo
```

That starts 5 nodes on ports 7001 to 7005 and the dashboard at <http://127.0.0.1:7001>. Try: **Write 1,000 keys**, **Kill** a node, write again (nothing fails), **Revive** it and watch the hints drain, then **Read them all back** and **Add node**.

A real cluster, one process per node:

```bash
go build -o ringstore ./cmd/ringstore
go build -o ringctl ./cmd/ringctl

P=127.0.0.1:8101,127.0.0.1:8102,127.0.0.1:8103
./ringstore serve -addr 127.0.0.1:8101 -peers $P -data data/1 &
./ringstore serve -addr 127.0.0.1:8102 -peers $P -data data/2 &
./ringstore serve -addr 127.0.0.1:8103 -peers $P -data data/3 &

./ringctl -node 127.0.0.1:8101 put greeting hello
./ringctl -node 127.0.0.1:8102 get greeting
./ringctl -node 127.0.0.1:8101 status

# grow the cluster
./ringstore serve -addr 127.0.0.1:8104 -join 127.0.0.1:8101 -data data/4 &
./ringctl -node 127.0.0.1:8104 ring
```

With Docker: `docker compose up` starts three nodes (dashboard on <http://localhost:7001>).

### HTTP API

| Request | Meaning |
|---|---|
| `PUT /kv/{key}` (body = value) | Write. 200 with the replicas and acks, 503 if fewer than W replicas answered. |
| `GET /kv/{key}` | Read through a quorum. `?raw=1` returns only the value. 404 if missing or deleted. |
| `DELETE /kv/{key}` | Write a tombstone. |
| `GET /locate/{key}` | Which nodes hold a key. |
| `GET /status`, `GET /cluster`, `GET /ring` | One node, every node, the ring's ownership. |
| `POST /admin/join`, `POST /admin/leave`, `POST /admin/sync` | Membership and a manual anti-entropy round. |

## Tests

```bash
go test -race ./...
```

34 tests. Besides unit tests for the ring, log, clock and Merkle trees, the cluster tests run nodes over an in-memory network that can crash nodes, cut links, drop and delay messages:

- a write lands on exactly the N nodes the ring names, and a read sees the latest write whichever replica is down;
- with 2 of 3 replicas down, reads and writes are refused instead of guessed;
- hinted handoff, read repair and anti-entropy each repair a replica on their own;
- a delete stays deleted when a stale replica comes back;
- joining moves only the new node's share, and leaving hands every key off;
- an isolated node cannot reach a write quorum, and the cluster agrees after the partition heals;
- **chaos:** 3,000 random writes and deletes while one node at a time crashes and 2% of all messages are dropped. Every read must return an acknowledged value and all replicas must agree after repair;
- an end-to-end test of 3 real HTTP nodes.

## Design notes and limits

- **Last writer wins.** Concurrent writes to one key are resolved by timestamp, so one of them is silently dropped. Dynamo uses vector clocks to keep both; that is the natural next step.
- **A failed write can still land.** If a write reaches one replica but not W, the client gets an error, yet that copy may later spread through repair. Dynamo and Cassandra behave the same way; the chaos test checks for exactly this.
- **Membership is simple.** The ring is versioned and spread by broadcast and gossip, without a consensus protocol, so two nodes joining at the same moment through different seeds is not handled.
- **Data must fit in memory.** The log is on disk but the index is a map; an LSM tree would remove that limit.

### Why a key-value store

The original plan for this slot was a distributed job queue. I already built Herald, a notification service with Kafka retry queues and a dead-letter queue, so a job queue would have repeated it. I chose a different hard problem instead: keeping data correct when machines fail.

## Layout

```
cmd/ringstore     node server and the local demo cluster
cmd/ringctl       command-line client
cmd/ringbench     benchmark that writes reports/benchmark.md
internal/ring     consistent hash ring
internal/storage  write-ahead log storage engine
internal/hlc      hybrid logical clock
internal/merkle   Merkle trees for anti-entropy
internal/cluster  replication, quorums, repair, membership, HTTP server, test network
internal/web      embedded dashboard
```

## License

MIT
