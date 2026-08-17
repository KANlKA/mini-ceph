# mini-ceph

A working miniature distributed object storage system. Every "node" is a
real OS process talking HTTP over localhost — this is an actual distributed
system (independent failure domains, real network calls, real concurrency),
just scaled down to run on one machine.

```
                          Client (client/client.py)
                                   |
                          Storage API (HTTP)
                                   |
                +------------------------------------+
                |     Metadata Cluster (Raft, HA)     |
                |   meta1 : meta2 : meta3  (9001-9003) |
                +------------------------------------+
                     |            |            |
                     +-----+------+------+-----+
                           | replication
                +----------+----+----+----------+
                |          |         |          |
               N1         N2        N3    ...  N5   (data nodes, 8001-8005)
```

## What's implemented

**Core**
- **Data partitioning / consistent hashing** — `common/util.py: ConsistentHashRing`,
  100 virtual nodes per physical node, key placement via `get_preference_list`.
- **Replication** — configurable replication factor `N` (default 3); a key's
  preference list (primary + replicas) comes straight off the hash ring.
- **Node discovery** — data nodes self-register with the metadata leader via
  heartbeat; the leader admits them into the ring through a Raft-replicated
  `add_node` command.
- **Heartbeats / failure detection** — nodes heartbeat every 1s; the leader's
  failure detector marks a node dead after `HEARTBEAT_TIMEOUT` (4s) of
  silence and proposes a `remove_node` command through Raft.
- **Rebalancing** — a background loop diffs each object's desired placement
  (from the current ring) against its actual placement and migrates data to
  restore full replication after membership changes.
- **Checksums** — SHA-256 per object, verified on every read; mismatches
  trigger read-repair.
- **Data recovery** — the rebalancer/scrubber pull missing or bad copies
  from a known-good replica via each node's `/pull/<key>` endpoint.
- **Concurrent reads/writes** — per-key locks on data nodes; the metadata
  server fans writes/reads out to replicas concurrently with threads.
- **Metadata management** — object → {checksum, size, version, replica
  set} map, durably replicated via Raft across the metadata cluster.

**Advanced**
- **Quorum reads/writes** — configurable `W` (write quorum) / `R` (read
  quorum) against `N` replicas.
- **Leader election + Raft** — `metadata/raft.py` is a real (simplified)
  Raft implementation: randomized election timeouts, terms, majority vote,
  AppendEntries log replication, commit-on-majority, persisted state.
  The metadata cluster tolerates `⌊(cluster_size-1)/2⌋` failures.
- **Snapshots** — point-in-time copy of each node's object store plus a
  metadata (ring + object map) snapshot to disk.
- **Background repair** — a scrubber periodically compares each replica's
  checksum against the authoritative metadata checksum and heals mismatches
  (silent corruption / bit-rot).
- **Failure injection** — `chaos/failure_injection.py` can crash, pause, or
  corrupt a node on demand for testing.

## Layout
```
common/util.py         consistent hash ring, checksums, tiny HTTP client
node/storage_node.py    data node HTTP server (put/get/delete/snapshot/chaos)
metadata/raft.py        Raft consensus (election + replicated log)
metadata/metadata_server.py   storage API, quorum, ring, failure detection,
                               rebalancing, scrubbing, snapshots
client/client.py        CLI + Python client (leader discovery/redirect)
chaos/failure_injection.py    kill/pause/corrupt a node
scripts/run_cluster.py  launches 3 metadata replicas + 5 data nodes as real processes
scripts/demo.py         end-to-end demo exercising every feature above
```

## Run it

```bash
# start the cluster (3 metadata replicas + 5 data nodes)
python3 scripts/run_cluster.py

# in another shell:
echo "hello mini-ceph" > /tmp/f.txt
python3 -m client.client put mykey /tmp/f.txt
python3 -m client.client get mykey --out /tmp/out.txt
python3 -m client.client status
python3 -m client.client snapshot snap1

# chaos
python3 -m chaos.failure_injection kill N2
python3 -m chaos.failure_injection corrupt N1 --key mykey
python3 -m chaos.failure_injection revive N2
```

Or run the full automated end-to-end demo (boots the cluster, writes/reads
concurrently, kills a node, corrupts data, kills the Raft leader, snapshots,
and tears down):

```bash
python3 scripts/demo.py
```

## Known simplifications
- Raft here omits log-compaction of huge logs (metadata snapshots are taken,
  but the log itself isn't truncated against them) — fine for a demo-scale
  cluster, not for a long-running one.
- Node discovery is heartbeat-based against a fixed seed list of metadata
  URLs rather than gossip; sufficient for a small, mostly-static cluster.
- Rebalancing/scrubbing run on fixed intervals rather than being fully
  event-driven, trading a little latency for simplicity.
