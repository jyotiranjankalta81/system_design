# Distributed File System (GFS / HDFS / Colossus Style) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can lead a 45-minute System Design interview for a **Distributed File System (GFS / HDFS / Colossus / CephFS style)** from scratch—covering **HLD**, **Metadata Architecture & Scaling**, **Replication & Write Pipelines**, **Chunk Storage & Bit-Rot Self-Healing**, and **clean LLD**—without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Framing** | Functional (`mkdir`, `create`, `open`, `read`, `write`/`append`, `delete`, `ls`), Non-functional (Petabyte/Exabyte scale, high sequential throughput, durability `11 nines`, fault tolerance on commodity hardware), **Workload assumptions (GFS/HDFS vs POSIX)**, **Control vs Data Plane split**. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | **Why `64 MB` / `128 MB` chunks?** Metadata RAM math (100M files $\times$ 500 B + chunks $\times$ 150 B), why **Master RAM** becomes the bottleneck, network bandwidth vs disk IOPS. |
| **09–13 min** | **3. API Design & Data Model** | Client $\leftrightarrow$ Metadata RPCs (`GetChunkLocations`, `CreateFile`, `AllocateChunk`, `RenewLease`), Client $\leftrightarrow$ ChunkServer RPCs (`PushData`, `CommitWrite`, `ReadChunk`), Inode/Chunk tables. |
| **13–19 min** | **4. High-Level Architecture** | Metadata Cluster (Active/Standby or Raft-backed + Namespace Sharding), ChunkServers (local Linux FS + `64 KB` checksum blocks), Client SDK (metadata cache + data pipeline), **Never route data bytes through Metadata!** |
| **19–27 min** | **5. Deep Dive #1: Metadata Architecture** | In-memory namespace + **WAL + Checkpoints**, Single Master (GFS/HDFS) $\rightarrow$ **HDFS Federation / Colossus Bigtable Metadata / Ceph Dynamic Subtree Partitioning**, Small-files problem & Lease management. |
| **27–35 min** | **6. Deep Dive #2: Replication & Write Consistency** | **Pipelined Daisy-Chain Replication** (rack-aware topology), **Decoupled Data Push vs Control Commit (Primary Lease)**, **Stale Replica Detection (`ChunkVersion`)**, `RecordAppend` vs Random Write, Quorum/Erasure Coding (`RS(6,3)` / `RS(10,4)`). |
| **35–38 min** | **7. Deep Dive #3: Storage Engine, Bit-Rot & GC** | `64 KB` block CRC32 checksums & background scrubbing, Lazy Delete (rename to hidden tombstone + TTL reaper), Under-replicated chunk priority queue & rebalancing. |
| **38–43 min** | **8. LLD (Low-Level Design)** | Class diagram, `MetadataService` (WAL + Inode tree + Leases), `ChunkServer` (block checksums + version guard), `ReplicationPipeline`, `DFSClient`, concurrency & locking. |
| **43–45 min** | **9. Edge Cases & Rapid-Fire Q&A** | Split-brain Master, Hot file reads, Millions of tiny files, Primary crash mid-write, Erasure Coding vs 3x Replication trade-off. |

---

## 1. Requirements & Core Framing (00–05 min)

### Functional Requirements (FR)
1. **Hierarchical Namespace Operations:** `CreateFile`, `Mkdir`, `ListDir`, `Stat`, `Rename`, `Delete`.
2. **Large-File Read & Write:** Read byte ranges `(path, offset, length)` and write/append data streams up to multi-GB/TB files.
3. **Concurrent Appends / Writes:** Support multiple writers (via leases / atomic append or single-writer locks) without data interleaving corruption.
4. **Replication & Self-Healing:** Automatically maintain target replication factor (`RF = 3`) across racks and recover from disk/node/rack failures transparently.

### Non-Functional Requirements (NFR)
1. **Massive Capacity:** Store **100 PB – 1 EB** across **10,000+ commodity servers** where hardware failures are the **norm, not the exception**.
2. **High Sequential Throughput over Low Random Latency:** Optimize for sustained streaming throughput (MB/s–GB/s per client) rather than sub-millisecond 4 KB random POSIX writes.
3. **High Durability (`99.999999999%` / 11 nines):** Zero silent data corruption (checksums) and zero data loss on single-rack failure.
4. **High Availability:** Metadata failover `< 5–10s`; reads continue seamlessly if 1 or 2 replicas die.
5. **Control-Plane vs Data-Plane Separation:** Metadata node **never** sits in the data transfer path. Clients get chunk locations from Metadata, then stream bytes directly to/from ChunkServers.

### The Crucial Interview Framing (Say This in Minute 2!)
> *"Before designing, let's align on the workload: are we building a **GFS/HDFS-style append-mostly large-file DFS** for analytics/ML/data lakes, or a **strictly POSIX-compliant low-latency shared filesystem (like NFS/Lustre/CephFS)**? Also, what's our scale—say **100 PB total**, **100M files**, average file size ~`1 GB`, replication factor `3`?"*

Lock those defaults in! Explaining **why** large-chunk append-mostly systems relax strict POSIX random-write locking (to achieve massive throughput and simple caching) immediately establishes Staff-level intuition.

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

Let's size a **100 PB** usable storage cluster with `RF = 3`:

1. **Raw Storage & Machine Count:**
   - Usable data: `100 PB` $\times 3\text{ replicas} = \mathbf{300\text{ PB raw}}$.
   - With `100 TB` disk capacity per commodity ChunkServer (e.g., `10 × 10 TB` HDDs/NVMe):
     $$\frac{300{,}000\text{ TB}}{100\text{ TB/node}} = \mathbf{3{,}000\text{ ChunkServers}}$$
   - Spread across **~75 racks** (40 servers/rack).

2. **Why `64 MB` / `128 MB` Chunks? (The Most Important Trade-off!):**
   - Suppose chunk size = **`64 MB`** (GFS) or **`128 MB`** (HDFS):
     - Number of unique logical chunks for `100 PB`:
       $$\frac{100 \times 10^{15}\text{ B}}{64 \times 10^6\text{ B}} \approx \mathbf{1.56 \times 10^9\text{ chunks (1.56 Billion)}}$$
   - **Metadata RAM Footprint** (kept in RAM on Metadata servers for `< 1 ms` lookups):
     - Assume `~150 bytes` per chunk metadata (`chunk_id`, `version`, `size`, `3 × node_id` locations) + `~300 bytes` per file inode:
     - $1.56 \times 10^9 \times 150\text{ B} \approx \mathbf{234\text{ GB RAM}}$ (just for chunks!) + $10^8\text{ files} \times 300\text{ B} = \mathbf{30\text{ GB}}$ $\implies$ **~264 GB RAM total**!
   - **What if we used `4 KB` OS blocks instead of `64 MB` chunks?**
     - Metadata would be $16{,}000\times$ larger $\implies$ **~3.7 PB of Metadata RAM** (impossible!), and clients would hammer Metadata before every 4 KB read!
   - *Rule of Thumb:* Larger chunks (`64–128 MB`) **shrink metadata by $10^4\times$**, allow persistent TCP connections to ChunkServers, and amortize Metadata RPCs—at the cost of internal fragmentation for tiny files (solved via compaction/inline small-file storage).

3. **Heartbeat & Metadata Load:**
   - `3,000` ChunkServers sending heartbeats every `3s` = `1,000 heartbeats/sec` (tiny).
   - **Block Reports:** On startup or every 1 hour, each server reports `~500,000` chunks (`1.56B * 3 / 3000`? Actually `1.56B * 3 / 3000 = 1.56M` chunks/node $\approx 25\text{ MB}$ compressed report). Stagger block reports and use **incremental delta reports** so Metadata doesn't get DDoS'd on cluster restart!

---

## 3. API Design & Data Model (09–13 min)

### Client $\leftrightarrow$ Metadata Service API (gRPC)

```protobuf
// Namespace Operations
CreateFile(path, replication_factor, chunk_size_bytes) -> { inode_id, status }
Mkdir(path) -> { inode_id }
ListDir(path) -> { entries: [ { name, type, size, mtime } ] }
Delete(path) -> { deleted: bool } // Soft-delete (lazy GC)
Rename(src_path, dst_path) -> { ok: bool }

// Chunk Lookup & Allocation (Control Plane)
GetChunkLocations(path, chunk_index) -> {
    chunk_id, version, locations: [NodeAddr], primary_addr, lease_expiry_ms
}
AllocateChunk(path, chunk_index, client_id) -> {
    chunk_id, version, primary_addr, secondaries: [NodeAddr], lease_expiry_ms
}
RenewLease(chunk_id, primary_node_id) -> { lease_expiry_ms }
```

### Client $\leftrightarrow$ ChunkServer API (Data Plane)

```protobuf
// 1. Read Path (Direct from closest replica)
ReadChunk(chunk_id, offset_in_chunk, length) -> { bytes, checksum_verified }

// 2. Two-Phase Pipelined Write Path
// Phase A: Stream bytes down the daisy chain (no ordering needed yet!)
PushData(write_id, data_bytes, forward_targets: [NodeAddr]) -> { ack }

// Phase B: Client asks Primary to commit in a chosen serial order
CommitWrite(chunk_id, version, write_id, offset, client_id) -> { status, committed_offset }

// Replication / Healing (Metadata -> ChunkServer command)
ReplicateChunk(chunk_id, version, source_addr, target_addrs) -> { ok }
```

### Core Metadata & Storage Schemas

| Component | Entity | Key Fields | Where Stored |
| :--- | :--- | :--- | :--- |
| **Metadata** | `Inode` | `inode_id`, `path`/`parent_id`, `type` (`FILE`/`DIR`), `size`, `chunk_ids: List<uint64>`, `rf`, `state` (`ACTIVE`/`TOMBSTONE`) | In-Memory Tree + **WAL** + Checkpoint |
| **Metadata** | `ChunkMeta` | `chunk_id`, `version`, `primary_node`, `lease_expiry_mono_ms`, `replica_nodes: Set<node_id>` | `replica_nodes` rebuilt dynamically from ChunkServer block reports! |
| **ChunkServer** | `ChunkFile` | `chunk_id`, `version`, `data_file` (`64 MB` max), `meta_file` (`CRC32` per `64 KB` block) | Local Linux XFS/ext4 disk |

> **Golden Detail (GFS Insight):** Metadata **persists** `(namespace tree, inode -> chunk_ids, chunk_version)` to its WAL/Checkpoint, **NOT** `chunk_id -> replica_nodes`! Chunk locations are **soft state** rebuilt in seconds when ChunkServers connect and send block reports. This avoids keeping location updates synchronously in the Metadata WAL!

---

## 4. High-Level Architecture (13–19 min)

```mermaid
flowchart TB
    Client["DFS Client SDK<br/>(Metadata Cache + Pipeline Writer)"]

    subgraph ControlPlane ["Control Plane (Metadata Tier)"]
        MS["Active Metadata Node<br/>(In-Memory Namespace + Leases)"]
        SB["Standby / Raft Followers<br/>(WAL Sync + Checkpoints)"]
        MS <-->|Raft / Quorum Journal| SB
    end

    subgraph DataPlane ["Data Plane (Rack-Aware ChunkServers)"]
        subgraph Rack1 ["Rack 1"]
            CS1["ChunkServer 1 (Primary)<br/>Local Disk + 64KB CRC32"]
        end
        subgraph Rack2 ["Rack 2"]
            CS2["ChunkServer 2 (Secondary)<br/>Local Disk + 64KB CRC32"]
        end
        subgraph Rack3 ["Rack 3"]
            CS3["ChunkServer 3 (Tertiary)<br/>Local Disk + 64KB CRC32"]
        end
    end

    Client -- "1. Control: GetChunkLocations / AllocateChunk" --> MS
    Client -- "2. Read: Nearest Healthy Replica" --> CS1
    Client == "3a. Data Push (Daisy Chain)" ==> CS1
    CS1 == "3b. Forward Bytes" ==> CS2
    CS2 == "3c. Forward Bytes" ==> CS3
    Client -. "4. CommitWrite (Order)" .-> CS1
    CS1 -. "5. Commit Order" .-> CS2
    CS1 -. "5. Commit Order" .-> CS3
    CS1 & CS2 & CS3 -. "Heartbeats + Block Reports" .-> MS
```

### End-to-End Read Flow (Zero Metadata Bottleneck for Bulk Bytes)
1. Client splits `(offset, length)` into `chunk_index = offset // chunk_size`.
2. Client checks **local metadata cache**; on miss, calls `GetChunkLocations(path, chunk_index)` on Metadata.
3. Metadata returns `(chunk_id, version, [CS1, CS2, CS3])`, sorted by **network topology proximity** (same host > same rack > same datacenter).
4. Client reads directly from `CS1` (`ReadChunk(chunk_id, offset_in_chunk, length)`).
5. `CS1` verifies the `64 KB` block CRC32 checksums before returning bytes. If checksum fails (`CorruptChunkError`), `CS1` returns an error (and flags itself), and the Client transparently retries `CS2`!

---

## 5. Deep Dive #1: Metadata Architecture & Scaling (19–27 min)

Metadata is **the** classic bottleneck of distributed file systems. Walk the interviewer through the **evolution from v1 to Exabyte scale**:

### Stage 1: Single Active Master + Quorum Journal (GFS / HDFS HA)
- **Why In-Memory?** Every `open`, `ls`, `stat`, and chunk lookup hits RAM ($\sim 100\ \mu\text{s}$).
- **Durability (WAL + Checkpoint):**
  - Every mutation (`CreateFile`, `AllocateChunk`, `BumpVersion`, `Rename`) is written to an append-only **Write-Ahead Log (WAL)** replicated synchronously to a quorum of JournalNodes / Raft followers (e.g. `3` or `5` nodes) **before** ACKing the client.
  - Background **Checkpointer** periodically freezes/snapshots the in-memory tree to disk and truncates old WAL segments so restart recovery takes seconds, not hours.

### Stage 2: Breaking the Single-Master Ceiling (3 Industry Solutions!)
When you exceed ~`200–500M` files or `~50k` Metadata QPS, one Master's RAM and lock contention saturate. Explain how real systems scale Metadata:

1. **HDFS ViewFs / Namespace Federation (Static Subtree Sharding):**
   - Multiple independent NameNode Raft groups each own a disjoint directory subtree (`/logs` $\rightarrow$ Cluster A, `/ml-data` $\rightarrow$ Cluster B).
   - *Pros:* Zero cross-shard coordination for 99% of ops.
   - *Cons:* Cross-namespace `mv /logs/a /ml-data/a` isn't atomic; manual rebalancing if `/logs` explodes.

2. **Colossus (Google) / Bigtable-Backed Metadata Service (Stateless Metadata Tier):**
   - Decouple Metadata **compute** (stateless Metadata servers) from Metadata **state** (a sharded distributed KV/table store like Bigtable/Spanner/TiKV keyed by `(parent_inode_id, child_name)` or `path`).
   - *Pros:* Scales to **trillions of files** and **millions of QPS**; horizontal auto-splitting.
   - *Cons:* Directory `Rename` requires multi-row transactions if keyed by full path—solved by **keying by `(parent_inode_id, entry_name)`** so renaming a directory of 10M files is an $O(1)$ single-row update of its parent pointer!

3. **CephFS Dynamic Subtree Partitioning:**
   - Metadata Servers (MDS) dynamically migrate hot directory subtrees between MDS nodes based on load counters, keeping locality for `ls` while balancing hotspots.

### The "Millions of Small Files" Problem
- **Problem:** 100M files of `10 KB` each = `1 TB` of user data, yet consumes **~45 GB of Metadata RAM** and triggers 100M chunk allocations!
- **Solutions to mention:**
  1. **Inline Small Files:** Store files `< 4 KB` directly inside the Metadata Inode/KV row instead of allocating a `64 MB` chunk.
  2. **Archive / Compaction (HAR / Parquet / Iceberg / CombineFile):** Pack small files into large immutable `128 MB` container files with an index footer.
  3. **Quotas:** Enforce per-directory inode count quotas (`max_files`).

---

## 6. Deep Dive #2: Replication, Write Pipeline & Consistency (27–35 min)

### A. Rack-Aware Replica Placement
For `RF = 3` (balancing **fault tolerance** vs **cross-rack network bandwidth**):
1. **Replica 1:** On the **writer's local node** (if it's a ChunkServer) or a random healthy node on a chosen Rack A.
2. **Replica 2:** On a **different Rack B** (protects against Top-of-Rack switch or PDU power failure).
3. **Replica 3:** On a **different node in Rack B** (HDFS default: saves 1 cross-rack hop) OR **Rack C** (higher availability against simultaneous rack maintenance + disk loss).
- **Tie-breakers:** Prefer nodes with lower disk utilization and fewer recent writes; never put two replicas on the same physical host.

### B. Decoupled Data Flow vs. Control Flow (GFS Pipelined Write)
Why not send 3 copies straight from the Client? That saturates the client's NIC (`3x` egress)! Instead:

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant M as Metadata
    participant P as Primary (CS1)
    participant S1 as Secondary (CS2)
    participant S2 as Tertiary (CS3)

    C->>M: AllocateChunk / GetLease(chunk_id)
    M-->>C: Primary=CS1, Replicas=[CS1,CS2,CS3], Version=5, Lease=60s

    Note over C,S2: Phase 1 — Data Push (Bandwidth-optimal Daisy Chain, Unordered)
    C->>P: PushData(write_id, bytes)
    P->>S1: Forward(write_id, bytes)
    S1->>S2: Forward(write_id, bytes)
    S2-->>S1: DataAck
    S1-->>P: DataAck
    P-->>C: DataAck

    Note over C,S2: Phase 2 — Control Commit (Primary serializes mutation order)
    C->>P: CommitWrite(chunk_id, v5, write_id, offset)
    P->>P: Assign serial seq # & apply to local chunk
    P->>S1: ApplyWrite(chunk_id, v5, write_id, seq#)
    P->>S2: ApplyWrite(chunk_id, v5, write_id, seq#)
    S1-->>P: CommitOK
    S2-->>P: CommitOK
    P-->>C: Success! (or Error if any replica failed)
```

- **Why split Push vs Commit?**
  1. **Full NIC utilization:** Each node pushes to only 1 downstream neighbor (`Client -> CS1 -> CS2 -> CS3`) in small `64 KB` TCP chunks, overlapping network transfer across all hops.
  2. **Consistent Serialization:** Even if two clients push data concurrently in different network arrival orders, the **Primary** assigns a single global sequence order during `CommitWrite` and forces all Secondaries to apply mutations in that **exact same order**!

### C. Leases & Stale Replica Prevention (`ChunkVersion`)
- **Primary Lease (60s):** Metadata grants a time-bounded lease to one replica (`Primary`). Primary renews via heartbeats. Only the Primary can assign write order—preventing split-brain writes.
- **What if `CS3` was offline during a write and comes back up with old bytes?**
  - **Every time Metadata grants a new lease (or starts a write on a chunk), it increments `chunk_version` (`v5 -> v6`)** and persists `v6` in its WAL **before** telling the client!
  - Primary and live Secondaries update their local `chunk_version = 6`.
  - When dead `CS3` reboots and sends its Block Report claiming `chunk_id` at `v5`, Metadata sees `5 < 6`, **refuses to serve reads from `CS3`**, and schedules `CS3` to delete/overwrite the stale chunk!

### D. Handling Partial Failure & `RecordAppend`
- **Random Write Failure:** If `CS1` commits, `CS2` fails `ApplyWrite` (disk full/crash), `CS1` returns failure to Client $\implies$ replicas are **consistent? No—defined? No (inconsistent!)**. Client retries from Phase 1/2.
- **Atomic `RecordAppend` (GFS signature):** Client sends payload *without* specifying an offset; Primary picks the current EOF offset:
  - If `payload` doesn't fit in remaining `64 MB`, Primary **pads** the chunk to `64 MB`, tells Secondaries to pad, and tells Client *"retry on next chunk"*.
  - Gives **at-least-once atomic append** (if Secondary fails and Client retries, duplicates or padding may appear, handled by record checksums/IDs at reader layer)—or **strictly consistent** if combined with Quorum/Paxos-based commit + lease fencing.

### E. Replication vs. Erasure Coding (`3x` vs `RS(6,3)` / `RS(10,4)`)
Always mention this for **cold/warm tiering**!
- **Hot Data (`3x` Replication):** `200%` storage overhead (`300 PB` raw for `100 PB` usable), **fast reads** (single node, zero reconstruction math), best for active writes & hot ML/analytics data.
- **Warm/Cold Data (`Reed-Solomon RS(6,3)` or `RS(10,4)`):**
  - `RS(10,4)` splits data into `10` data blocks + `4` parity blocks $\implies$ tolerates **4 simultaneous node failures** (better than `3x` replication's 2 failures!) with only **`40%` overhead** (`140 PB` raw vs `300 PB` raw—saving **160 PB of disks**!).
  - *Trade-off:* Writes must seal a full stripe (immutable/append-only), and degraded reads require fetching `10` blocks over the network and XOR/Galois math. Therefore: **write hot as `3x`, background-convert sealed/cold chunks to `RS(10,4)`**!

---

## 7. Deep Dive #3: Storage Engine, Bit-Rot & Garbage Collection (35–38 min)

1. **Silent Data Corruption (Bit-Rot) Detection:**
   - Disks silently flip bits without throwing I/O errors.
   - Every `64 MB` chunk is divided into **`64 KB` blocks**, each paired with a **`32-bit CRC32`** checksum (`1024 × 4 B = 4 KB` of checksums per `64 MB` chunk, cached in ChunkServer RAM).
   - **On Read:** Verify CRC32 of only the overlapping `64 KB` blocks before sending bytes over the wire. On mismatch $\rightarrow$ return `CorruptChunkError`, report to Metadata, client reads healthy replica, Metadata triggers `ReplicateChunk` to heal!
   - **Background Scrubber:** Idle ChunkServer threads continuously scan cold chunks to catch silent bit-rot *before* all healthy replicas rot!

2. **Lazy Garbage Collection on `Delete(path)`:**
   - Never synchronously delete chunk files across 3 ChunkServers during `Delete(path)`—it's slow and risky if the user meant `rm -rf` by mistake.
   - Instead: Metadata atomically renames the file to a hidden tombstone (`/._trash/<inode>_<ts>`) in the WAL.
   - After a retention window (e.g., 24h), Metadata deletes the inode; when ChunkServers send heartbeats with orphaned `chunk_id`s, Metadata replies with a `DeleteChunks([chunk_ids])` list for asynchronous disk reclamation.

3. **Prioritized Self-Healing & Throttling:**
   - When a node misses heartbeats for e.g. `30s`, Metadata marks it `DEAD` and queues its chunks for re-replication:
     - **Priority 1:** Chunks with only **`1` surviving replica** (one disk away from data loss!).
     - **Priority 2:** Chunks with `2` surviving replicas.
     - **Priority 3:** Rack-diversity rebalancing (if all replicas landed on 1 rack during an outage).
   - **Replication Storm Guard:** Cap concurrent `ReplicateChunk` streams per ChunkServer (e.g., `max 2–4 streams`) so recovery traffic doesn't starve production reads/writes!

---

## 8. Low-Level Design (LLD) (38–43 min)

### Class Diagram

```mermaid
classDiagram
    class MetadataWAL {
        -List~WALRecord~ _log
        +append(op_type, payload) int
        +checkpoint(snapshot) void
        +replay() Tuple~Snapshot, List~WALRecord~~
    }

    class Inode {
        +int inode_id
        +str name
        +InodeType type
        +int size
        +List~int~ chunk_ids
        +int replication_factor
        +bool deleted
    }

    class ChunkMeta {
        +int chunk_id
        +int version
        +int size
        +Set~str~ replica_node_ids
        +str primary_node_id
        +int lease_expires_at_ms
    }

    class MetadataService {
        -MetadataWAL _wal
        -Dict~str, Inode~ _path_index
        -Dict~int, ChunkMeta~ _chunks
        -Dict~str, NodeInfo~ _nodes
        +mkdir(path) Inode
        +create_file(path, rf) Inode
        +allocate_chunk(path, chunk_idx, client_id) WriteLease
        +get_chunk_locations(path, chunk_idx) ChunkLocations
        +heartbeat(node_id, block_reports) HeartbeatResponse
        +delete_file(path) bool
        +run_gc_and_heal() int
    }

    class ChunkBlockStore {
        -int _block_size
        -Dict~int, LocalChunk~ _chunks
        +stage_write(write_id, data) void
        +commit_write(chunk_id, version, write_id, offset) int
        +read(chunk_id, offset, length) bytes
        +verify_checksums(chunk_id) bool
        +corrupt_for_test(chunk_id, offset) void
    }

    class ChunkServer {
        +str node_id
        +str rack_id
        -ChunkBlockStore _store
        +push_data(write_id, data, forward_chain) void
        +commit_write(chunk_id, version, write_id, offset) int
        +read_chunk(chunk_id, offset, length) bytes
        +replicate_from(chunk_id, version, source_server) void
    }

    class DFSClient {
        -MetadataService _meta
        -Dict~str, ChunkServer~ _cluster
        +write_file(path, data) int
        +read_file(path, offset, length) bytes
        +append_file(path, data) int
    }

    MetadataService *-- MetadataWAL
    MetadataService *-- Inode
    MetadataService *-- ChunkMeta
    ChunkServer *-- ChunkBlockStore
    DFSClient --> MetadataService
    DFSClient --> ChunkServer
```

### Design Patterns & Concurrency Highlights
1. **Control-Plane / Data-Plane Split:** `DFSClient` only calls `MetadataService` to resolve chunk handles and leases; bulk byte transfers go directly through `ChunkServer` (`push_data` $\rightarrow$ `commit_write` / `read_chunk`).
2. **Two-Phase Pipelined Replication:** `ChunkServer.push_data()` buffers bytes in a staging map keyed by `write_id` and forwards down the `forward_chain` (`CS1 -> CS2 -> CS3`). `commit_write()` on the Primary validates the lease + `chunk_version`, assigns a sequence order, applies locally, and commits on all Secondaries.
3. **Block-Level Integrity (`64 KB` CRC32):** `ChunkBlockStore` splits every chunk into fixed blocks and stores a `CRC32` per block. `read()` recomputes and validates checksums on every accessed block, raising `ChunkCorruptedError` on bit-rot so the client fails over to another replica and Metadata heals the bad replica.
4. **WAL + Checkpoint Recovery:** Every Metadata namespace/version mutation is appended to `MetadataWAL` under lock; `MetadataService.recover()` rebuilds exact state from the latest snapshot + WAL tail, while ChunkServer `replica_node_ids` are rebuilt dynamically via `heartbeat()` block reports.

> **Reference Implementation:** See [distributed_file_system_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/distributed_file_system_lld.py) for a complete, runnable Python implementation covering `MetadataService` (Inode tree, WAL + Checkpoint recovery, Rack-aware placement, Primary leases, `ChunkVersion`, Lazy GC, Priority self-healing), `ChunkServer` (Daisy-chain `push_data`, Primary-ordered `commit_write`, `CRC32` block checksums), `DFSClient`, and an automated test suite simulating bit-rot, node death, stale replicas, and Master crash recovery.

---

## 9. Edge Cases & Rapid-Fire Tricky Follow-ups (43–45 min)

1. **Q: "What if the Primary ChunkServer crashes AFTER applying a write locally, BEFORE forwarding `CommitWrite` to Secondaries?"**
   - *A:* The Primary returns an error/timeout to the Client (or never ACKs). Meanwhile, the lease expires (`60s`), Metadata bumps `chunk_version` (`v5 -> v6`), elects a new Primary among surviving replicas, and the Client retries. Any replica missing the write or lagging in `chunk_version` is detected via version mismatch and overwritten/re-replicated from the healthy Primary!
2. **Q: "What if a popular file (e.g., an ML model weights file or broadcast lookup table) gets read by 10,000 workers simultaneously?"**
   - *A:* A single chunk only has `3` replicas, so `3` ChunkServers will saturate their NICs! **Fix:**
     1. Dynamically increase `replication_factor` (`3 -> 20+`) for hot chunks detected via read counters.
     2. Put a distributed **read-through SSD/RAM cache tier** (Alluxio / local worker cache) in front, or let clients read chunks P2P (BitTorrent-style).
3. **Q: "What if the Active Metadata node crashes mid-operation—could two Masters issue conflicting leases (split-brain)?"**
   - *A:* Prevented by **Raft / Quorum Journal fencing**: only the leader holding a valid Raft term/fencing token can append to the JournalNodes. If an old Master wakes up from a GC pause, its Journal writes are rejected by the higher term (`epoch`), and it steps down before issuing any lease. Also, the new Master waits `1 × max_lease_duration` (or revokes leases via epoch) before granting new write leases.
4. **Q: "How do you rebalance disks when you add 500 brand-new empty ChunkServers to a 90%-full cluster?"**
   - *A:* Run a **background Cluster Rebalancer** that calculates cluster average utilization (e.g. `75%`) and migrates chunks from >`85%` nodes to <`65%` nodes—**while enforcing rack-diversity invariants and rate-limiting bandwidth** (e.g. max `50 MB/s` per node) so foreground traffic stays unaffected.
5. **Q: "Why didn't you use Consistent Hashing (like Dynamo/Cassandra) for placing chunks directly without Metadata?"**
   - *A:* Consistent hashing works for flat `key -> value` blobs, **not** hierarchical directories (`ls /a/b`, atomic `mv /a /b`, permissions, file lengths) and makes heterogeneous disk sizes, rack-aware healing, and hot-chunk replication expansion much harder. Separating **Directory/Inode Metadata** from **Chunk Placement** gives full filesystem semantics plus flexible placement policies!
