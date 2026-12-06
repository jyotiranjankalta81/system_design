# Distributed Database (Consensus, Replication & Distributed Transactions) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Distributed SQL / NewSQL Database** (modeled after CockroachDB, Spanner, TiDB) end-to-end—covering **Multi-Raft Consensus**, **LSM-Tree + MVCC Storage**, **Linearizable Reads (`ReadIndex` / Leases)**, **Cross-Shard 2PC + HLC**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Point KV/SQL CRUD, ordered range scans, multi-shard ACID transactions, auto-sharding & rebalancing. **NFR:** Linearizable/Serializable isolation, `2f+1` Raft quorum tolerance, `< 10–20 ms` single-shard p99, `99.999%` durability, horizontal scale. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `100 TB` logical data (`300 TB` at `RF=3`), `100K TPS` (`70K` reads / `30K` writes), range sizing (`64 MB–512 MB` $\rightarrow$ `~200K` ranges), Multi-Raft coalesced heartbeats, storage node count (`~100` nodes), WAL `fsync` IOPS. |
| **09–13 min** | **3. API & Consensus Contracts** | Client KV/SQL + Transaction RPCs (`Get`, `Put`, `Scan`, `Begin/Commit`), Raft RPCs (`RequestVote`, `AppendEntries`), and `RangeDescriptor` routing metadata. |
| **13–17 min** | **4. High-Level Design (HLD)** | Draw end-to-end architecture: `Client -> SQL/KV Router + Metadata Cache -> Tx Coordinator -> Storage Nodes (Multi-Raft Ranges) -> Local Storage Engine (WAL + MemTable + SSTables)` + `Placement Driver`. |
| **17–24 min** | **5. Deep Dive #1: Sharding & Multi-Raft** | Ordered range partitioning vs. hash, Raft leader election & Log Matching invariant, **`ReadIndex` / Leader Leases** for fast linearizable reads, follower reads, range splitting & Placement Driver rebalancing. |
| **24–31 min** | **6. Deep Dive #2: Storage Engine & MVCC** | Group-committed **WAL**, **LSM-Tree** (`MemTable -> Imm -> L0..Ln` leveled compaction + Bloom filters), **MVCC** timestamped keys `(key, ts)`, snapshot reads, and MVCC garbage collection. |
| **31–36 min** | **7. Deep Dive #3: Distributed Transactions** | **2PC over Raft** (eliminating coordinator SPOF), **HLC / TrueTime** uncertainty windows, **Percolator / Parallel Commits & Write Intents**, deadlock prevention (`Wait-Die` / timestamp ordering). |
| **36–42 min** | **8. LLD (Low-Level Design)** | `RaftNode` + `RaftCluster`, `LSMStorageEngine` (`WAL`, `BloomFilter`, `SSTable`, MVCC), `RangeRouter`, and `TwoPhaseCommitCoordinator`. |
| **42–45 min** | **9. Ops, Edge Cases & Follow-ups** | Split-brain prevention, compaction write stalls, Raft snapshot catch-up, hot-range mitigation, rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Point & Range Access:** Support low-latency `Get(key)`, `Put(key, val)`, `Delete(key)`, and ordered `Scan(start_key, end_key)` (crucial for SQL secondary indexes and `WHERE id BETWEEN a AND b`).
2. **Distributed ACID Transactions:** Support multi-key, cross-shard **ACID transactions** (Atomicity, Consistency, Isolation, Durability) with strict **Serializable** (or Snapshot) isolation.
3. **Automatic Sharding & Elastic Scaling:** Split hot or oversized key ranges transparently across storage nodes and rebalance replicas automatically when nodes join or fail.
4. **Fault-Tolerant Replication:** Replicate every shard across multiple failure domains (AZs/racks) so the cluster survives minority node or rack failures with **zero data loss (RPO = 0)**.

### Non-Functional Requirements (NFR)
1. **Strong Consistency:** **Linearizable** single-key operations and **Serializable** multi-key transactions (no stale reads, no write skew, no lost updates).
2. **Fault Tolerance (`2f + 1`):** Survive $f$ replica failures per shard via quorum consensus (`RF = 3` tolerates `1` node/AZ failure; `RF = 5` tolerates `2`).
3. **Latency Budget:** Single-shard read/write **p99 < 10–20 ms** (same-region multi-AZ); cross-shard 2PC transaction **p99 < 30–60 ms**.
4. **Scale & Throughput:** **100 TB+** logical data, **100K+ TPS**, linear horizontal scalability by adding commodity NVMe storage nodes.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a distributed transactional KV/SQL store using ordered range sharding with Multi-Raft (`RF=3`) for consensus, an LSM-tree + MVCC storage engine per node, and 2PC + Hybrid Logical Clocks for cross-shard ACID transactions—targeting 100 TB, 100K TPS, and <20 ms single-shard p99. Should I prioritize single-region multi-AZ or geo-distributed multi-region?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Storage & Range Sizing
- **Logical Data:** **100 TB** ($\text{100,000 GB}$).
- **Replication Factor (`RF = 3`):** $100\text{ TB} \times 3 = \mathbf{300\text{ TB}}$ raw replicated data (plus ~20% compaction/MVCC headroom $\rightarrow$ **~360 TB** usable NVMe).
- **Range / Shard Size:** Keep each Raft range between **64 MB and 512 MB** (CockroachDB defaults to 512 MB; TiKV defaults to 96 MB)—small enough to split/rebalance in seconds, large enough to limit Raft metadata overhead:
  - At `512 MB/range`: $\frac{100\text{ TB}}{512\text{ MB}} \approx \mathbf{200{,}000\text{ logical ranges}}$ ($\rightarrow$ `600,000` Raft replicas across the cluster).
- **Storage Node Sizing:** Assume **4 TB NVMe SSD + 64 GB RAM + 16 vCPU** per storage node (utilize ~75% disk = `3 TB/node`):
  - Nodes needed: $\frac{360\text{ TB}}{3\text{ TB/node}} = \mathbf{120\text{ storage nodes}}$ (~40 nodes per AZ across 3 AZs).
  - Ranges per node: $\frac{600{,}000}{120} = \mathbf{5{,}000\text{ Raft replicas/node}}$.

### Throughput, Heartbeats & IOPS
- **Workload:** **100,000 TPS** (70% reads = `70K QPS`, 30% writes = `30K TPS`).
- **Per-Node Load:** $\frac{100{,}000}{120} \approx \mathbf{833\text{ TPS/node}}$ (very comfortable for NVMe).
- **Multi-Raft Heartbeat Math (Why Coalescing Matters!):**
  - If `5,000` Raft groups per node each sent individual `100 ms` heartbeats: $5{,}000 \times 10 = \mathbf{50{,}000\text{ RPCs/sec/node}}$ just for idle heartbeats!
  - **Fix (Multi-Raft):** Batch/coalesce heartbeats per **node-to-node TCP connection** (`120` peers $\times 10 = 1{,}200$ coalesced packets/sec) and **quiesce** idle ranges.
- **WAL & NVMe IOPS:** `30K` logical writes/sec $\times$ `RF=3` = `90K` replica appends/sec $\rightarrow$ `750` appends/sec/node; with **WAL group commit** (batching appends every `1–2 ms`), that's only **~500 `fsync`s/sec/node** (NVMe handles `100K+` IOPS).

---

## 3. API & Consensus Contracts (09–13 min)

### 3.1 Client / Transaction Manager API
```protobuf
service DistributedDB {
  rpc Get(GetRequest) returns (GetResponse);          // key, read_ts (optional)
  rpc Put(PutRequest) returns (PutResponse);          // key, value
  rpc Scan(ScanRequest) returns (ScanResponse);       // start_key, end_key, limit, read_ts
  rpc BeginTx(BeginTxRequest) returns (TxContext);    // returns tx_id, start_hlc, priority
  rpc MutateTx(MutateTxRequest) returns (MutateAck);  // buffers or writes intents
  rpc CommitTx(CommitTxRequest) returns (CommitResp); // 2PC commit / abort
}
```

### 3.2 Raft Consensus RPCs (Per Range)
```protobuf
message RequestVoteReq {
  uint64 term = 1;
  string candidate_id = 2;
  uint64 last_log_index = 3;
  uint64 last_log_term = 4;
}

message AppendEntriesReq {
  uint64 term = 1;
  string leader_id = 2;
  uint64 prev_log_index = 3;
  uint64 prev_log_term = 4;
  repeated LogEntry entries = 5;  // empty for heartbeat
  uint64 leader_commit = 6;
}
```

### 3.3 Range Descriptor (Metadata Routing Table)
```json
{
  "range_id": 4092,
  "start_key": "orders/00001000",
  "end_key": "orders/00002000",
  "epoch": 7,
  "replicas": [
    {"node_id": "n1", "az": "us-east-1a", "role": "LEADER"},
    {"node_id": "n2", "az": "us-east-1b", "role": "FOLLOWER"},
    {"node_id": "n3", "az": "us-east-1c", "role": "FOLLOWER"}
  ]
}
```

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    Client(["SQL / KV Clients"]) --> Router["SQL / KV Gateway Router\n(Metadata Cache + Tx Coordinator)"]

    subgraph ControlPlane ["Placement Driver / Metadata Cluster (Raft)"]
        PD["Placement Driver (PD)\n(Range Table, Split/Balance, HLC/TSO)"]
    end

    Router -.->|"Range Lookup on Cache Miss\n(or Epoch Stale Retry)"| PD

    subgraph StorageCluster ["Storage Nodes (120+ Multi-Raft Nodes across 3 AZs)"]
        subgraph Node1 ["Storage Node 1 (AZ-a)"]
            R1L["Range 1 [a..m]\nRaft LEADER"]
            R2F["Range 2 [m..z]\nRaft FOLLOWER"]
            LSM1[("Local Storage Engine\nWAL + MemTable + SSTables (MVCC)")]
            R1L --> LSM1
            R2F --> LSM1
        end
        subgraph Node2 ["Storage Node 2 (AZ-b)"]
            R1F["Range 1 [a..m]\nRaft FOLLOWER"]
            R2L["Range 2 [m..z]\nRaft LEADER"]
            LSM2[("Local Storage Engine\nWAL + MemTable + SSTables (MVCC)")]
            R1F --> LSM2
            R2L --> LSM2
        end
        subgraph Node3 ["Storage Node 3 (AZ-c)"]
            R1F2["Range 1 [a..m]\nRaft FOLLOWER"]
            R2F2["Range 2 [m..z]\nRaft FOLLOWER"]
            LSM3[("Local Storage Engine\nWAL + MemTable + SSTables (MVCC)")]
            R1F2 --> LSM3
            R2F2 --> LSM3
        end
    end

    Router -->|"Single-Shard / 2PC Prepare & Commit"| R1L
    Router -->|"Single-Shard / 2PC Prepare & Commit"| R2L
    R1L <-->|"Coalesced Multi-Raft AppendEntries"| R1F
    R1L <-->|"Coalesced Multi-Raft AppendEntries"| R1F2
    R2L <-->|"Coalesced Multi-Raft AppendEntries"| R2F
    R2L <-->|"Coalesced Multi-Raft AppendEntries"| R2F2
    Node1 -.->|"Heartbeats & Range Stats"| PD
```

### End-to-End Request Paths
1. **Single-Shard Write:** Client $\rightarrow$ Router checks local `RangeDescriptor` cache $\rightarrow$ forwards to Range Leader $\rightarrow$ Leader appends to its Raft log + sends `AppendEntries` to followers $\rightarrow$ once **majority (`2/3`)** fsyncs to their WALs, Leader advances `commitIndex`, applies mutation to local **LSM-Tree** (`WAL + MemTable`), and responds `OK`.
2. **Linearizable Single-Shard Read:** Router hits Range Leader $\rightarrow$ Leader verifies leadership via **Lease** (zero network RTT) or **`ReadIndex`** (lightweight heartbeat quorum) $\rightarrow$ waits until `appliedIndex >= readIndex` $\rightarrow$ reads MVCC value from `MemTable`/SSTables.
3. **Multi-Shard Write Transaction:** Router acts as **Transaction Coordinator** $\rightarrow$ assigns HLC `tx_ts` $\rightarrow$ writes provisional **Write Intents** (`2PC Prepare`) into each involved Raft range $\rightarrow$ atomically flips transaction record from `PENDING` to `COMMITTED` $\rightarrow$ returns `OK` immediately while asynchronously resolving intents.

---

## 5. Deep Dive #1: Sharding & Multi-Raft Consensus (17–24 min)

### 5.1 Range Partitioning vs. Hash Partitioning
| Dimension | Ordered Range Partitioning | Consistent Hash Partitioning |
| :--- | :--- | :--- |
| **Range Scans (`Scan`)** | **$O(\log R + k)$** — contiguous keys live in adjacent ranges | **$O(\text{all shards})$** scatter-gather |
| **Dynamic Splitting** | Easy: split range `[a..z]` at midpoint key `m` | Requires vnode migration / full rehash |
| **Hotspot Risk** | Monotonic keys (timestamps, auto-increment IDs) hit tail range | Evenly spread by hash |
| **Production Fix** | **Ordered Ranges** + **Hash-prefixed / UUIDv4 / salted keys** for monotonic tables | Used in pure KV stores (Dynamo/Cassandra) |

### 5.2 Raft Consensus Core Invariants
Every range runs an independent Raft state machine ensuring **State Machine Safety**:
1. **Leader Election & Term Monotonicity:**
   - Nodes start as `FOLLOWER`. On randomized `election_timeout` (`150–300 ms`), a follower increments `current_term`, votes for itself, and broadcasts `RequestVote`.
   - A voter grants its vote **at most once per term**, and **only if** the candidate's log is at least as up-to-date (`(last_log_term, last_log_index) >= voter's`).
   - Any node observing a `term > current_term` immediately updates `current_term` and steps down to `FOLLOWER`.
2. **Log Matching & Commit Safety:**
   - `AppendEntries` includes `(prev_log_index, prev_log_term)`. If the follower's log disagrees, it rejects; the leader decrements `next_index` (or jumps back by conflicting term) until logs match, then overwrites diverged suffix entries.
   - **Leader Completeness:** A leader can only advance `commit_index` directly for entries from its **current term** once stored on a majority; prior-term entries are committed indirectly once a current-term entry commits.

### 5.3 Fast Linearizable Reads: `ReadIndex` vs. Leader Leases
Writing every read through the Raft log guarantees linearizability but wastes disk/WAL bandwidth. Production systems use two optimizations:
1. **`ReadIndex` (Zero Disk Write, 1 Heartbeat RTT):**
   - Leader records `readIndex = commitIndex`.
   - Sends a lightweight empty `AppendEntries` heartbeat round to confirm it is still the valid leader (preventing stale-leader reads during partition).
   - Waits until `lastApplied >= readIndex` and reads locally from the LSM engine.
2. **Leader Leases (Zero Network RTT!):**
   - Followers promise not to vote for a new leader until `lease_expiry` (`election_timeout_min` minus max clock drift $\epsilon$).
   - While `now_local + max_clock_drift < lease_expiry`, the leader serves linearizable reads **purely from local memory/disk with 0 RTT**!
3. **Follower Reads (Bounded Staleness):**
   - For read-heavy analytics or geo-distributed replicas, Raft leaders periodically broadcast a **`Closed Timestamp`** (no future writes will be accepted $\le T_{\text{closed}}$). Local followers serve snapshot reads at `ts <= T_closed` locally without hitting the leader!

### 5.4 Range Splitting & Rebalancing
- **Split Trigger:** When a range exceeds `512 MB` (or sustains high QPS), the Leader proposes a **`Split` command** through Raft itself so all replicas split deterministically at the exact `appliedIndex` into `[start..mid)` and `[mid..end)`.
- **Rebalancing (Placement Driver):** Nodes send periodic store heartbeats (disk usage, QPS, leader count). PD issues `AddLearner -> PromoteVoter -> RemoveVoter` Raft **`ConfChange`** commands one replica at a time so quorum is never weakened during migration.

---

## 6. Deep Dive #2: Storage Engine & MVCC (24–31 min)

### 6.1 LSM-Tree Architecture (Why B-Trees Lose on Write-Heavy NVMe)
B-Trees perform random in-place 4–16 KB page overwrites (high write amplification and page latching under concurrency). **Log-Structured Merge-Trees (RocksDB / Pebble)** convert random writes into sequential appends:

```mermaid
flowchart LR
    Write["Raft Apply (Committed Batch)"] --> WAL["1. Append WAL\n(Sequential fsync)"]
    Write --> Mem["2. Insert MemTable\n(SkipList in RAM)"]
    Mem -->|"Full (64 MB)"| Imm["3. Immutable MemTable"]
    Imm -->|"Background Flush"| L0["L0 SSTables\n(Overlapping Key Ranges)"]
    L0 -->|"Leveled Compaction\n(10x Size Ratio)"| L1["L1..Ln SSTables\n(Disjoint Sorted Runs + Bloom Filters)"]
```

- **Write Path:** Append `(key, ts, op, val)` to sequential **WAL** (using **group commit** across concurrent Raft ranges) $\rightarrow$ insert into lock-free in-memory `MemTable` (`SkipList`). When `MemTable` hits `64 MB`, freeze as `Immutable MemTable` and flush asynchronously to `L0`.
- **Read Path:** Check `MemTable` $\rightarrow$ `Immutable MemTable`s $\rightarrow$ **every** `L0` SSTable (since L0 ranges overlap) $\rightarrow$ **at most 1** SSTable per level `L1..Ln` (disjoint sorted key ranges).
- **Bloom Filters & Index Blocks:** Each SSTable embeds a **10-bit/key Bloom filter** (~1% false positive rate) in RAM so negative lookups skip disk I/O 99% of the time, plus a binary-searched block index to fetch a single 4 KB data block.
- **Leveled Compaction:** Background threads merge `L0` into `L1` and `Li` into `Li+1` (10x size ratio per level), dropping overwritten MVCC versions and tombstones (`DELETE` markers) to reclaim space and keep read amplification bounded.

### 6.2 MVCC (Multi-Version Concurrency Control)
- Keys are stored logically sorted as **`(user_key, descending_timestamp)`** so the newest version sits immediately first on disk!
- **Non-Blocking Snapshot Reads:** A reader with `read_ts = 100` simply seeks to `(user_key, 100)` and reads the first version with `ts <= 100`—**readers never block writers, and writers never block readers!**
- **MVCC Garbage Collection (GC):** Retaining every historical version forever explodes disk usage. The cluster tracks a **`GC_safe_point`** (`now - gc_ttl`, e.g., 10–30 min, clamped below the oldest active long-running transaction). During SSTable compaction, versions older than `GC_safe_point` (except the latest live version $\le \text{GC\_safe\_point}$) are purged.

---

## 7. Deep Dive #3: Distributed Transactions & Time (31–36 min)

### 7.1 2PC Over Raft Groups (Solving Classic 2PC's Fatal Flaw)
- **Classic 2PC Flaw:** If the Coordinator crashes after `PREPARE`, participants stay blocked holding locks indefinitely.
- **NewSQL Fix:** Both the **Coordinator's Transaction Record** and **every Participant Range** are **Raft groups**! Even if the Coordinator node dies, a surviving Raft replica of the Transaction Record range recovers the decision (`COMMITTED` or `ABORTED`) and resolves participant locks.

### 7.2 Distributed Clocks: TrueTime vs. Hybrid Logical Clocks (HLC)
To order transactions globally without a single centralized bottleneck:
- **Google Spanner (TrueTime):** Uses GPS + atomic clocks in every datacenter exposing bounded uncertainty $[t_{\text{earliest}}, t_{\text{latest}}]$ with $\epsilon \approx 1\text{–}7\text{ ms}$. On commit, the coordinator performs **Commit Wait** (sleeps $2\epsilon$) before releasing locks so real-time order (`External Consistency`) strictly matches timestamp order.
- **CockroachDB (HLC — Commodity Hardware):** Combines `physical_time` (NTP) + `logical_counter`:
  - `HLC = (max(pt, local_wall), logical)` ensuring monotonic causality across messages.
  - Because NTP drift $\epsilon_{\max}$ can be `~100–500 ms`, CockroachDB avoids sleeping on writes; instead, if a **reader** encounters a value whose timestamp falls inside `[read_ts, read_ts + max_offset]`, it triggers a **Read Restart** (bumps `read_ts` and retries).

### 7.3 Percolator / Parallel Commits & Write Intents
```mermaid
sequenceDiagram
    autonumber
    participant C as Tx Coordinator
    participant TxRec as Tx Record Range (Raft)
    participant S1 as Shard 1 (Key A)
    participant S2 as Shard 2 (Key B)

    C->>TxRec: Write TxRecord(tx_id, status=PENDING)
    par Prepare Phase (Write Intents)
        C->>S1: WriteIntent(key=A, ts=105, val=v1, tx_id)
        C->>S2: WriteIntent(key=B, ts=105, val=v2, tx_id)
    end
    Note over C,S2: If conflict or Prepare fails -> Abort & delete intents
    C->>TxRec: Raft Commit TxRecord(tx_id, status=COMMITTED)
    C-->>Client: Return COMMITTED (Fast Ack!)
    par Async Intent Resolution
        C->>S1: ResolveIntent(key=A, COMMIT)
        C->>S2: ResolveIntent(key=B, COMMIT)
    end
```
- **Write Intents:** During `Prepare`, shards write provisional MVCC records tagged with `tx_id` (acting as **both** the uncommitted data and the lock!).
- **Parallel Commits (1-RTT Optimization):** Instead of waiting for `WriteIntents` to finish *before* writing `COMMITTED`, mark `TxRecord = STAGING` with the list of intent keys and send intents + staging in parallel—a reader seeing an intent checks `TxRecord` (and verifies all listed intents exist if `STAGING`), cutting commit latency by 1 full Raft RTT!
- **Deadlock Prevention:** Use **Wait-Die** (older transactions wait for younger ones; younger transactions abort & retry with exponential backoff) or **Priority-based Wound-Wait** so distributed deadlock detection graphs are unnecessary.

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class DistributedDB {
        -RangeRouter router
        -TwoPhaseCommitCoordinator txCoordinator
        +get(key, readTs) Optional~Value~
        +put(key, value) void
        +beginTx() Transaction
        +commitTx(Transaction) bool
    }
    class RangeRouter {
        -List~RangeShard~ sortedRanges
        +locateRange(key) RangeShard
        +splitRange(rangeId, splitKey) void
    }
    class RangeShard {
        -RaftCluster raft
        -Map~String, WriteIntent~ intents
        +propose(Command) bool
        +readLinearizable(key, readTs) Optional~Value~
        +prepareIntent(txId, key, val, ts) bool
        +resolveIntent(txId, key, commit) void
    }
    class RaftCluster {
        -List~RaftNode~ nodes
        +tickElection() RaftNode
        +replicate(Command) bool
        +partitionNode(nodeId) void
        +healPartition(nodeId) void
    }
    class RaftNode {
        -int currentTerm
        -String votedFor
        -List~LogEntry~ log
        -int commitIndex
        -LSMStorageEngine engine
        +handleRequestVote(req) VoteResp
        +handleAppendEntries(req) AppendResp
    }
    class LSMStorageEngine {
        -WAL wal
        -MemTable memTable
        -List~List~SSTable~~ levels
        +put(key, val, ts) void
        +get(key, readTs) Optional~Value~
        +compact() void
        +gc(safeTs) void
    }
    class TwoPhaseCommitCoordinator {
        -HLC clock
        +execute(tx, writes) bool
    }

    DistributedDB --> RangeRouter
    DistributedDB --> TwoPhaseCommitCoordinator
    RangeRouter --> RangeShard
    RangeShard --> RaftCluster
    RaftCluster --> RaftNode
    RaftNode --> LSMStorageEngine
    TwoPhaseCommitCoordinator --> RangeRouter
```

### Key LLD Patterns & Why They Impress Interviewers
1. **Raft + LSM Separation (`RaftNode` $\rightarrow$ `LSMStorageEngine`):** Raft owns replicated log ordering and quorum state; the LSM engine is a pure deterministic state machine applied in `commitIndex` order, allowing crash recovery via WAL replay + Raft truncation.
2. **MVCC + Tombstones (`(key, ts)`):** Deletes write a tombstone marker at `ts` rather than mutating old SSTables in-place, preserving snapshot isolation and enabling fast sequential flushes.
3. **Bloom Filter Short-Circuiting:** Each immutable `SSTable` owns a `BloomFilter` so point lookups avoid scanning cold disk tables when a key does not exist.
4. **Intent-Based 2PC (`prepareIntent` / `resolveIntent`):** Separates conflict detection (`Prepare`) from atomic visibility (`COMMITTED` transaction record) and clean rollback (`ABORT`).

*(See runnable reference implementation in [distributed_database_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/distributed_database_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **Lagging Follower & Raft Snapshots:** If a follower falls so far behind that the leader has compacted/truncated its Raft log, the leader streams an **SSTable snapshot** (`InstallSnapshot` RPC) directly to bring the follower up to `snapshot_index`.
- **Compaction Write Stalls:** Under sustained burst writes, `L0` SSTable count can spike (causing read amplification collapse). Throttle incoming writes gently when `L0 >= 12` files and dedicate NVMe I/O bandwidth to L0$\rightarrow$L1 compaction.
- **Hotspot Mitigation:** Monitor per-range QPS in Placement Driver; enable **load-based range splitting** (split a 50 MB hot range in half even before it hits 512 MB!) and scatter leaders evenly across nodes (`leader-balancer`).

### Top 10 Rapid-Fire Interview Follow-ups
1. **Why Raft instead of Paxos (Multi-Paxos)?**
   - Raft enforces a **strong leader** and sequential log order (`prevLogIndex`/`prevLogTerm` check), making leader election, log repair, and membership changes (`ConfChange`) far simpler to implement and reason about with identical quorum safety.
2. **How do you prevent split-brain in Raft?**
   - Strict quorum intersection (`majority = floor(N/2) + 1`): any two majorities in the same term share at least one overlapping node, and a node votes at most once per term. An isolated old leader cannot commit writes or renew its lease.
3. **What happens if a client reads from a partitioned old leader?**
   - Without `ReadIndex` or valid `Lease`, an isolated old leader could return stale data. With `ReadIndex`, its heartbeat fails to reach a majority and the read fails/redirects; with `Lease`, its lease expires before any new leader's lease can begin.
4. **Why does LSM-Tree need `L0` compaction if `MemTable` is already sorted?**
   - Each `MemTable` flush creates a new `L0` file spanning the full key range of the shard, so multiple `L0` files overlap in key space. Reads must check *all* `L0` files; compacting `L0` into disjoint `L1` sorted runs restores `O(1)` file lookup per level.
5. **What if the 2PC Transaction Coordinator crashes right after `Prepare` succeeds?**
   - Because `TxRecord` itself lives in a Raft group with a `PENDING` status and a liveness heartbeat (`txn_expiration`), another coordinator or conflicting transaction checks `TxRecord`, aborts expired `PENDING` transactions, and rolls back their intents.
6. **How do secondary SQL indexes work in a distributed database?**
   - Secondary index entries `(index_col, pk) -> empty/covering_cols` live in separate ranges from the primary table `(pk) -> row`. Updating a row with 2 secondary indexes becomes a **3-shard 2PC transaction**!
7. **How does `Wait-Die` prevent distributed deadlocks without a global wait-for graph?**
   - Every transaction gets an immutable `(start_ts, tx_id)` priority. If `T1` encounters a lock held by `T2`, `T1` waits only if `T1` is **older** (`T1.ts < T2.ts`); if `T1` is younger, it **dies** (aborts & retries), creating a strict total order that makes cycles impossible.
8. **How do you handle a transaction that reads a key with an unresolved Write Intent?**
   - The reader checks the intent's `TxRecord`: if `COMMITTED`, it treats the intent as committed (and can clean it up inline); if `ABORTED`, it ignores/deletes it; if `PENDING`, it pushes/waits (or triggers `Wait-Die`) depending on timestamp priority.
9. **Why use HLC instead of plain wall-clock timestamps (`time.time()`)?**
   - Wall clocks can jump backward (NTP step) or drift between nodes, breaking causality (`T2` depends on `T1` yet gets a smaller timestamp). HLC guarantees `hlc(event_after) > hlc(event_before)` even under bounded NTP skew.
10. **How do you avoid a single node holding all Raft leaders after a rolling restart?**
    - Use **Lease/Leader Transfer** (`TimeoutNow` RPC) before draining a node for maintenance, and run a periodic **Leader Balancer** in Placement Driver that moves leadership across AZs to match cluster capacity.

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: we designed an elastic, strongly consistent distributed database partitioned into ordered **512 MB Ranges**, each replicated across 3 AZs via **Multi-Raft** with coalesced heartbeats. Every replica persists mutations sequentially into a group-committed **WAL** and **LSM-Tree** (`MemTable -> L0..Ln` with **Bloom filters** and **MVCC** timestamped versions), serving linearizable reads at zero disk cost via **Leader Leases / `ReadIndex`**. Cross-shard transactions run **2PC over Raft-backed Transaction Records and Write Intents** ordered by **Hybrid Logical Clocks**, eliminating single-node coordinator SPOFs while delivering **<20 ms single-shard p99**, **Serializable ACID**, and **zero data loss**."*
