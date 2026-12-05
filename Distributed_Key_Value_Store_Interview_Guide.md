# Distributed Key-Value Store — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can lead a 45-minute System Design interview for a **Distributed Key-Value Store** (Dynamo / Cassandra-inspired) end-to-end—covering requirements, capacity math, **Consistent Hashing + Virtual Nodes**, **Replication & Tunable Quorums (`N, W, R`)**, **Vector Clocks & Conflict Resolution**, **Failure Handling (Hinted Handoff, Read Repair, Merkle Trees)**, **LSM-Tree Storage Engine**, and **clean LLD**—without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | Functional (`put`, `get`, `delete`), Non-functional (CAP/PACELC trade-off, tunable consistency, `< 10 ms` p99 latency, high availability, linear horizontal scale, small value size `< 1 MB`). |
| **05–09 min** | **2. Back-of-the-Envelope Math** | 100k–500k QPS, storage sizing (e.g., 100 TB raw $\times$ 3 replicas = 300 TB), node count, RAM for MemTables/Bloom filters/indexes, network bandwidth. |
| **09–13 min** | **3. API & Core Architecture** | `GET(key) -> (value, context)`, `PUT(key, value, context)`, `DELETE(key, context)` (tombstones); Coordinator-based **Dynamo-style leaderless** ring vs Leader-based (Raft/Paxos) comparison. |
| **13–21 min** | **4. Deep Dive #1: Partitioning** | Range vs Hash partitioning; **Consistent Hashing Ring**; **Virtual Nodes (vnodes)** for even load & fast rebalancing; coordinator routing (`O(log V)` lookup) & hot-key mitigation. |
| **21–30 min** | **5. Deep Dive #2: Replication, Quorum & Failures** | **Tunable Quorum (`W + R > N`)**; Strict vs Sloppy Quorum; **Vector Clocks** vs LWW; **Gossip** failure detection; **Hinted Handoff**, **Read Repair**, and **Merkle Tree** anti-entropy; **LSM-Tree** local storage (WAL + MemTable + SSTable + Bloom filter). |
| **30–40 min** | **6. LLD (Low-Level Design)** | Class diagram, `ConsistentHashRing`, `QuorumCoordinator`, `VectorClock`, `StorageEngine` (WAL + MemTable), `HintedHandoffStore`, `MerkleTree`, Strategy/Repository/Observer patterns, thread safety. |
| **40–45 min** | **7. Ops, Edge Cases & Follow-ups** | Multi-DC replication, tombstones & zombie resurrection, split-brain, compaction I/O spikes, observability, and rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **`put(key, value, context)`:** Store or update an opaque value (string/bytes) associated with `key`, returning updated causal `context` (version metadata).
2. **`get(key)`:** Retrieve value(s) for `key` along with `context` (if concurrent conflicting writes occurred, return siblings or resolved value per policy).
3. **`delete(key, context)`:** Logically delete `key` using a **tombstone** marker (essential in distributed stores so stale replicas don't resurrect deleted keys).
4. **Tunable Consistency:** Allow callers (or keyspaces) to trade latency vs consistency by configuring replication factor `N`, write quorum `W`, and read quorum `R`.

### Non-Functional Requirements (NFR)
1. **High Availability & Partition Tolerance (AP by default, tunable to CP-like reads):** System must accept reads and writes even during single-node or rack failures (CAP / **PACELC**: during partition $\rightarrow$ Availability; else $\rightarrow$ tunable Latency vs Consistency).
2. **Low Latency:** `p99 < 10–15 ms` for single-key `get` and `put` within a region.
3. **Horizontal Scalability:** Linearly scale storage and throughput by adding commodity nodes with minimal data movement.
4. **Durability:** Once a `put` is acknowledged (`W` replicas ACK), data survives node crashes and power loss (via **WAL** + replication).
5. **Key/Value Constraints:** Keys $\le 256\text{ B}$, Values $\le 100\text{ KB}$–$1\text{ MB}$ (larger blobs belong in object storage like S3, storing only the URL/pointer in the KV store).

> **Interview Tip — Ask 3 crisp clarifying questions, then lock defaults:**
> *"1) What is the max value size—small configs/session state (< 100 KB) rather than multi-MB blobs? 2) Do we prioritize always-writable availability with tunable consistency (Dynamo/Cassandra model) over strict linearizable transactions (Spanner/etcd)? 3) Is this single-region with multi-AZ replication, or multi-region?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

State assumptions clearly so the interviewer can adjust numbers if desired.

### Traffic & Bandwidth
- **Throughput:** **100,000 QPS** average (**300,000 QPS** peak), **80% reads / 20% writes** (240k reads/s, 60k writes/s).
- **Average payload:** Key = `64 B`, Value = `1 KB` (with metadata $\approx 1.1\text{ KB}$).
- **Client-facing Bandwidth:**
  $$300{,}000 \times 1.1\text{ KB} \approx \mathbf{330\text{ MB/s}}\text{ (~2.6 Gbps)}$$
- **Internal Replication Fan-out ($N = 3$):**
  - Writes hit $W$ or $N$ replicas asynchronously/parallel: $60{,}000 \times 3 \times 1.1\text{ KB} \approx 198\text{ MB/s}$ internal write traffic.

### Storage & Cluster Sizing
- Suppose we store **50 billion keys** (or **50 TB** of unique logical data):
  $$\text{Logical Data} = 50 \times 10^9 \times 1.1\text{ KB} \approx \mathbf{55\text{ TB}}$$
- With **Replication Factor $N = 3$** and **30% compaction/OS headroom**:
  $$\text{Total Raw Disk} = 55\text{ TB} \times 3 \times 1.3 \approx \mathbf{215\text{ TB}}$$
- **Node Sizing:** Using commodity NVMe nodes with **4 TB SSD** + **64 GB RAM** each:
  - Storage bound: $215\text{ TB} / 4\text{ TB} \approx \mathbf{54\text{ nodes}}$ (round to **60 nodes** across 3 Availability Zones = **20 nodes/AZ**).
  - Per-node load at peak: $300{,}000 \times (\text{avg } 2.5\text{ replica ops}) / 60 \approx \mathbf{12{,}500\text{ ops/sec/node}}$ — easily handled by NVMe + LSM-Tree!
  - RAM per node: MemTable (`4 GB`) + Bloom filters (`~1–2 GB` for 1B local keys at 10 bits/key) + OS page cache (`48+ GB`) for hot SSTable blocks.

---

## 3. API Design & Architecture Choice (09–13 min)

### Public Client & Internal Node APIs

```text
// Client <-> Coordinator API
GetResponse    get(key: bytes, consistency: ConsistencyLevel)
PutResponse    put(key: bytes, value: bytes, context: VectorClock?, consistency: ConsistencyLevel)
DeleteResponse delete(key: bytes, context: VectorClock?, consistency: ConsistencyLevel)

// Coordinator <-> Storage Replica Internal RPC (gRPC)
ReplicaReadResponse  internalGet(key: bytes)
ReplicaWriteResponse internalPut(key: bytes, value: bytes, vclock: VectorClock, isTombstone: bool)
```

> **Why pass `context` (`VectorClock`) on `put` and `delete`?**
> The client reads `context` during `get(key)` and sends it back on `put(key, new_val, context)`. This lets the storage engine distinguish a **causal overwrite** (descendant clock $\rightarrow$ overwrite cleanly) from **concurrent writes** (incomparable clocks $\rightarrow$ detect conflict!).

### Leaderless (Dynamo/Cassandra) vs. Leader-Based (Raft/etcd/Redis Cluster)

| Dimension | **Leaderless Quorum (Dynamo / Cassandra)** | **Single-Leader per Shard (Raft / Paxos)** |
| :--- | :--- | :--- |
| **Write Path** | Any node acts as **Coordinator**, fans out to `N` replicas, waits for `W` ACKs. | Clients must route writes to the **Shard Leader**; leader commits to majority (`N/2 + 1`). |
| **Availability** | **Ultra-high:** Survives leader crashes with **zero failover pause**; supports sloppy quorum. | **Failover pause** (hundreds of ms to seconds) during Raft leader election. |
| **Consistency** | **Tunable** (`W + R > N` for strong overlap; `W=1, R=1` for lowest latency). | **Strong / Linearizable** by default. |
| **Conflicts** | Possible under concurrent writes $\rightarrow$ needs **Vector Clocks** or **LWW**. | Serialized by leader log $\rightarrow$ no sibling conflicts. |
| **Interview Choice** | **Primary design here** (classic Amazon Dynamo / Cassandra architecture, directly showcases partitioning, replication & quorum). | Mention as better fit for metadata/locks/coordination (`etcd`, `Chubby`). |

---

## 4. High-Level Architecture & Deep Dive #1: Partitioning (13–21 min)

### High-Level Architecture Diagram

```mermaid
flowchart LR
    Client(["Client / SDK"]) --> LB["L4 Load Balancer / Smart Client"]
    LB --> Coord["Any Storage Node\n(Acts as Request Coordinator)"]

    subgraph Ring ["Consistent Hash Ring (N=3 Replicas across 3 AZs)"]
        Coord -->|"1. Hash(key) -> Ring Lookup\nPick N distinct physical nodes"| N1[("Node A (AZ-1)\nWAL + MemTable + SSTables")]
        Coord -->|"Parallel RPC\nWait for W or R ACKs"| N2[("Node B (AZ-2)\nWAL + MemTable + SSTables")]
        Coord -->|"Async Read Repair /\nHinted Handoff if down"| N3[("Node C (AZ-3)\nWAL + MemTable + SSTables")]
    end

    N1 <-.->|"Gossip (Heartbeats + Ring State)\n+ Merkle Tree Anti-Entropy"| N2
    N2 <-.->|"Gossip + Anti-Entropy"| N3
    N1 <-.->|"Gossip + Anti-Entropy"| N3
```

### Why Hash Partitioning + Consistent Hashing?

1. **Naive `hash(key) % K` fails at scale:** Adding or removing 1 node changes `K`, forcing **~$(K-1)/K$ (~98%) of keys** to reshuffle across the cluster—causing a catastrophic migration storm.
2. **Range Partitioning (`[A-F]`, `[G-M]`):** Supports range scans, **but** suffers from temporal hot spots (e.g., timestamp keys all hit the last shard) and requires a centralized split/merge coordinator.
3. **Consistent Hashing Ring (`0` to $2^{32}-1$ or $2^{64}-1$):**
   - Hash both **nodes** and **keys** onto the same circular ring using a fast uniform hash (`MurmurHash3` / `xxHash` / `SHA-256` truncated).
   - Walk **clockwise** from `hash(key)` to find the **first node** (Primary/Coordinator preference #1), and continue clockwise for the next $N - 1$ **distinct physical nodes** (ideally in distinct **Availability Zones** / racks for fault isolation!).
   - **Minimal Movement:** Adding/removing 1 node among $K$ nodes moves only **$1/K$** of keys (only the predecessor's slice).

### Why Virtual Nodes (Vnodes) Are Mandatory

Without virtual nodes, 60 physical nodes on a $2^{64}$ ring produce wildly uneven shard sizes (up to 3–5x skew!) and slow recovery when a node dies (all its load dumps onto 1 neighbor).

With **Vnodes** (e.g., **128–256 virtual tokens per physical node**):
1. **Uniform Data Distribution:** Variance drops to $< 5\%$ across nodes.
2. **Parallel Rebuilding:** When Node X dies, its 256 vnode ranges are scattered across the entire ring, so **dozens of peers stream recovery data in parallel** instead of overloading one neighbor.
3. **Heterogeneous Hardware:** A beefier node with 2x disk/CPU simply gets 2x as many vnodes (e.g., 512 vs 256).

### Partitioning Edge Cases to Mention
- **Preference List Deduplication:** When walking clockwise on a vnode ring to pick $N=3$ replicas, you may hit two vnodes owned by the **same physical machine** (or same AZ). **Skip** vnodes belonging to an already-selected physical node / AZ until you have $N$ independent failure domains.
- **Hot Keys (Celebrity Key):** Even with uniform hashing, one key (e.g., `config:homepage`) can receive 100k reads/sec.
  - *Mitigations:* (a) Coordinator/Client **L1 read-through cache** with short TTL for hot reads; (b) **Key Salting** (`key#0..key#9`) for write-heavy counters; (c) Adaptive request coalescing (**singleflight**) at the coordinator.

---

## 5. Deep Dive #2: Replication, Quorum, Conflicts & Storage (21–30 min)

### 1. Tunable Quorum Math (`N, W, R`)

Let:
- **`N`** = Replication Factor (number of nodes storing each key, typically `3`).
- **`W`** = Write Quorum (number of replica ACKs required before returning `OK` to client).
- **`R`** = Read Quorum (number of replicas queried on `get` before returning to client).

$$\textbf{Strong Overlap Rule: } W + R > N$$

By the **Pigeonhole Principle**, if $W + R > N$, the write set and read set **must intersect on at least 1 replica**, guaranteeing that the read sees at least one copy of the latest acknowledged write!

| Configuration ($N=3$) | Latency | Fault Tolerance | Consistency Guarantee | Use Case |
| :--- | :--- | :--- | :--- | :--- |
| **`W = 2, R = 2` (Balanced Quorum)** | Fast (ignores slowest 1 node!) | Survives **1 node down** for both R & W | Strong overlap ($2+2 > 3$) | **Default production setting** |
| **`W = 3, R = 1` (Read-Heavy)** | Ultra-fast reads; slow writes | **0 node failures** tolerated on write! | Strong overlap ($3+1 > 3$) | Rare; too brittle for writes |
| **`W = 1, R = 3` (Write-Heavy)** | Ultra-fast writes; slow reads | Survives 2 down on write; **0 on read** | Strong overlap ($1+3 > 3$) | Append/telemetry ingestion |
| **`W = 1, R = 1` (Eventual)** | Lowest latency | Survives **2 nodes down** | Stale reads possible ($1+1 \le 3$) | Caches, non-critical counters |

> **Critical Interview Nuance — Does `W + R > N` Guarantee Linearizability?**
> **No!** Two subtle edge cases violate strict linearizability:
> 1. **Partial / Failed Writes:** A write hits only 1 replica before timing out and returning `500` to the client, yet that 1 replica wasn't rolled back—subsequent `R=2` reads may see the "failed" write (dirty read).
> 2. **Concurrent Writes + Read-During-Write:** If Replica 1 gets `v2` and Replica 2 still has `v1`, Client A reading `(R1, R2)` sees `v2` (and triggers read repair), while Client B reading `(R2, R3)` sees `v1`—violating strict monotonic read unless read repair completes before returning or single-leader/Paxos is used.

---

### 2. Data Versioning & Conflict Resolution

When `W < N` or during a network partition, two clients can concurrently update the same key on different replicas. How do we resolve conflicts?

#### Option A: Last-Write-Wins (LWW) using Wall-Clock Timestamps (Cassandra default)
- Attach a timestamp `ts` to each write; highest `ts` wins.
- **Pros:** Simple, zero sibling bloat, $O(1)$ metadata.
- **Cons (Must call out!):** Relies on physical clocks (NTP). Clock skew of even `50 ms` can silently **drop newer writes** without any warning!

#### Option B: Vector Clocks (Amazon Dynamo approach — Causality Tracking)
- A Vector Clock is a list of `(node_id, counter)` pairs: e.g., `[(A, 2), (B, 1)]`.
- **Rules:**
  1. When Coordinator $C_i$ handles a `put(key, val, ctx)`, it increments $C_i$'s counter in `ctx` and attaches the new clock to the value.
  2. **Causal Dominance (Ancestor vs Descendant):** Clock $V_1 \le V_2$ iff for every node $n$, $V_1[n] \le V_2[n]$. The descendant **cleanly overwrites** the ancestor.
  3. **Conflict (Concurrent Writes):** Neither $V_1 \le V_2$ nor $V_2 \le V_1$ (e.g., `[(A, 2), (B, 1)]` vs `[(A, 1), (B, 2)]`).
     - Both versions are kept as **siblings** and returned on the next `get(key)`.
     - The client merges siblings (e.g., union of shopping cart items) and writes back with the **merged vector clock** `[(A, 2), (B, 2)]`!
- **Clock Bloat Mitigation:** Cap vector clock size (e.g., max 10 entries) and prune the oldest-timestamped entry if exceeded (rare in practice since coordinators are bounded to the $N$ preference-list nodes).

---

### 3. Handling Temporary & Permanent Failures

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant Coord as Coordinator
    participant N1 as Node 1 (Healthy)
    participant N2 as Node 2 (Down!)
    participant N3 as Node 3 (Healthy, Stale v1)

    Note over Coord,N3: Write Path with Hinted Handoff (N=3, W=2)
    C->>Coord: PUT(k, v2)
    Coord->>N1: Write(k, v2)
    Coord->>N2: Write(k, v2) [Timeout / Unreachable]
    Coord->>N3: Write(k, v2) [Fallback / Sloppy or Hint on N1]
    N1-->>Coord: ACK
    N1->>N1: Store Hint {target: N2, key: k, val: v2}
    N3-->>Coord: ACK (if sloppy quorum)
    Coord-->>C: 200 OK (W=2 met)
    Note over N1,N2: Later, Gossip says N2 is UP -> N1 replays Hint to N2

    Note over Coord,N3: Read Path with Read Repair (R=2 or async N=3)
    C->>Coord: GET(k)
    Coord->>N1: Read(k) -> (v2, vc2)
    Coord->>N3: Read(k) -> (v1, vc1) [Stale]
    Coord-->>C: Return (v2, vc2)
    Coord--)N3: Async Read Repair: Put(k, v2, vc2)
```

1. **Failure Detection (Gossip Protocol):**
   - No central ZooKeeper bottleneck for 1,000+ nodes!
   - Every `1 second`, each node picks 1–3 random peers and exchanges `(node_id, heartbeat_counter, generation_ts)` state.
   - Failure status propagates cluster-wide in $O(\log K)$ rounds. Use **Phi Accrual Failure Detector** (outputs a suspicion probability $\Phi$ rather than a brittle fixed timeout) to handle transient GC pauses gracefully.

2. **Temporary Failures $\rightarrow$ Sloppy Quorum & Hinted Handoff:**
   - **Strict Quorum:** Must get `W` ACKs from the exact $N$ primary preference-list nodes; otherwise fail the write (preserves consistency, reduces availability during multi-node outages).
   - **Sloppy Quorum (High Availability):** If Node 2 of the preference list is unreachable, write to the next healthy node outside the top-$N$ (e.g., Node 4) with a **Hint** header (`intended_for = Node 2`). When Gossip detects Node 2 is back online, Node 4 replays the hint and deletes it locally.
   - *Safeguard:* Put a **TTL / max hint disk cap** (e.g., 3 hours) so dead nodes don't exhaust disk on healthy peers.

3. **Inconsistency Repair on Read $\rightarrow$ Read Repair:**
   - When Coordinator queries `R` (or all `N` asynchronously) replicas and detects a stale version (`vc1 < vc2`), it returns the latest `v2` to the client and fires an **async `internalPut(v2)`** to bring stale replicas up to date.
   - Works great for **hot keys**, but cold keys never get read!

4. **Permanent / Cold-Key Sync $\rightarrow$ Anti-Entropy with Merkle Trees:**
   - A **Merkle Tree** is a binary hash tree over a key-range (one tree per vnode range): leaves are `hash(key + value + vclock)`, internal nodes are `hash(left_child || right_child)`.
   - Two replicas exchange **root hashes** first:
     - If roots match $\rightarrow$ **0 bytes transferred**, ranges are 100% identical!
     - If roots differ $\rightarrow$ traverse down only the mismatched branches in $O(\log M)$ round trips to pinpoint and sync *only* the divergent keys.

---

### 4. Local Storage Engine: Why LSM-Tree Beats B-Tree Here

A distributed KV node handles heavy random writes (`put`s).
- **B-Tree (e.g., InnoDB):** Updates pages in place $\rightarrow$ random disk I/O + write amplification + page splits.
- **LSM-Tree (Log-Structured Merge-Tree — RocksDB / Cassandra / LevelDB):**
  1. **Write Path (100% Sequential!):**
     - Append `(key, value, vclock, tombstone)` to an on-disk **Write-Ahead Log (WAL)** with `fsync` (for crash durability).
     - Insert into an in-memory **MemTable** (SkipList / Red-Black Tree sorted by key).
     - Once MemTable hits threshold (e.g., `64 MB`), freeze it as Immutable MemTable and flush sequentially to disk as an immutable **SSTable** (Sorted String Table) + sparse index.
  2. **Read Path:**
     - Check active MemTable $\rightarrow$ Immutable MemTables $\rightarrow$ SSTables (newest to oldest).
     - **Bloom Filter** per SSTable tells us in $O(1)$ RAM lookup *"definitely not in this SSTable"* (eliminates ~99% of unnecessary disk seeks for missing keys!).
  3. **Compaction (Background):**
     - Periodically merge SSTables, keeping only the latest version of each key and purging expired **tombstones** (only after `gc_grace_seconds`, e.g., 10 days, so offline nodes don't resurrect old keys!).

---

## 6. Low-Level Design (LLD) (30–40 min)

### Core Class Diagram

```mermaid
classDiagram
    class KVCoordinator {
        -ConsistentHashRing ring
        -ClusterTransport transport
        -HintStore hintStore
        -int replicationFactorN
        +get(key String, r int) GetResult
        +put(key String, value String, ctx VectorClock, w int, sloppy bool) PutResult
        +delete(key String, ctx VectorClock, w int) PutResult
    }

    class ConsistentHashRing {
        -int virtualNodesPerNode
        -List~int~ sortedHashes
        -Map~int, String~ ring
        +addNode(nodeId String)
        +removeNode(nodeId String)
        +getPreferenceList(key String, n int, healthCheck) List~String~
    }

    class VectorClock {
        -Map~String, int~ entries
        +increment(nodeId String) VectorClock
        +merge(other VectorClock) VectorClock
        +compare(other VectorClock) ClockOrder
    }

    class StorageNode {
        -String nodeId
        -StorageEngine engine
        -GossipHealth health
        +localGet(key String) List~VersionedValue~
        +localPut(key String, val VersionedValue)
        +computeMerkleRoot(keys) String
    }

    class StorageEngine {
        <<interface>>
        +get(key String) List~VersionedValue~
        +put(key String, val VersionedValue)
        +scanAll() Map~String, List~VersionedValue~~
    }

    class LSMStyleStorageEngine {
        -WAL wal
        -Map~String, List~VersionedValue~~ memTable
        -List~SSTable~ sstables
        -StripedLock locks
        +get(key String)
        +put(key String, val VersionedValue)
        +flushAndCompact()
    }

    class HintStore {
        +recordHint(targetNode String, key String, val VersionedValue)
        +deliverHints(targetNode String, sender) int
    }

    class MerkleTree {
        -MerkleNode root
        +build(items Map) MerkleTree
        +diffKeys(other MerkleTree) List~String~
    }

    KVCoordinator --> ConsistentHashRing
    KVCoordinator --> HintStore
    KVCoordinator --> StorageNode : RPCs via Transport
    StorageNode --> StorageEngine
    LSMStyleStorageEngine ..|> StorageEngine
    LSMStyleStorageEngine --> VectorClock
    StorageNode --> MerkleTree
```

### Design Patterns to Highlight in the Interview
1. **Strategy / Repository Pattern (`StorageEngine`):** Decouples replication/quorum coordination from local persistence (`LSMStyleStorageEngine` vs `InMemoryEngine` for deterministic unit tests).
2. **Value Object / Immutable Causality (`VectorClock`, `VersionedValue`):** Immutable objects prevent accidental shared-state mutation across concurrent coordinator threads; `compare()` cleanly encapsulates `BEFORE`, `AFTER`, `EQUAL`, and `CONCURRENT`.
3. **Coordinator / Scatter-Gather Facade (`KVCoordinator`):** Encapsulates ring lookup, parallel replica scatter-gather (`ThreadPoolExecutor`), quorum counting, async Read Repair, and Hinted Handoff behind simple `get()`/`put()`/`delete()` methods.
4. **Decorator / Anti-Entropy Helper (`MerkleTree`):** Compares key ranges hierarchically without shipping entire datasets over the network.

### Concurrency & Thread-Safety Details
1. **Ring Updates vs Hot-Path Reads:** Use `ReadWriteLock` (or copy-on-write immutable ring snapshot swap) so thousands of concurrent `get`/`put` ring lookups never contend while rare membership changes take a write lock or swap atomically.
2. **Storage Engine Locking:** Use **per-key Striped Locks** (`locks[hash(key) % 64]`) when checking causal dominance (`VectorClock.compare`) and writing to `WAL` + `MemTable`, so unrelated keys scale concurrently across CPU cores.
3. **Coordinator Scatter-Gather:** Issue replica RPCs **in parallel** using a bounded thread pool + timeouts (`50 ms` RPC timeout) and return as soon as `W` or `R` futures succeed (tail-latency hedging!).

> **Reference Implementation:** See [distributed_key_value_store_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/distributed_key_value_store_lld.py) for a runnable Python reference implementing the Consistent Hash Ring (with vnodes & AZ/node deduplication), Vector Clocks (sibling detection & merge), WAL + MemTable + SSTable compaction Storage Engine, Quorum Coordinator (`N, R, W`), Sloppy Quorum + Hinted Handoff, Read Repair, Merkle Tree diffing, and concurrency tests.

---

## 7. Reliability, Edge Cases & Wrap-up (40–45 min)

### 1. Tombstones & Zombie Resurrection
- **Bug:** If Node C is down when `delete(k)` happens with `W=2`, Node A and B store a tombstone. If Node A and B compact and purge the tombstone immediately, and Node C later comes back online with the old value `v1`, anti-entropy will think `v1` is *new* data and **resurrect the deleted key**!
- **Fix:** Never purge tombstones until `gc_grace_period` (e.g., 10 days) has elapsed *and* anti-entropy / node replacement guarantees stale nodes are repaired or wiped before rejoining.

### 2. Multi-Region (Active-Active) Deployment
- **Cross-Region RTT (`50–150 ms`):** Running synchronous `LOCAL_QUORUM` vs `EACH_QUORUM` vs `GLOBAL_QUORUM`:
  - **`LOCAL_QUORUM`:** Wait for quorum inside the user's nearest region (`< 10 ms`), then **replicate asynchronously** across WAN to remote regions (via Kafka/replicator queue).
  - **`EACH_QUORUM`:** Require quorum in *every* region before ACKing (high latency, lower availability during WAN partition; use only for strict multi-region invariants).

### 3. Key Observability Metrics & Alerts
- **Tail Latency:** Coordinator `get` / `put` `p50`, `p95`, `p99` (watch for GC pauses or compaction I/O stalls).
- **Quorum Health:** `quorum_timeout_rate`, `sloppy_quorum_fallback_count`, `hinted_handoff_backlog_bytes`.
- **Consistency & Storage:** `read_repair_triggered_rate`, `sibling_conflict_rate`, `sstables_per_read` (if rising, compaction is falling behind!), `tombstone_scan_ratio`.

---

## 8. Rapid-Fire Tricky Follow-ups (Interview Knockouts!)

1. **Q: "Why not set `W = N, R = 1` for ultra-fast reads?"**
   - *A:* Because **one** slow or rebooting node blocks *every* write in that key range—availability drops to $p^N$ instead of tolerating failures! `W = 2, R = 2` (for $N = 3$) achieves strong overlap *and* survives 1 node failure on both reads and writes.
2. **Q: "How do you prevent a brand-new or recovered node from serving stale/empty reads before it has finished streaming data?"**
   - *A:* **Bootstrapping state!** A joining node enters `JOINING` state in Gossip: it receives writes for its new vnode ranges *while* streaming historical SSTables from existing owners, and only becomes eligible to serve `GET` traffic (`NORMAL` state) once streaming finishes.
3. **Q: "What happens if a coordinator sends writes to 3 nodes, 1 succeeds (`< W=2`), and 2 time out—so the client gets an error?"**
   - *A:* That's a **partial write**. Leaderless stores do **not** run distributed 2PC rollback on writes—the 1 surviving replica retains the value, and a later read might observe it via Read Repair. If atomic all-or-nothing writes are mandatory, you must use **Paxos/Raft** (single-leader consensus per shard) or lightweight transactions (LWT/CAS).
4. **Q: "How do you handle a massive hot key that hits 100k QPS on a single shard?"**
   - *A:* Consistent hashing spreads *different* keys evenly, not *one* key. Mitigate hot keys via: (1) **Read-through L1 cache** + **singleflight request coalescing** at the coordinator; (2) **Write-sharding / key salting** (`key#0..key#K`) for aggregatable counters; (3) Per-tenant rate limiting so noisy neighbors don't starve healthy keys on the same node.
5. **Q: "Why do Read Repair and Merkle Trees both exist—isn't one enough?"**
   - *A:* **Read Repair** fixes divergent replicas lazily on read, so it only repairs **hot/actively read** keys. **Merkle Tree anti-entropy** runs in the background to detect and repair **cold** keys that haven't been read in weeks, preventing silent bit-rot or missed hinted handoffs.
