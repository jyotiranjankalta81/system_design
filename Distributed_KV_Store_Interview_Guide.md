# Distributed Key-Value Store — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Distributed Key-Value Store** (Dynamo / Cassandra style: Partitioning, Replication, Tunable Quorum) from scratch—covering **HLD**, **deep distributed systems math & edge cases**, and **clean LLD**—without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & CAP Framing** | Functional (`get`, `put`, `delete`), Non-functional (high availability, low p99 latency, horizontal scale, tunable consistency), **PACELC / CAP** trade-off. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | Read/Write QPS, total dataset size (e.g., 100 TB), node count, RAM for MemTable/Bloom filters/cache, network bandwidth. |
| **09–12 min** | **3. API Design & Data Model** | `get(key) -> (values, context)`, `put(key, context, value)`, `delete(key, context)` (tombstones); why `context` (version vector) is passed back. |
| **12–18 min** | **4. HLD & Request Flow** | Leaderless P2P ring vs Leader-Follower; **Coordinator** routing; write/read paths across $N$ replicas. |
| **18–25 min** | **5. Deep Dive #1: Partitioning** | Why `hash(key) % M` breaks; **Consistent Hashing Ring** + **Virtual Nodes (vnodes)** + rack/AZ-aware replica placement. |
| **25–34 min** | **6. Deep Dive #2: Replication & Quorum** | **$N, W, R$ Quorum** ($W + R > N$), **Sloppy Quorum & Hinted Handoff**, **Read Repair**, **Merkle Trees** (anti-entropy), **Vector Clocks vs. LWW**. |
| **34–38 min** | **7. Deep Dive #3: Storage Engine & Gossip** | **LSM-Tree** (WAL + MemTable + SSTable + Bloom Filters + Compaction) vs B+Tree; **Gossip + Phi Accrual** failure detection; Tombstones. |
| **38–43 min** | **8. LLD (Low-Level Design)** | Class diagram, **ConsistentHashRing**, **Coordinator**, **StorageEngine**, **VectorClock / ConflictResolver**, striped locking & thread safety. |
| **43–45 min** | **9. Edge Cases & Rapid-Fire Q&A** | Hot keys, coordinator crash mid-write, tombstone compaction, Dynamo/Cassandra (AP) vs etcd/Spanner (CP) comparison. |

---

## 1. Requirements & CAP/PACELC Framing (00–05 min)

### Functional Requirements (FR)
1. **`put(key, context, value)`:** Insert or update an opaque value (e.g., $\le 1\text{ MB}$) associated with a string `key`.
2. **`get(key)`:** Retrieve the value(s) and causal `context` for a `key`. (Returns multiple sibling values only if concurrent conflicting writes occurred and Vector Clocks are enabled.)
3. **`delete(key, context)`:** Logically remove a `key` (via tombstones, preventing stale replicas from resurrecting deleted keys).
4. **Tunable Consistency:** Allow callers or keyspaces to choose strong overlap ($W + R > N$) or fast eventual consistency ($W = 1, R = 1$).

### Non-Functional Requirements (NFR)
1. **Always-Writable / High Availability (AP-leaning, tunable):** Writes should succeed even during node failures or network partitions (Sloppy Quorum + Hinted Handoff).
2. **Low Latency:** `p99 < 10 ms` for single-key reads and writes within a region.
3. **Linear Horizontal Scalability:** Add or remove nodes with minimal data movement ($O(K/M)$ keys moved, not $O(K)$) and zero downtime.
4. **Durability & Fault Tolerance:** Survive machine, rack, or AZ failures via $N$-way replication ($N = 3$) and durable Write-Ahead Logs (WAL).

### CAP & PACELC Positioning (Say This Early!)
- By **CAP Theorem**, during a network partition (**P**), we must choose between **Consistency (C)** and **Availability (A)**.
- By **PACELC**:
  - **If Partition (P):** Choose **Availability (A)** (Dynamo / Cassandra model) — never block writes if at least one node can accept a hint, *or* let the client configure **Strict Quorum** if consistency matters more.
  - **Else (Normal Operation, E):** Trade off **Latency (L)** vs **Consistency (C)** per request via tunable $(N, W, R)$!

> **Interview Tip — Ask 3 crisp clarifying questions, then lock defaults:**
> *"1) What is the typical key/value size (e.g., < 10 KB metadata/session objects, not multi-GB blobs)? 2) Do we optimize for 'always writable' AP availability with tunable quorums (Dynamo/Cassandra), or strict linearizable CP consensus (etcd/Raft)? 3) Are reads/writes single-key only, or do we need multi-key ACID transactions / range scans?"*
> *(Lock defaults: single-key KV, values < 100 KB, AP-first with tunable quorum, ~100k–500k QPS.)*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

State simple round numbers so you can size the cluster in 90 seconds:

### Traffic (QPS)
- Assume **100,000 Peak QPS** (e.g., **70,000 reads/s**, **30,000 writes/s** — or 50/50 split; both are easy).
- With replication factor $N = 3$, each write fans out to $3$ replica writes internally:
  - Internal write load $\approx 30{,}000 \times 3 = 90{,}000$ replica writes/sec.
  - If $R = 2$ (plus background read-repair / digest checks), read fan-out is $2\text{–}3\times$.

### Storage Capacity
- Suppose **10 Billion keys**, average entry size = **1 KB** (key `50 B` + value `900 B` + metadata/vector clock `50 B`).
  $$\text{Raw Data} = 10^{10} \times 1\text{ KB} = \mathbf{10\text{ TB}}$$
- With replication factor **$N = 3$** and ~30% compaction/overhead headroom:
  $$\text{Total Cluster Storage} = 10\text{ TB} \times 3 \times 1.3 \approx \mathbf{39\text{ TB}} \approx \mathbf{40\text{ TB}}$$

### Node Count & Memory Sizing
- Suppose each storage node has **2 TB NVMe SSD** (usable ~1.5 TB) and **64 GB RAM**, capable of ~15,000–20,000 local ops/sec:
  - **By Storage:** $40\text{ TB} / 1.5\text{ TB} \approx \mathbf{27\text{ nodes}}$ (round to **30 nodes** across 3 AZs: 10 nodes/AZ).
  - **By Throughput:** $160\text{k–250k}$ internal ops/sec $\div$ 30 nodes $\approx \mathbf{6\text{k–8k ops/sec/node}}$ — comfortably under 50% capacity!
- **RAM per Node (64 GB):**
  - MemTable (write buffer): ~2–4 GB.
  - Bloom Filters + SSTable Index: ~4–8 GB (at ~10 bits/key for 1B local keys/replicas $\approx 1.2\text{ GB}$).
  - OS Page Cache / Hot Key Cache: remaining ~50 GB.

---

## 3. API Design & Causal Context (09–12 min)

### Core Client / Coordinator API
```text
get(key: string) -> GetResponse {
    values: List<VersionedValue>,  // 1 value normally; >1 only on concurrent conflicts
    context: OpaqueContext         // Serialized Vector Clock (causal metadata)
}

put(key: string, value: bytes, context: Optional<OpaqueContext>) -> PutResponse {
    status: OK | ERROR,
    new_context: OpaqueContext
}

delete(key: string, context: Optional<OpaqueContext>) -> DeleteResponse {
    status: OK | ERROR
}
```

### Why Does `put()` Take `context`?
- If a client reads `k` (`context = [A:1]`), modifies the value, and writes back with `context = [A:1]`, the coordinator knows this write **causally succeeds** `[A:1]` $\rightarrow$ safely overwrites it (`[A:2]`).
- If two clients both read `[A:1]` concurrently and write different values with `context = [A:1]`, neither vector clock dominates the other $\rightarrow$ the store preserves **both siblings** so no update is silently lost!

### Deletes Use Tombstones (Never Immediate Erase!)
- Deleting a key writes a special **Tombstone** marker `(key, TOMBSTONE, version/timestamp)` rather than erasing it immediately.
- **Why?** If Node 3 was offline during `delete(k)`, erasing `k` on Nodes 1 & 2 means when Node 3 rejoins, anti-entropy / read-repair would think Node 3 simply has a valid key that Nodes 1 & 2 are missing — **resurrecting deleted data ("zombie keys")**!
- Tombstones stay for a grace period (e.g., Cassandra `gc_grace_seconds = 10 days`) before compaction purges them permanently.

---

## 4. High-Level Architecture & Request Flow (12–18 min)

### Why Leaderless Peer-to-Peer (Dynamo/Cassandra) vs. Single-Leader?
| Model | Pros | Cons | Best For |
| :--- | :--- | :--- | :--- |
| **Single-Leader (Primary-Replica)** | No write conflicts; simple linearizable reads from primary | Primary is a write bottleneck & failover takes seconds (unavailable during election) | Strong CP metadata stores (Redis Cluster, etcd/Raft shards) |
| **Leaderless P2P (Dynamo / Cassandra)** | **No SPOF**; any node can coordinate writes; survives AZ failure with zero failover pause | Must handle concurrent conflicts, read repair, anti-entropy | **High-availability, write-heavy KV stores** (our P1 focus!) |

### High-Level Architecture Diagram

```mermaid
flowchart LR
    C["Client / SDK"] -->|"1. get / put(key)"| LB["Load Balancer / Smart Client"]
    LB -->|"2. Route to any node"| COORD["Coordinator Node (Node B)"]

    subgraph RING["Consistent Hash Ring (N = 3 Replicas, 3 AZs)"]
        direction TB
        N1["Node A (AZ-1) - Primary Replica"]
        N2["Node B (AZ-2) - Replica 2"]
        N3["Node C (AZ-3) - Replica 3"]
        N4["Node D (AZ-1) - Hinted Fallback"]
    end

    COORD -->|"3a. Async Write / Read (W or R)"| N1
    COORD -->|"3b. Local Write / Read"| N2
    COORD -->|"3c. Async Write / Read"| N3
    COORD -.->|"3d. Sloppy Quorum if N3 down"| N4

    subgraph ENGINE["Local Node Storage Engine (LSM-Tree)"]
        WAL["1. Append WAL (Disk)"] --> MEM["2. MemTable (RAM SkipList)"]
        MEM -->|"Flush"| SST["3. Immutable SSTables + Bloom Filter (SSD)"]
    end

    N1 --- ENGINE
    N1 <-->|"Gossip + Merkle Tree Anti-Entropy"| N2
    N2 <-->|"Gossip + Merkle Tree Anti-Entropy"| N3
```

### Write Path (`put(key, context, value)`)
1. Client sends `put` to any node (which acts as the **Coordinator**) or directly to a replica via a topology-aware **Smart Client**.
2. Coordinator hashes `key` on the **Consistent Hash Ring** to find the **$N$ preference nodes** (across distinct physical hosts / AZs).
3. Coordinator increments the causal version (Vector Clock or timestamp) and sends write RPCs in parallel to all $N$ replicas.
4. Each replica appends to its **WAL** (durability) and inserts into its **MemTable** (RAM).
5. Once **$W$ replicas** acknowledge `OK`, the Coordinator returns `200 OK` to the client (remaining $N - W$ finish asynchronously).

### Read Path (`get(key)`)
1. Coordinator locates the $N$ replicas for `key`.
2. Coordinator sends read requests (or **1 full data read + $(R - 1)$ hash/digest reads** to save network bandwidth!) to the fastest $R$ replicas.
3. Once $R$ responses arrive:
   - If versions match $\rightarrow$ return immediately!
   - If versions diverge $\rightarrow$ reconcile (via Vector Clocks or LWW), return the winning/merged value to the client, and trigger **async Read Repair** to update stale replicas in the background.

---

## 5. Deep Dive #1: Partitioning (Consistent Hashing + Virtual Nodes) (18–25 min)

### Why `hash(key) % num_nodes` Fails at Scale
- If `num_nodes` changes from `10` to `11` (one node added or crashed), almost **every key** changes its modulo bucket $\rightarrow$ **~91% of all 10 TB** must be shuffled across the network, causing a massive thundering herd!

### Consistent Hashing Ring
1. Map both **Nodes** and **Keys** onto a circular hash space $[0, 2^{32} - 1]$ (or $2^{128}-1$ with MurmurHash3 / MD5).
2. To find the owner of `key`, compute `h = hash(key)` and walk **clockwise** until you hit the first node token $\ge h$ (wrap around to the smallest token if past the max).
3. **Impact of adding/removing 1 node:** Only keys between the new node and its predecessor move ($O(K / M)$ instead of $O(K)$)!

### Why Basic Consistent Hashing Isn't Enough $\rightarrow$ Virtual Nodes (Vnodes)
With only 1 token per physical server:
1. **Non-uniform load (Skew):** Random placement of 30 points on a circle can easily leave one node owning 3x more keyspace than another.
2. **Hotspots during failure:** If Node A dies, *all* of Node A's load dumps onto its single clockwise neighbor (Node B), potentially cascading the failure!
3. **Heterogeneous hardware:** A 4 TB machine gets the same slice as a 1 TB machine.

**Solution: Virtual Nodes (Vnodes)**
- Each physical node owns **$V$ tokens** (e.g., $V = 128$ or $256$ vnodes) scattered uniformly around the ring (proportional to machine capacity).
- **Benefits:**
  1. Key distribution variance drops to **< 5%**.
  2. When Node A dies, its 128 small token ranges are absorbed evenly across **many** surviving nodes!
  3. Rebalancing when adding a new node streams small parallel chunks from many nodes simultaneously.

### Rack / AZ-Aware Replica Selection (Crucial Detail!)
- Walk clockwise from `hash(key)` to pick $N = 3$ replicas.
- **Trap:** Two consecutive vnodes on the ring might belong to the **same physical server** or the **same Availability Zone (rack)**!
- **Fix:** Maintain a `seen_physical_nodes` (and `seen_azs`) set while walking clockwise. Skip any vnode whose physical host/AZ is already in the preference list until $N$ distinct physical hosts (ideally in $N$ distinct AZs) are chosen.

---

## 6. Deep Dive #2: Replication, Tunable Quorum & Conflict Resolution (25–34 min)

### 1. Tunable Quorum ($N, W, R$)
Let:
- **$N$** = Replication factor (total replicas storing a key, typically `3`)
- **$W$** = Write quorum (replicas that must ACK a write before returning success)
- **$R$** = Read quorum (replicas queried on a read before returning a result)

**The Golden Quorum Rule:**
$$W + R > N$$

- **Why it works:** By the Pigeonhole Principle, any subset of size $W$ and any subset of size $R$ from $N$ replicas **must overlap in at least $W + R - N \ge 1$ node**. That overlapping node holds the latest written version, so a read comparing $R$ responses sees the newest version!

**Common Configurations ($N = 3$):**
| Config | $W$ | $R$ | $W+R > N$? | Use Case |
| :--- | :---: | :---: | :---: | :--- |
| **Balanced Strong** | 2 | 2 | Yes ($4 > 3$) | General-purpose strong-ish reads & writes; tolerates 1 node down! |
| **Fast Reads** | 3 | 1 | Yes ($4 > 3$) | Read-heavy catalog; writes block if any of the 3 replicas is down |
| **Fast Writes** | 1 | 3 | Yes ($4 > 3$) | High-ingest logging/telemetry; reads require all 3 nodes healthy |
| **Eventual / Ultra-Fast** | 1 | 1 | **No ($2 \le 3$)** | Session/cache data where ultra-low latency beats stale reads |

> **Senior-Level Nuance (Interview Knockout!):**
> Does $W + R > N$ guarantee **strict linearizability**? **NO!** Three edge cases still break it:
> 1. **Concurrent writes** arriving in different orders at replicas (no total order).
> 2. **Partial write failure:** Write succeeds on 1 node (`< W`), returns error to client, *but isn't rolled back*! Subsequent reads might see the failed write.
> 3. **Sloppy Quorum:** Writes landed on fallback nodes outside the original $N$ preference list.

---

### 2. Sloppy Quorum & Hinted Handoff (Availability During Failures)
- **Strict Quorum problem:** If $N=3, W=2$ and 2 of the 3 replica nodes go down during a network partition, writes fail.
- **Sloppy Quorum:** If a primary replica (say Node C) is unreachable, the Coordinator walks further down the ring to the next healthy node (say Node D) and writes the data there with a **Hint** header: `target_node = Node C`.
- **Hinted Handoff:** Node D stores the hint in a separate local queue. Once Gossip reports Node C is back `ALIVE`, Node D replays the hinted writes to Node C and deletes the hints.
- *Trade-off:* Guarantees **writes almost never fail**, at the cost of temporarily violating $W + R > N$ (stale reads until handoff finishes).

---

### 3. Read Repair & Anti-Entropy (Merkle Trees)
Even with $W < N$ or hinted handoff, replicas drift over time. Two complementary mechanisms heal them:

1. **Read Repair (Opportunistic, Hot Keys):**
   - When Coordinator queries $R$ (or all $N$ via digests) replicas and detects Node C has an older version `v1` while Nodes A & B have `v2`, it returns `v2` to the client and **asynchronously pushes `v2` to Node C**.
   - *Limitation:* Cold keys that are never read never get repaired!

2. **Anti-Entropy with Merkle Trees (Background, Cold Keys):**
   - Periodically, nodes compare key ranges they share. Sending all keys over the network is $O(K)$ (terrible for 10 TB!).
   - **Merkle Tree:** A binary hash tree where leaves are hashes of individual key-values in a token range, and each parent is `hash(left_child || right_child)`.
   - **Comparison protocol:**
     1. Compare **Root Hashes**. If equal $\rightarrow$ **0 bytes transferred**, replicas are 100% in sync!
     2. If different $\rightarrow$ exchange children hashes, descend **only** along mismatched branches ($O(\log K)$ network messages) to pinpoint and sync exact diverged keys!

---

### 4. Conflict Resolution: LWW vs. Vector Clocks
When two clients concurrently update the same key, replicas end up with different versions. How do we resolve them?

1. **Last-Write-Wins (LWW) — Used by Cassandra:**
   - Every write carries a client/coordinator wall-clock timestamp (`ts`). Highest `ts` wins.
   - **Pros:** Simple, $O(1)$ storage, zero client complexity, no sibling explosion.
   - **Cons:** **Silent data loss** when clocks skew (NTP drift of even 10 ms can cause an older write with a slightly fast clock to overwrite a newer write!).

2. **Vector Clocks (Version Vectors) — Used by Amazon Dynamo / Riak:**
   - Each key stores a map of `(node_id -> logical_counter)`, e.g. `[(A, 2), (B, 1)]`.
   - **Causality Rules:**
     - `V1` **dominates / descends from** `V2` ($V_1 \ge V_2$) if for every node $i$, $V_1[i] \ge V_2[i]$ (and strictly greater for at least one). $\rightarrow$ Discard $V_2$, keep $V_1$!
     - Otherwise, $V_1$ and $V_2$ are **concurrent (conflict)**! $\rightarrow$ Keep **both** as siblings and return both to the client (e.g., Amazon shopping cart union merge) to resolve on the next `put(key, merged_context, merged_value)`.
   - **Bounding Size:** Cap vector length (e.g., max 10 entries) and prune the oldest-timestamp actor entry if exceeded.

---

## 7. Deep Dive #3: Local Storage Engine & Failure Detection (34–38 min)

### 1. Local Storage Engine: Why LSM-Tree Beats B+Tree
For a write-heavy distributed KV store, **LSM-Tree (Log-Structured Merge-Tree)** (RocksDB / LevelDB / Cassandra) is standard:
1. **Write Path ($O(1)$ sequential I/O!):**
   - Append `(key, value, context)` sequentially to **WAL (Write-Ahead Log)** on disk (`fsync` configurable for durability vs latency).
   - Insert into **MemTable** (in-memory sorted SkipList or Red-Black Tree).
   - When MemTable hits threshold (e.g., `64 MB`), freeze it as Immutable MemTable and flush sequentially to disk as a sorted **SSTable (Sorted String Table)**.
2. **Read Path:**
   - Check active **MemTable** $\rightarrow$ Immutable MemTables $\rightarrow$ SSTables from newest to oldest.
   - Use **Bloom Filters** in RAM per SSTable to skip 99% of SSTables that definitely don't contain `key` in $O(1)$ without touching SSD!
   - Use **Sparse Index** + Block Cache to binary-search the matching SSTable block.
3. **Background Compaction:**
   - Merge overlapping SSTables, keep only newest version per key, and garbage-collect expired **Tombstones**.

### 2. Decentralized Failure Detection: Gossip + Phi Accrual
- **No central coordinator/ZooKeeper** for membership (avoids SPOF in pure P2P).
- **Gossip Protocol:** Every `1 second`, each node picks `1–3` random peers and exchanges membership tables `(node_id, heartbeat_counter, last_updated_local_ts, status)`. Cluster converges in $O(\log M)$ rounds!
- **Phi Accrual Failure Detector (instead of fixed timeout):**
  - Tracks distribution of heartbeat inter-arrival times to compute a continuous suspicion level $\Phi$.
  - Avoids false positives during temporary GC pauses or network jitter (`SUSPECT` before `DEAD`).

---

## 8. Low-Level Design (LLD) (38–43 min)

### Core Class Diagram

```mermaid
classDiagram
    class KVStoreCluster {
        -ConsistentHashRing ring
        -MembershipService membership
        -Map~String, StorageNode~ nodes
        +get(key String, r int) GetResult
        +put(key String, value Any, context VectorClock, w int) PutResult
        +delete(key String, context VectorClock, w int) PutResult
    }

    class ConsistentHashRing {
        -int vnodesPerNode
        -List~Tuple~int,String~~ ring
        +addNode(nodeId String, az String, weight int)
        +removeNode(nodeId String)
        +getPreferenceList(key String, n int, aliveOnly bool) List~String~
    }

    class Coordinator {
        -ConsistentHashRing ring
        -MembershipService membership
        -ConflictResolver resolver
        -HintedHandoffStore hints
        +coordinateGet(key String, r int, n int) GetResult
        +coordinatePut(key String, val Any, ctx VectorClock, w int, n int) PutResult
    }

    class StorageNode {
        +String nodeId
        +String az
        -StorageEngine engine
        -HintedHandoffQueue hintQueue
        +localGet(key String) List~VersionedValue~
        +localPut(key String, record VersionedValue)
        +storeHint(targetNodeId String, key String, record VersionedValue)
        +drainHints(targetNodeId String) List~Hint~
    }

    class StorageEngine {
        <<interface>>
        +get(key String) List~VersionedValue~
        +put(key String, record VersionedValue)
        +scanRangeHashes() MerkleTree
    }

    class LsmStorageEngine {
        -WriteAheadLog wal
        -MemTable memtable
        -List~SSTable~ sstables
        -StripedLock locks
        +get(key String) List~VersionedValue~
        +put(key String, record VersionedValue)
        +flushMemTable()
    }

    class ConflictResolver {
        <<interface>>
        +resolve(versions List~VersionedValue~) List~VersionedValue~
    }

    class VectorClock {
        -Map~String, int~ clock
        +increment(nodeId String) VectorClock
        +compare(other VectorClock) CausalOrder
        +merge(other VectorClock) VectorClock
    }

    KVStoreCluster --> Coordinator
    Coordinator --> ConsistentHashRing
    Coordinator --> StorageNode
    Coordinator --> ConflictResolver
    StorageNode *-- StorageEngine
    LsmStorageEngine ..|> StorageEngine
    LsmStorageEngine --> VectorClock
```

### Design Patterns to Highlight in the Interview
1. **Coordinator Pattern (`Coordinator`):** Decouples request routing, quorum fan-out, read repair, and hinted handoff from local storage mechanics. Any node can instantiate or run this role statelessly.
2. **Strategy Pattern (`ConflictResolver`):** Plug in `VectorClockResolver` (preserves siblings, zero silent loss) vs `LWWResolver` (single winner by timestamp) without touching Coordinator or StorageEngine code.
3. **Repository / Engine Abstraction (`StorageEngine`):** Abstracts `LsmStorageEngine` (WAL + MemTable + SSTable) behind a clean interface so replication/quorum logic is cleanly unit-tested.
4. **Immutable Snapshot (`ConsistentHashRing`):** Ring topology updates build a new immutable sorted ring and swap the reference atomically so `O(log V)` `bisect` lookups on the hot path are completely lock-free!

### Concurrency & Thread-Safety Details
1. **Per-Key Striped Locking (`StripedLock`):** Protect read-modify-write sequences on a single key's version list inside `StorageEngine` using `locks[hash(key) % 64]` so concurrent updates to *different* keys never contend.
2. **Thread-Safe Coordinator Fan-Out:** Execute replica RPCs concurrently via a bounded thread pool (`ThreadPoolExecutor` / async futures) and return immediately as soon as `W` or `R` futures succeed (`as_completed`), rather than waiting for the slowest straggler (`tail latency` optimization!).
3. **WAL & MemTable Synchronization:** Append to WAL + insert into MemTable under a fast local write lock; background SSTable compaction operates on frozen immutable MemTables so foreground writes never stall.

> **Reference Implementation:** See [distributed_kv_store_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/distributed_kv_store_lld.py) for a runnable Python implementation featuring Consistent Hashing with Vnodes + AZ awareness, Vector Clocks + LWW conflict resolvers, LSM-inspired WAL+MemTable+SSTable storage, Tunable Quorum ($N, W, R$), Sloppy Quorum + Hinted Handoff, Read Repair, Merkle Tree anti-entropy, and multi-threaded concurrency tests.

---

## 9. Failure Scenarios & Rapid-Fire Tricky Follow-ups (43–45 min)

### 1. Dynamo/Cassandra (AP) vs. etcd/TiKV/Spanner (CP) — When to Choose Which?
| Dimension | Dynamo / Cassandra (Our Design) | etcd / TiKV / CockroachDB (Raft) |
| :--- | :--- | :--- |
| **Replication** | Leaderless P2P + Tunable Quorum | Raft Consensus (Leader per Shard/Range) |
| **Partition Behavior** | **AP** (always writable via sloppy quorum) | **CP** (minority partition blocks writes) |
| **Consistency** | Eventual or Quorum ($W+R>N$) | Linearizable + Multi-key ACID |
| **Best For** | Shopping carts, user profiles, time-series, high-write caches | Distributed locks, config stores, financial ledgers |

### 2. Rapid-Fire Interview Knockouts
1. **Q: "What happens if a hot key (e.g., celebrity profile) overloads the $N=3$ nodes owning it?"**
   - *A:* Add a **Read-Through Cache** (e.g., Redis/Memcached or coordinator L1 cache with short TTL) for hot reads, or **Key Salting** (`key#0` .. `key#9`) for write-heavy hot counters (scatter writes across shards, aggregate on read).
2. **Q: "If $W=2, R=2, N=3$, what if the Coordinator writes to Replica 1 (`OK`) and Replica 2 (`timeout` — fails), so it returns `ERROR` to the client? Is the cluster consistent?"**
   - *A:* **No — classic partial write edge case!** Replica 1 still has the new value. A later read might hit `(Replica 2, Replica 3)` and miss it, or hit `(Replica 1, Replica 2)` and return the failed write! Explain that Dynamo/Cassandra explicitly document *non-atomic* failed writes (clients must retry idempotently), whereas Paxos/Raft avoid this via 2-phase consensus.
3. **Q: "How do you prevent 'zombie keys' if a node is offline longer than `gc_grace_seconds`?"**
   - *A:* Never let a dead node rejoin silently after exceeding `gc_grace_seconds`! Force stale nodes that were down past the tombstone retention window to **bootstrap fresh** (stream SSTables from healthy peers) before serving traffic.
4. **Q: "On reads with $R=2$ or $R=3$, how do you avoid transferring $3\times$ the value size over the network?"**
   - *A:* **Digest Reads!** Request the full value from the closest/fastest 1 replica, and only request a **SHA-256 hash (digest)** from the remaining $R - 1$ replicas. Only fetch full values from the others if digests mismatch!
5. **Q: "How do you handle a Coordinator node crashing mid-write before sending to $N$ replicas?"**
   - *A:* The client times out and retries idempotently. If the client passed a `context` (or client-generated idempotency/request ID), retrying to a different Coordinator converges cleanly via Vector Clocks or Read Repair/Merkle Trees.
