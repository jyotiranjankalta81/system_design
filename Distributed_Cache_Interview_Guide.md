# Distributed Cache — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Distributed Cache** end-to-end—from requirements and capacity math to **Consistent Hashing with Virtual Nodes**, **O(1) Eviction Policies (LRU / LFU / W-TinyLFU)**, **Stampede/Penetration/Avalanche defenses**, and **clean thread-safe LLD**—without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | Functional (`get`, `put`, `delete`, TTL, eviction, horizontal scale), Non-functional (`< 1–5 ms` latency, 1M+ QPS, high availability, bounded RAM). |
| **05–09 min** | **2. Back-of-the-Envelope Math** | Read/write QPS (10:1), RAM sizing (payload + metadata + 70% headroom), node count, **NIC bandwidth check**. |
| **09–13 min** | **3. API, Caching Patterns & Topology** | Binary/gRPC contract; Cache-Aside vs Write-Through/Write-Behind; Smart Client vs Proxy routing. |
| **13–22 min** | **4. HLD + Deep Dive #1: Consistent Hashing** | Architecture diagram; why `hash(key) % N` fails; Consistent Hash Ring; **Virtual Nodes**; Bounded Loads; graceful rebalancing. |
| **22–31 min** | **5. Deep Dive #2: Eviction, TTL & Distributed Traps** | **O(1) LRU & LFU** internals, W-TinyLFU, lazy + probabilistic active TTL, **Stampede (`singleflight`)**, **Penetration (Bloom filter)**, **Avalanche (jitter)**, Hot Keys, DB consistency. |
| **31–40 min** | **6. LLD (Low-Level Design)** | Class diagram, Strategy (`EvictionPolicy`), Proxy (`SingleflightGroup`), **Segmented/Striped Locking** inside each node, deterministic hashing. |
| **40–45 min** | **7. Reliability, Ops & Follow-ups** | Replication & failover, split-brain / stale-write leases, observability metrics, and rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Core KV Operations:** `get(key)`, `put(key, value, ttl_ms)`, `delete(key)`.
2. **Bounded Memory & Eviction:** Automatically evict entries when a node reaches its memory budget using configurable policies (**LRU**, **LFU**, or **W-TinyLFU**).
3. **Time-to-Live (TTL) Expiration:** Support per-key expiration so stale entries do not live forever.
4. **Horizontal Scaling & Sharding:** Partition keys across a cluster of cache nodes; support adding/removing nodes dynamically with minimal cache misses.
5. **High Availability (Replication & Failover):** Tolerate single-node crashes without cascading failures to the backing database.

### Non-Functional Requirements (NFR)
1. **Ultra-Low Latency:** Sub-millisecond in-node lookup; end-to-end **p99 < 2–5 ms** over the network.
2. **High Throughput:** Support **500K–1M+ QPS** horizontally.
3. **High Availability over Strict Consistency (AP over CP):** A cache is an acceleration layer; brief staleness or partial unavailability should degrade gracefully rather than block writes or crash the origin DB.
4. **Uniform Load Distribution:** Avoid hot shards and cascading overload when a node joins or leaves.

> **Interview Tip — Ask 3 crisp clarifying questions, then lock defaults:**
> *"Is this a pure in-memory cache like Memcached/Redis cache-mode where losing data on restart is acceptable (recoverable from DB), or do we need durable persistence? What's our rough dataset size and read-to-write ratio? Should clients talk directly to cache nodes (smart client) or go through a proxy tier?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

State clear round numbers and **check all three bottlenecks: RAM, QPS/CPU, and Network Bandwidth**.

### 1. Traffic (QPS)
- Assume **1M Peak Read QPS**, **100K Peak Write QPS** (10:1 read-heavy workload).
- Single modern multi-threaded cache node (e.g., Memcached or sharded in-memory engine, or multi-core Redis/Dragonfly) handles **~100K–250K QPS** safely.
- Compute capacity needed: ~**4–8 primary nodes** for CPU/QPS.

### 2. Memory Sizing
- Suppose we cache **100M hot objects** (working set / 80–20 rule).
- Average entry size:
  - Key (`64 B`) + Value (`900 B`) + Hash entry / LRU doubly-linked pointers / TTL metadata (`~64 B`) $\approx \mathbf{1\text{ KB/item}}$.
- Raw memory:
  $$100 \times 10^6 \times 1\text{ KB} = \mathbf{100\text{ GB}}$$
- **Production Headroom:** Account for slab/allocator fragmentation and keep utilization $\le 70\%$ to avoid premature eviction churn:
  $$\frac{100\text{ GB}}{0.70} \approx \mathbf{143\text{ GB}} \implies \text{round to }\mathbf{160\text{ GB}}\text{ primary RAM}$$
- With **1 Replica per shard** (2x replication for HA): **320 GB total cluster RAM**.
- Using nodes with **64 GB RAM** (~48 GB usable cache budget):
  - **4 Primary shards** ($\approx 192\text{ GB}$) + **4 Replicas** = **8 nodes total**.

### 3. Network Bandwidth Check (Often Missed in Interviews!)
- At **1M Read QPS** with **1 KB** average response:
  $$10^6 \times 1\text{ KB} = \mathbf{1\text{ GB/s}} = \mathbf{8\text{ Gbps}}\text{ aggregate egress}$$
- Across **4–8 nodes**, that is **1–2 Gbps/node**—comfortable on standard **10 Gbps / 25 Gbps NICs**. *(If average value size were 50 KB instead of 1 KB, egress would hit 400 Gbps and become network-bound long before RAM filled!)*

---

## 3. API Contract, Cache Patterns & Routing Topology (09–13 min)

### Core Internal API (Binary Protocol / gRPC / RESP)
```text
get(key: string) -> (found: bool, value: bytes, version_or_cas: uint64)
put(key: string, value: bytes, ttl_ms: int64, cas_token?: uint64) -> bool
delete(key: string) -> bool
```
*(Mention persistent TCP connection pools + pipelining/multiplexing to avoid TCP handshake overhead at 1M QPS.)*

### Cache Interaction Patterns (Pick Cache-Aside as Default)
| Pattern | Read Flow | Write Flow | Pros / Cons |
| :--- | :--- | :--- | :--- |
| **Cache-Aside (Lazy Loading)** | App checks cache $\rightarrow$ miss $\rightarrow$ reads DB $\rightarrow$ writes cache | App writes DB $\rightarrow$ **deletes** (invalidates) cache | **Default choice.** Cache only stores hot data; survives cache outage; slight stale window on race. |
| **Read-Through** | App calls cache; cache itself fetches from DB on miss | Same as Cache-Aside or Write-Through | Cleaner app code; couples cache to DB schema/driver. |
| **Write-Through** | Read from cache | App writes cache $\rightarrow$ cache synchronously writes DB | Cache never stale; higher write latency; pollutes cache with cold writes. |
| **Write-Behind (Write-Back)** | Read from cache | App writes cache $\rightarrow$ ack immediately $\rightarrow$ async batch flush to DB | Ultra-fast writes & DB coalescing; **risk of data loss** if node crashes before flush. |

### Where Does Routing Live? (Smart Client vs. Proxy)
1. **Smart Client (e.g., Redis Cluster client, `libmemcached`):**
   - Client library holds the Consistent Hash Ring in local memory and connects directly to the owning shard (**1 network hop**).
   - Topology updates arrive via periodic gossip/config poll or `MOVED` redirect errors.
2. **Stateless Proxy Tier (e.g., Twemproxy, Mcrouter, Envoy):**
   - App talks to local/sidecar proxy; proxy maintains ring + connection pools.
   - **Trade-off:** Adds ~`0.2–0.5 ms` extra hop, but solves connection explosion (`M` app pods $\times$ `N` cache nodes) and avoids re-implementing hashing in 5 programming languages.

---

## 4. HLD & Deep Dive #1: Consistent Hashing (13–22 min)

### High-Level Architecture Diagram

```mermaid
flowchart LR
    App["App Services / Smart Clients\n(Local L1 Cache + Singleflight + Ring Map)"]
    Proxy["Optional Cache Proxy / Router"]
    Config["Cluster Coordinator / Gossip\n(etcd / ZooKeeper / SWIM)"]
    DB[("Origin Database\n(SQL / NoSQL)")]

    subgraph CacheCluster ["Distributed Cache Cluster (Consistent Hash Ring)"]
        S1["Shard 1 Primary\n(vnodes 0..N)"] -->|"Async Replication"| R1["Shard 1 Replica"]
        S2["Shard 2 Primary\n(vnodes 0..N)"] -->|"Async Replication"| R2["Shard 2 Replica"]
        S3["Shard 3 Primary\n(vnodes 0..N)"] -->|"Async Replication"| R3["Shard 3 Replica"]
    end

    App -->|"1. Hash(key) -> Ring Lookup (< 2 ms)"| Proxy
    Proxy --> S1
    Proxy --> S2
    Proxy --> S3
    App -.->|"Fallback on Cache Miss"| DB
    Config <-->|"Membership & Heartbeats"| CacheCluster
    Config -.->|"Ring Epoch Push / Poll"| App
```

---

### Deep Dive #1: Why Consistent Hashing + Virtual Nodes?

#### 1. The Failure of Modulo Hashing (`hash(key) % N`)
Suppose we have $N = 10$ cache nodes and 100M keys.
- If Node #10 crashes (or we scale out to $N = 11$), `hash(key) % 10` becomes `hash(key) % 9` (or `% 11`).
- **Result:** Roughly **90% of all keys remap** to different servers simultaneously!
- That triggers a **90% cache miss storm**, slamming the origin DB with 900K QPS and causing a total outage.

#### 2. The Consistent Hash Ring (`[0, 2^32 - 1]`)
- Imagine a circular integer space $[0, 2^{32} - 1]$ (or $2^{64} - 1$).
- **Place Nodes:** Hash each node ID (`H("cache-node-1")`) onto the ring.
- **Place/Lookup Keys:** Hash the key (`H("user:42")`), then walk **clockwise** until you hit the first node position $\ge H(\text{key})$ (wrapping around to `0` if past the maximum node).
- **Complexity:** Store sorted ring positions in an array or balanced BST (`TreeMap`). Lookup takes **$O(\log(\text{ring\_size}))$** via binary search (`bisect_right`).
- **Why It Works:** Adding or removing 1 node out of $N$ only invalidates the keys between that node and its immediate counter-clockwise neighbor—only **$\approx \frac{1}{N}$** of keys move!

#### 3. Problem with Basic Consistent Hashing $\rightarrow$ Virtual Nodes (Vnodes)
With only 1 point per physical node on the ring:
- **Skew:** With $N=4$, random hashing can easily leave one node owning **45%** of the ring and another owning **10%**.
- **Cascading Failure:** If Node B dies, **100% of B's traffic** dumps onto a single neighbor (Node C), pushing C over 100% CPU/RAM and triggering a domino crash!
- **Heterogeneous Hardware:** A 128 GB node and a 32 GB node get treated identically.

**Fix: Virtual Nodes (Vnodes):**
- Instead of 1 position, assign each physical node **$V = 100\text{–}200$ virtual tokens** (`H("node-1#0") ... H("node-1#199")`) spread uniformly around the ring.
- **Benefits:**
  1. **Uniform Balance:** Standard deviation of key distribution drops below **5–10%**.
  2. **Even Failure Absorption:** When Node B dies, its 150 vnodes are scattered around the ring, so its load spreads **evenly across all surviving nodes** ($\frac{1}{N-1}$ each).
  3. **Weighted Nodes:** Give a 2x larger machine $2V$ vnodes so it owns twice the keyspace.

#### 4. Hash Function Choice & Bounded Loads
- **Hash Function:** Use a fast, deterministic, high-avalanche non-cryptographic hash like **MurmurHash3**, **xxHash**, or truncated **MD5/BLAKE2b**. *(Never use Python's built-in `hash()` across processes—it is randomized per process via `PYTHONHASHSEED`!)*
- **Consistent Hashing with Bounded Loads (Google / Vimeo):** What if a single viral key or skewed prefix makes Node A hot even though key counts are balanced?
  - Enforce a cap $\text{max\_load} = \lceil c \times \frac{\text{total\_load}}{N} \rceil$ (e.g., $c = 1.25$). If the target node exceeds its cap, continue walking clockwise to the next non-overloaded node.

#### 5. Graceful Scaling & Rebalancing (Zero-Downtime Node Add)
- When adding a new node `N_new`:
  1. **Dual-Read / Warmup Window:** Announce `N_new` in *warming* state. Clients still read from old owners while `N_new` receives replicated writes (`put`) or streams hot keys from neighbors for the sub-ranges it will take over.
  2. **Flip Ring Epoch:** Once warmed, bump `ring_epoch` so `N_new` becomes authoritative. Any cold miss falls back cleanly to DB (or optionally checks `old_owner` once during a brief migration window).

---

## 5. Deep Dive #2: Eviction, TTL & Distributed Traps (22–31 min)

### 1. O(1) Single-Node Eviction Policies

Be ready to sketch the exact data structures on the whiteboard:

| Policy | Data Structures | Time Complexity | Pros | Cons |
| :--- | :--- | :--- | :--- | :--- |
| **LRU** (Least Recently Used) | `HashMap<Key, Node>` + `DoublyLinkedList` | **$O(1)$** get/put/evict | Great temporal locality; simple | **Scan pollution:** a 1-time batch scan evicts hot items! High pointer overhead (16–24 B/entry). |
| **LFU** (Least Frequently Used) | `HashMap<Key, Node>` + `HashMap<Freq, DLL>` + `min_freq` | **$O(1)$** get/put/evict | Keeps truly popular items safe from scans | **Frequency pollution:** old viral items stay forever unless aged/decayed. |
| **W-TinyLFU** (Caffeine / Modern Gold Standard) | Admission filter (**Count-Min Sketch**) + Window LRU + Segmented LRU (SLRU) | **$O(1)$** amortized | Near-optimal hit rate, scan-resistant, tiny sketch memory (~8 B/key) | More complex to implement from scratch. |
| **Approximated LRU** (Redis) | Sample $K=5$ random keys, evict oldest timestamp | **$O(1)$**, **0 list pointers** | Saves ~16–24 B RAM/key; performs within ~1% of true LRU | Not strictly exact LRU. |

#### How O(1) LRU Works
- `HashMap` maps `key -> DLL Node` for $O(1)$ lookup.
- `DoublyLinkedList` maintains recency: **Head = Most Recently Used (MRU)**, **Tail = Least Recently Used (LRU)**.
- On `get(key)`: move node to **Head** in $O(1)$.
- On `put(key, val)` at capacity: pop **Tail** in $O(1)$, delete from `HashMap`, insert new node at **Head**.

#### How O(1) LFU Works (Classic Interview Question!)
- `key_map: key -> Node(key, val, freq)`
- `freq_map: freq -> DoublyLinkedList` (ordered by recency within the same frequency, so ties break by LRU!)
- `min_freq: int` tracking the smallest non-empty bucket.
- On access: remove node from `freq_map[f]`, insert at head of `freq_map[f + 1]`. If `freq_map[f]` becomes empty AND `f == min_freq`, increment `min_freq += 1`.
- On evict: pop the **tail** of `freq_map[min_freq]`. On new insert: reset `min_freq = 1`.

---

### 2. TTL Expiration: Lazy + Active Probabilistic Sweep
Never create one OS timer per key (millions of timers = memory/CPU explosion), and never scan the whole cache (blocks requests). Combine two mechanisms:
1. **Lazy Expiration (On Read):** Every entry stores `expires_at_ms`. On `get(key)`, if `now_ms >= expires_at_ms`, delete the entry immediately and return `MISS`.
2. **Active Probabilistic Sweep (Redis Algorithm):** Background ticker runs every `100 ms` per shard:
   - Sample `K = 20` random keys that have a TTL.
   - Delete any expired keys in the sample.
   - If **$> 25\%$** of the sample was expired, immediately repeat the loop (bounded by a time budget like `1 ms`) until expired density drops below 25%.
   - **Result:** Dead keys are bounded to $< 25\%$ of TTL-bearing memory with near-zero CPU!

---

### 3. The 3 Classic Distributed Cache Failure Modes

| Failure Mode | What Happens | Production Fixes |
| :--- | :--- | :--- |
| **1. Cache Stampede (Thundering Herd)** | One **ultra-hot key** expires; 10,000 concurrent threads miss simultaneously and slam the origin DB with identical queries. | 1. **Request Coalescing (`singleflight`):** First thread acquires key lock/in-flight slot and queries DB; other 9,999 threads wait on the same future/event.<br>2. **Logical Soft-TTL + Async Refresh:** Return slightly stale data while 1 background worker refreshes.<br>3. **Probabilistic Early Refresh (XFetch):** Refresh before TTL expires with probability rising as expiry nears. |
| **2. Cache Penetration** | Clients/attackers query **non-existent keys** (e.g. `id=-999`). Every request misses cache $\rightarrow$ hits DB every time. | 1. **Negative Caching:** Cache `NULL` sentinel with short TTL (e.g., `30–60s`).<br>2. **Bloom Filter (or Cuckoo Filter):** Compact bit-array in front of cache rejects impossible keys in $O(k)$ with zero DB/cache hits. |
| **3. Cache Avalanche** | Millions of keys warmed at the same time share the **exact same TTL** and expire together (or an entire cache shard crashes). | 1. **TTL Jitter:** `ttl = base_ttl + random(0, 0.15 * base_ttl)` to spread expiry.<br>2. **Primary-Replica Shards** across AZs.<br>3. **Circuit Breaker + Stale-While-Revalidate** on DB layer. |

---

### 4. Hot Keys & Cache-DB Consistency

#### Solving the Hot-Key Problem
Even with 100 vnodes, one viral celebrity key hashes to **1 primary shard**. At 300K QPS on a single key, that shard melts:
1. **L1 In-Process Micro-Cache:** App servers keep a tiny local cache (e.g., 1,000 items, `TTL = 1–3s`). Absorbs 99% of viral reads in nanoseconds with zero network calls!
2. **Key Salting / Read Replicas:** Replicate hot key `celebrity:1` to `celebrity:1#0 .. #7` across 8 shards; readers append a random suffix `randint(0, 7)`.

#### Cache-Database Consistency (Preventing Stale Data)
- **Why Write-DB + Update-Cache Races:** Thread A writes DB (`v1`), Thread B writes DB (`v2`), Thread B updates cache (`v2`), Thread A slowly updates cache (`v1`) $\rightarrow$ **cache stuck at `v1` forever!**
- **Standard Pattern: Write-DB then Delete-Cache (Invalidate):**
  - Deletion is idempotent.
  - Edge race: Read misses (`v1`) $\rightarrow$ Write updates DB (`v2`) + deletes cache $\rightarrow$ slow Read writes stale `v1` to cache.
  - **Fix 1 — Delay Double-Delete:** Delete cache, update DB, sleep `100–500 ms` asynchronously, delete cache again.
  - **Fix 2 — CDC (Change Data Capture):** App only writes DB; **Debezium / Binlog consumer** reads committed DB stream via Kafka and invalidates/updates cache in order (**best for strict reliability**).
  - **Fix 3 — Lease / CAS Tokens (Facebook Memcache):** Cache issues a 64-bit `lease_id` on miss; if an invalidation happened while the reader was querying the DB, the lease is revoked so the stale `set` is rejected!

---

## 6. Low-Level Design (LLD) (31–40 min)

### Core Class Diagram

```mermaid
classDiagram
    class DistributedCacheCluster {
        -ConsistentHashRing ring
        -Map~String, CacheNode~ nodes
        -SingleflightGroup singleflight
        -int replicationFactor
        +get(key String) Optional~Any~
        +put(key String, value Any, ttlMs int) bool
        +delete(key String) bool
        +getOrLoad(key String, loader Callable, ttlMs int) Any
        +addNode(node CacheNode, migrate bool)
        +removeNode(nodeId String)
    }

    class ConsistentHashRing {
        -int vnodesPerWeight
        -List~int~ sortedHashes
        -Map~int, String~ ringMap
        +addNode(nodeId String, weight int)
        +removeNode(nodeId String)
        +getNode(key String) String
        +getPreferenceList(key String, count int) List~String~
    }

    class CacheNode {
        -String nodeId
        -List~_CacheSegment~ segments
        -EvictionType evictionType
        +get(key String) Optional~Any~
        +put(key String, value Any, ttlMs int)
        +delete(key String) bool
        +purgeExpiredSample(sampleSize int) int
        +stats() CacheStats
    }

    class _CacheSegment {
        -RLock lock
        -int capacity
        -Map~String, CacheEntry~ entries
        -EvictionPolicy policy
        +get(key String, nowMs int)
        +put(key String, val Any, expiresAt int, nowMs int)
        +delete(key String) bool
    }

    class EvictionPolicy {
        <<interface>>
        +onAccess(key String)
        +onInsert(key String)
        +onRemove(key String)
        +evictCandidate() String
    }

    class LRUEvictionPolicy {
        -Map~String, Node~ nodeMap
        -Node head
        -Node tail
    }

    class LFUEvictionPolicy {
        -Map~String, LFUNode~ nodeMap
        -Map~int, DoublyLinkedList~ freqLists
        -int minFreq
    }

    class SingleflightGroup {
        -Lock lock
        -Map~String, _InFlightCall~ calls
        +do(key String, loader Callable) Any
    }

    DistributedCacheCluster --> ConsistentHashRing
    DistributedCacheCluster --> CacheNode
    DistributedCacheCluster --> SingleflightGroup
    CacheNode *-- _CacheSegment : "segmented locks (16+)"
    _CacheSegment --> EvictionPolicy
    LRUEvictionPolicy ..|> EvictionPolicy
    LFUEvictionPolicy ..|> EvictionPolicy
```

### Design Patterns to Highlight in the Interview
1. **Strategy Pattern (`EvictionPolicy`):** Decouples `CacheNode` storage & TTL management from eviction order (`LRUEvictionPolicy` vs `LFUEvictionPolicy`). Swapping eviction policies requires zero change to cluster routing or locking.
2. **Proxy / Request Coalescing (`SingleflightGroup`):** Wraps origin DB loaders in `get_or_load()` so concurrent misses on a hot key coalesce into a single DB call.
3. **Facade / Coordinator (`DistributedCacheCluster`):** Presents simple `get/put/delete/get_or_load` semantics while orchestrating consistent hashing, replication preference lists, TTL jitter, node failover, and rebalancing.
4. **Factory / Dependency Injection:** Clock injection (`clock_ms`) and `EvictionType` selection allow deterministic unit testing of TTL expiration and eviction without `time.sleep()`.

### Concurrency & Thread-Safety Details
1. **Internal Segmented / Striped Locking (`_CacheSegment`):**
   - Putting a single `Mutex` on a `CacheNode` serializes all threads on a 32-core server!
   - Instead, partition each `CacheNode` into **$S = 16$ or $64$ independent segments** (`segment_idx = hash(key) % S`), each with its own `RLock`, `dict`, and `EvictionPolicy`. Threads touching different keys run in parallel with **zero lock contention**.
2. **Consistent Ring Snapshots:** Read operations read the ring lock-free (or under a brief RWLock / Copy-on-Write swap) so topology queries never block data traffic.
3. **No Global Hash Randomization:** Always use a deterministic hash (`MD5` / `BLAKE2b` / `Murmur3`) for both ring placement and segment routing so every client/node computes identical hashes.
4. **Monotonic Clock for TTL:** Use `time.monotonic()` (or injected clock) for relative TTLs to avoid NTP backward clock jumps corrupting expiration.

> **Reference Implementation:** See [distributed_cache_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/distributed_cache_lld.py) for a complete, runnable Python implementation with:
> - `ConsistentHashRing` (virtual nodes, weights, replication preference list, distribution metrics)
> - Hand-written $O(1)$ `LRUEvictionPolicy` & $O(1)$ `LFUEvictionPolicy` (without `OrderedDict` shortcuts)
> - Segmented thread-safe `CacheNode` (lazy + Redis-style probabilistic active TTL expiration)
> - `SingleflightGroup` stampede coalescing
> - `DistributedCacheCluster` (replication, automatic replica failover, TTL jitter, graceful node rebalancing)
> - Full deterministic & multi-threaded concurrency test suite

---

## 7. Reliability, Security & Wrap-Up (40–45 min)

### 1. Replication, Failover & Split-Brain
- **Primary-Replica per Virtual Range:** `get_preference_list(key, replication_factor=2)` walks clockwise around the ring and selects **distinct physical nodes** (skipping consecutive vnodes belonging to the same host, and ideally spanning different **Availability Zones / Racks**!).
- **Read Failover:** If the primary node times out (`> 5 ms`) or its circuit breaker is open, the client immediately falls back to Replica 1.
- **Anti-Entropy / Consistency:** For high-throughput caches, **async replication** is standard. If strict consistency is needed for specific keys, use quorum (`W + R > N`) or skip cache and read DB directly.

### 2. Memory Fragmentation & Sizing Nuance (Bonus Senior Signal!)
- **Memcached Slab Allocator:** Pre-allocates 1 MB pages into size-class slabs (`64B, 128B, 256B...`) $\rightarrow$ eliminates external heap fragmentation, though watch out for **slab calcification** if payload sizes shift dramatically over time.
- **Redis (`jemalloc`):** Dynamic allocation with lower internal waste, slightly higher allocator CPU.

### 3. Key Observability Metrics & Alerts
- **Cache Hit Ratio:** `hits / (hits + misses)` (Healthy: `> 90–98%`; sudden drop signals node churn, stampede, or penetration attack).
- **Eviction Rate & Memory Pressure:** Sudden spike in evictions means working set outgrew RAM $\rightarrow$ trigger scale-out before hit rate collapses.
- **Latency (`p50`, `p99`, `p999`):** Target `p99 < 3 ms`.
- **Key Skew / Hot-Key Telemetry:** Top-K heavy hitters (Count-Min Sketch) to catch hot keys before they saturate a single shard's NIC.

---

## 8. Rapid-Fire Tricky Follow-ups (Interview Knockouts!)

1. **Q: "Why not use Python's `OrderedDict` or a single `Lock` when designing an in-memory cache node?"**
   - *A:* In an interview, writing the explicit **HashMap + Doubly Linked List** demonstrates true $O(1)$ pointer mastery (especially for LFU's `freq -> DLL` buckets). And a single lock turns a 32-core machine into a 1-core bottleneck; **segmented locking** gives near-linear multi-core scaling.
2. **Q: "If a key is written to the cache and replicated asynchronously, what happens if the primary crashes and recovers empty?"**
   - *A:* Never let a freshly restarted empty primary immediately serve traffic if a promoted replica has fresher state—keep it out of the ring until it **warms up from its replica** (or remains marked down while clients stay on the promoted replica). Otherwise, a stale/empty restart causes mass misses or resurrects old deleted values!
3. **Q: "How do you pick the number of virtual nodes ($V$)?"**
   - *A:* Too small ($V=1\text{–}10$) gives high key-distribution variance. Too large ($V=10{,}000$) bloats ring memory and slows binary search & gossip sync. **$V = 100\text{–}200$ per node** keeps load variance under ~5–10% while keeping a 100-node ring at only ~15,000 entries (~250 KB in RAM, ~14 binary search comparisons).
4. **Q: "LRU vs LFU — why did modern systems like Caffeine adopt W-TinyLFU instead?"**
   - *A:* Pure LRU suffers from sequential scans wiping out hot items; pure LFU suffers from historical items clinging to high counts forever. **W-TinyLFU** combines a tiny **Window LRU** (catches new bursts) with an aging **Count-Min Sketch frequency admission filter** guarding a **Segmented LRU**, achieving higher hit rates with minimal memory.
5. **Q: "What happens if an entry is larger than a single cache node's value limit (e.g., 5 MB blob)?"**
   - *A:* Reject or compress (LZ4/Zstd) values above a threshold (e.g., `> 1 MB`), or store large blobs in **Object Storage (S3) + CDN** and only cache metadata/URLs in the distributed KV cache so large allocations don't cause head-of-line blocking or fragmentation.
