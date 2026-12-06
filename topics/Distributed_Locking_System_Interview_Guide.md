# Distributed Locking System (Leases & Fencing Tokens) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can lead a 45-minute System Design interview for a **Distributed Lock Manager (Chubby / etcd / ZooKeeper style)** from scratch—covering **HLD**, **Leases & Monotonic Clocks**, **Fencing Tokens & Zombie Writer Prevention**, **Consensus & Session Multiplexing**, and **clean LLD**—without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Framing** | Functional (`acquire`, `renew`, `release`, `watch`, fencing tokens), Non-functional (CP over AP, linearizable writes, `< 5–10 ms` p99, 99.99% HA), **Efficiency vs Correctness** locks. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | Lock footprint (~`256 B`–`512 B`), QPS per Raft shard (~`10k–20k` writes/s), **Session KeepAlive multiplexing** math (why 100k locks != 100k heartbeats/sec). |
| **09–13 min** | **3. API Design & Data Model** | gRPC/RPC API (`Acquire`, `KeepAlive`, `Release`, `Watch`), downstream storage contract (`Write(key, val, fencing_token)`), lease & session tables. |
| **13–19 min** | **4. High-Level Architecture** | Sharded Raft/Paxos Lock Groups, Session Multiplexer, WaitQueue/Watch Dispatcher, Client SDK (auto-renew + safety margin), Fenced Resource Server. |
| **19–27 min** | **5. Deep Dive #1: Leases & Fencing Tokens** | The **GC Pause / Zombie Writer** failure mode, why naive `SET NX PX` & Redlock break correctness, **Monotonic Fencing Tokens** (`log_index`), monotonic clocks (`CLOCK_MONOTONIC`), client-side safety margin. |
| **27–35 min** | **6. Deep Dive #2: Consensus, Sessions & Herd Control** | Raft Quorum commit before returning token, Leader Leases vs ReadIndex, **Chubby/etcd Session Multiplexing**, **Herd-Free FIFO Waiters** (no thundering herd), Sharding & Hot Locks. |
| **35–38 min** | **7. Deep Dive #3: Advanced Lock Semantics** | Reentrancy (`(session_id, owner_token)`), Shared (Read) vs Exclusive (Write) + writer-starvation prevention, Deadlock avoidance, Multi-region latency trade-offs. |
| **38–43 min** | **8. LLD (Low-Level Design)** | Class diagram, `LockPartition`, `SessionManager`, `WaitQueue`, `FencedResourceStorage`, `LockClient`, thread safety & fine-grained locking. |
| **43–45 min** | **9. Edge Cases & Rapid-Fire Q&A** | Kleppmann vs Redlock, Raft leader crash mid-acquire, un-fenceable third-party APIs, persisting `max_seen_token` atomically. |

---

## 1. Requirements & Core Framing (00–05 min)

### Functional Requirements (FR)
1. **Mutual Exclusion (`Acquire` / `TryAcquire` / `Release`):** At most one owner holds an `EXCLUSIVE` lock on a given `lock_key` at any logical instant. (Optionally support `SHARED` read / `EXCLUSIVE` write locks and reentrancy.)
2. **Time-Bounded Leases (`TTL` & `Renew`):** Every lock is backed by a lease with a finite TTL so crashed or partitioned clients do not hold locks forever. Clients renew leases via heartbeats (`KeepAlive`).
3. **Monotonic Fencing Tokens:** Every successful `Acquire` returns a strictly increasing `fencing_token` (per-key or cluster-monotonic) so downstream storage/services can reject delayed writes from stale ("zombie") lock holders.
4. **Blocking Wait / Watch (`Wait`):** Clients failing to acquire can block or subscribe for change notifications without tight polling, and without causing a thundering herd.

### Non-Functional Requirements (NFR)
1. **Strong Consistency (CP in CAP):** Linearizable lock acquisition and release. **Never** grant the same lock to two clients concurrently during a network partition or leader failover (prefer unavailability over split-brain).
2. **Low Latency:** `< 5–10 ms` p99 within a region for `Acquire` / `Release` (1 Raft quorum RTT).
3. **High Availability (`99.99%+`):** Tolerate minority node failures (e.g., 1 node down in a 3-node Raft group, or 2 down in a 5-node group) with automatic leader election in `< 1–2s`.
4. **Horizontal Scalability:** Scale beyond a single Raft group's write throughput (`~10k–20k` writes/sec) via **sharded consensus groups**.

### The Crucial Interview Framing: Efficiency vs. Correctness Locks
Say this in minute 2 to immediately signal senior/staff depth (Martin Kleppmann's distinction):
- **Efficiency Locks:** Preventing duplicate work (e.g., two cron workers computing the same cache entry). An occasional double-execution is annoying, not catastrophic. A fast single-node/Redis lease is fine.
- **Correctness Locks:** Preventing data corruption, double-spending, split-brain primary election, or overwriting a file concurrently. **Leases alone are NEVER enough for correctness**—you **MUST** pair them with **Fencing Tokens** enforced at the downstream resource!

> **Interview Tip — Ask 3 crisp clarifying questions, then lock defaults:**
> *"1) Are these coarse-grained correctness locks (leader election, DB migration, billing state) or fine-grained high-throughput locks? 2) Do downstream resources support checking a fencing token (or CAS version), or must we also handle legacy resources? 3) Single region (3 AZs) or multi-region global?"*
> *(Lock defaults: Correctness-grade distributed locks, coarse-to-medium granularity at ~100k lock ops/sec, 3-AZ single region for low latency, downstream resources enforce fencing tokens.)*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

Let's size a production Distributed Lock Service (e.g., supporting 10,000 microservices holding 1,000,000 active locks):

1. **Storage / Memory Footprint:**
   - Each lock entry (`lock_key`, `session_id`, `fencing_token`, `mode`, `reentrant_count`, `expires_at_ms`, `wait_queue` metadata) $\approx \mathbf{256\text{–}512\text{ bytes}}$.
   - $1{,}000{,}000\text{ active locks} \times 512\text{ B} \approx \mathbf{512\text{ MB}}$ total state!
   - *Takeaway:* Entire active lock state easily fits **in RAM** across shards, backed by an append-only Raft WAL + periodic snapshots for crash recovery.

2. **Throughput & Raft Sharding Math:**
   - A single 3-node or 5-node Raft group typically sustains **~10,000 to 20,000 quorum writes/sec** (fsync + network RTT bottleneck).
   - Target peak workload: **100,000 lock ops/sec** (`Acquire` + `Release` + `Renew`).
   - Number of Raft shards needed: $\lceil 100{,}000 / 15{,}000 \rceil \approx \mathbf{7\text{ shards}} \implies$ deploy **16 or 32 logical Raft partitions** across e.g. 9–15 physical hosts (multi-Raft, like TiKV / CockroachDB / etcd sharding) for headroom and clean rebalancing.

3. **Heartbeat Traffic (Why Session Multiplexing Matters!):**
   - **Naive (Per-Lock Renewal):** 1,000,000 active locks renewed every 3 seconds = **333,333 Raft writes/sec** just for heartbeats! That saturates the cluster doing zero useful work.
   - **With Session Multiplexing (Chubby / etcd Leases):** 10,000 client instances each maintain **1 session lease** renewed every 3 seconds = **~3,333 heartbeats/sec** (a **100x reduction**!).
   - Furthermore, leader-local session heartbeats (with lease-timeout synced via Raft or batched heartbeat commits) reduce Raft log pressure even further.

---

## 3. API Design & Data Model (09–13 min)

### Lock Service gRPC / RPC API

```protobuf
// 1. Session Lifecycle (Multiplexes many locks onto one KeepAlive stream)
CreateSession(client_id, requested_ttl_ms)
  -> { session_id, lease_ttl_ms, server_epoch_ms }

KeepAliveStream(stream { session_id })
  -> stream { session_id, granted_ttl_ms, server_mono_deadline_ms }

// 2. Lock Operations (Routed by hash(lock_key) to owning Raft shard)
Acquire(lock_key, session_id, owner_token, mode /* EXCLUSIVE | SHARED */,
        wait_timeout_ms, reentrant /* bool */)
  -> { acquired: bool, fencing_token: int64, expires_at_mono_ms: int64,
       holder_session_id: string }

Release(lock_key, session_id, owner_token, fencing_token)
  -> { released: bool, remaining_reentrant_count: int32 }

// 3. Herd-Free Blocking Watch (Notifies only when lock reaches head of WaitQueue)
WatchLock(lock_key, waiter_id, min_revision)
  -> stream { lock_key, event: RELEASED | EXPIRED, current_token }
```

### Downstream Resource Fencing Contract (The Other Half of Correctness!)
A lock service **cannot** enforce mutual exclusion on external storage by itself. The storage/resource server exposes:
```text
WriteResource(resource_id, payload, fencing_token) -> OK | STALE_FENCING_TOKEN (409/412)
```
Rule on the resource server (persisted **atomically** in the same DB transaction/WAL entry as `payload`):
```sql
UPDATE resources
SET data = :payload, last_fencing_token = :token
WHERE resource_id = :id AND last_fencing_token <= :token;
-- If 0 rows updated -> reject with StaleFencingTokenError!
```

### Core Data Models (Inside a Lock Partition)

| Entity | Key Fields | Purpose |
| :--- | :--- | :--- |
| **`ClientSession`** | `session_id`, `client_id`, `ttl_ms`, `expires_at_mono_ms`, `held_lock_keys: Set<str>` | Groups N locks under 1 heartbeat; O(k) cleanup on client crash. |
| **`LockEntry`** | `lock_key`, `mode`, `holders: Map<session_id, HolderState>`, `last_fencing_token`, `wait_queue: Deque<Waiter>` | Tracks exclusive/shared owners, reentrant depth, monotonic token, FIFO waiters. |
| **`HolderState`** | `session_id`, `owner_token`, `fencing_token`, `reentrant_count`, `acquired_at_mono_ms` | Enables safe reentrancy (`thread/coroutine` scoped via `owner_token`). |

---

## 4. High-Level Architecture (13–19 min)

```mermaid
flowchart TB
    subgraph Clients["Client Applications + Lock SDK"]
        C1["Client A (SDK: Auto-Renew + Safety Margin)"]
        C2["Client B (SDK: Watch Waiter)"]
    end

    subgraph ControlPlane["Coordinator / Routing Layer"]
        LB["L7 gRPC Router / Shard Map Cache"]
    end

    subgraph LockCluster["Sharded Distributed Lock Cluster (CP)"]
        subgraph Shard1["Raft Partition 1 (keys A-M)"]
            L1["Leader (State Machine + Reaper + WaitQueue)"]
            F1["Follower 1"]
            F2["Follower 2"]
            L1 -->|Raft Log Replication| F1
            L1 -->|Raft Log Replication| F2
        end
        subgraph Shard2["Raft Partition 2 (keys N-Z)"]
            L2["Leader"]
            F3["Follower 1"]
            F4["Follower 2"]
            L2 -->|Raft Log Replication| F3
            L2 -->|Raft Log Replication| F4
        end
    end

    subgraph Storage["Downstream Protected Resource"]
        DB["Fenced Storage / DB<br/>(Enforces token >= max_seen_token)"]
    end

    C1 -->|"1. CreateSession + KeepAlive"| LB
    C1 -->|"2. Acquire(key='acct-42')"| LB
    C2 -->|"2b. Acquire / Watch"| LB
    LB -->|"hash(key) -> Shard 1"| L1
    C1 -->|"3. Write(data, fencing_token=33)"| DB
    C2 -.->|"Zombie write (token=32) REJECTED"| DB
```

### End-to-End Request Flow (`Acquire` -> `Work` -> `Fenced Write` -> `Release`)

```mermaid
sequenceDiagram
    participant C1 as Client A (Healthy -> Zombie)
    participant LS as Lock Shard Leader (Raft)
    participant RF as Raft Followers (Quorum)
    participant C2 as Client B
    participant DB as Fenced Storage Server

    C1->>LS: CreateSession(ttl=10s)
    LS->>RF: Replicate Session
    RF-->>LS: Quorum ACK
    LS-->>C1: session_id="S1"

    C1->>LS: Acquire(key="doc-1", session="S1")
    LS->>LS: Assign fencing_token = 33 (Raft log_index)
    LS->>RF: Replicate LockEntry(S1, token=33)
    RF-->>LS: Quorum ACK
    LS-->>C1: Acquired(token=33, ttl=10s)

    Note over C1: Client A hits 15s Stop-The-World GC Pause!<br/>Session S1 expires at t=10s!

    LS->>LS: Reaper expires S1 at t=10s
    C2->>LS: Acquire(key="doc-1", session="S2")
    LS->>RF: Replicate LockEntry(S2, token=34)
    RF-->>LS: Quorum ACK
    LS-->>C2: Acquired(token=34)

    C2->>DB: Write(val="B", token=34)
    DB->>DB: 34 > max_seen(0) -> OK, set max_seen=34
    DB-->>C2: 200 OK

    Note over C1: Client A wakes up from GC pause,<br/>still thinks its lock is valid!
    C1->>DB: Write(val="A", token=33)
    DB->>DB: 33 < max_seen(34) -> REJECT!
    DB-->>C1: 409 StaleFencingTokenError
```

---

## 5. Deep Dive #1: Leases, Time, GC Pauses & Fencing Tokens (19–27 min)

This is the **#1 area interviewers probe**. You must nail every nuance here.

### 5.1 Why Leases Alone CANNOT Guarantee Mutual Exclusion
Suppose Client A acquires a 10-second lease at `t = 0`:
1. At `t = 2s`, Client A checks `if time.now() < lease_expires_at:` $\to$ **True!**
2. Immediately after that `if` statement (before the HTTP/DB write leaves Client A's NIC), Client A suffers a **15-second JVM GC pause**, VM live-migration freeze, CPU starvation, or packet delay in the network switch.
3. At `t = 10s`, the Lock Server's lease expires. Client B acquires the lock at `t = 11s` and writes `"B"` to Storage.
4. At `t = 17s`, Client A wakes up and finishes sending its buffered write `"A"` to Storage—**silently overwriting `"B"` and corrupting state!**

> **Key Lesson:** Even if clocks were 100% perfectly synchronized across all machines, **process pauses and asynchronous network delays** between checking the lease and executing the side effect break mutual exclusion.

### 5.2 How Fencing Tokens Solve the Zombie Writer Problem
- Every time the Lock Server grants an exclusive lock, it issues a **monotonically increasing `fencing_token`** (e.g., `33`, then `34`, never reused or decremented).
- In a Raft/Paxos-backed lock server, the **Raft `log_index`** (or `(term, log_index)` / ZooKeeper `zxid` / etcd `mod_revision`) is **naturally monotonic** across crashes and leader failovers!
- The client includes `fencing_token` in every request to the downstream resource (DB, object store, file server).
- The resource maintains `last_accepted_token` per protected resource and **atomically rejects** any write where `incoming_token < last_accepted_token` (or `<=` if strictly one write per token, though usually a single lock holder performs *multiple* writes with the *same* `fencing_token`, so `incoming_token < max_seen_token` is rejected while `incoming_token == max_seen_token` is allowed!).

> **Subtle Edge Case — Multiple Writes Under One Lease!**
> Make sure to state this explicitly in the interview:
> *"Does the storage server reject `token <= max_seen` or `token < max_seen`?"*
> - If a lock holder performs **multiple writes** while holding `token = 34` (e.g., read-modify-write step 1, step 2), using `<=` would block its own second write!
> - Therefore, storage rejects **`token < max_seen_token`** (and updates `max_seen_token = max(max_seen_token, token)`).
> - *Wait:* What if Client A (`token = 33`) paused *after* Client B (`token = 34`) started, and Client B already wrote once with `34`? `max_seen_token` is `34`, so `33 < 34` is **rejected**!
> - *Wait:* What if Client B (`token = 34`) has **NOT** written to storage yet, and Zombie A (`token = 33`) arrives first? If storage hasn't seen `34`, it accepts `33`—**wait!** Is that safe?
>   - **If Client B hasn't read/written yet:** Client A's write is logically ordered *before* Client B's lock usage (like a delayed packet that happened to arrive before B acted)—B will read A's committed state when B starts!
>   - **Even stronger (Read-Fence / Barrier):** Client B can send a **`Fence(token=34)`** (or read with `token=34`) to Storage *before* reading state, immediately advancing `max_seen_token` to `34` and sealing out `33` **before B even reads**! That guarantees strict serializability.

### 5.3 Why Naive Redis `SET NX PX` & Redlock Fail Correctness
- **Single-node Redis `SET key val NX PX 10000`:**
  1. Async replication to replica $\implies$ primary crashes before replicating lock $\implies$ replica promotes without the lock $\implies$ **two clients hold the lock simultaneously!**
  2. No monotonic fencing token (random UUID `val` only prevents releasing someone else's lock, **not** zombie writes to Storage!).
- **Redlock (`N = 5` independent Redis masters):**
  1. Still lacks a global monotonic fencing token (since masters don't run consensus, tokens can diverge or repeat across nodes).
  2. Relies on **wall-clock timing assumptions**: if a node reboots without AOF fsync or NTP steps a clock forward/backward, two clients can acquire quorums simultaneously.
- **Verdict:** Use **Redis** only for *efficiency* locks. Use **Raft/Paxos (etcd / ZooKeeper / Chubby)** + **Fencing Tokens** for *correctness* locks.

### 5.4 Clock Discipline & Asymmetric Lease Margins
How should server and client track lease TTLs?
1. **Always use Monotonic Clocks (`CLOCK_MONOTONIC` / `time.monotonic_ns()`), NEVER Wall Clocks (`CLOCK_REALTIME`)!**
   - Wall clocks jump backward/forward due to NTP steps or leap seconds, causing premature lease expiration or immortal locks.
   - Measure elapsed time (`now_mono - acquired_mono >= ttl_ms`).
2. **Asymmetric Safety Margin (Client Expires Early, Server Expires Late):**
   - Server grants `ttl = 10s`.
   - Client SDK considers the lease expired at `ttl - safety_margin` (e.g., `10s - 2s = 8s` or `0.8 * ttl`), accounting for worst-case clock drift rate (`~200 ppm`) and RTT variance.
   - Server adds a small `grace_period` (e.g., `+500 ms`) on failover before declaring leases dead.
   - Client triggers background renewal at **`ttl / 3`** (e.g., every `3.3s` for a `10s` lease), allowing 2 retries before its local safety deadline!

---

## 6. Deep Dive #2: Consensus, Session Multiplexing & Herd Control (27–35 min)

### 6.1 Raft Consensus & Linearizable Reads / Leader Leases
Inside each Lock Partition (`3` or `5` nodes):
- **Write Path (`Acquire`, `Release`, `CreateSession`):**
  - Goes to the Raft Leader $\to$ appended to WAL $\to$ replicated to a majority quorum ($\lfloor N/2 \rfloor + 1$) $\to$ **ONLY AFTER commit quorum** is the state machine updated and the `fencing_token` (`raft_log_index`) returned to the client.
  - *Why wait for commit?* If the leader returned `token = 33` before replication and immediately crashed, the new leader wouldn't know `33` was issued and could issue `33` again!
- **Read Path (`CheckLock`):**
  - Stale follower reads or unverified leader reads violate linearizability if the old leader was partitioned!
  - Use **ReadIndex** (leader sends lightweight heartbeat round to confirm it is still leader before serving read) or **Leader Lease** (bounded by `election_timeout / (1 + max_clock_drift)` so followers cannot elect a new leader while the lease is active).

### 6.2 Session Multiplexing (Chubby / etcd Lease Pattern)
- Instead of attaching TTLs independently to every lock, clients create **one Session** (`session_id`) and attach many locks to it.
- **Benefits:**
  1. **100x fewer heartbeats** (O(clients) instead of O(locks)).
  2. **Atomic Crash Cleanup:** When a microservice pod dies (`SIGKILL` / OOM), its single session times out and **all** locks held by that pod are atomically released and their WaitQueues woken up in one operation!
  3. **Explicit Session Revocation Callback (`LeaseLost`):** If the SDK fails to renew before `local_deadline`, it fires a `LeaseLost` hook so the application aborts in-flight work immediately.

### 6.3 Eliminating the Thundering Herd (`WaitQueue` Design)
Suppose 5,000 workers try to acquire a single hot lock (`"daily-billing-run"`):
- **Bad #1 (Client Polling):** 5,000 clients retry `Acquire` every 100ms $\to$ 50,000 QPS DoS against the Raft leader.
- **Bad #2 (Naive Broadcast Watch):** `Watch(key)` wakes up all 5,000 clients on `Release` $\to$ all 5,000 simultaneously send `Acquire` $\to$ 4,999 fail and re-watch!
- **Good (ZooKeeper Sequential Ephemeral / Server-Side FIFO WaitQueue):**
  - Server maintains an ordered `WaitQueue` per lock key (`[W1, W2, W3, ...]`).
  - When the lock is released/expired, the server **pops only the head waiter `W1`** (or grants it directly / signals only `W1`'s gRPC stream to wake up!).
  - Result: **O(1) wakeups per release**, strict FIFO fairness, zero thundering herd!

### 6.4 Horizontal Sharding & Hot-Lock Mitigation
- **Sharding:** Consistent hashing (or static range partitioning) maps `hash(lock_key) % num_partitions` to one of `P` Raft groups.
  - *Trade-off on Fencing Tokens:*
    - **Per-Partition / Per-Key Token:** Scales horizontally with zero cross-shard coordination (each shard's Raft `log_index` is strictly increasing for all keys on that shard!).
    - **Global Monotonic Token:** Requires a centralized sequencer (bottleneck). Almost always unnecessary—downstreams store `last_token` *per resource*, so **per-key / per-shard monotonic tokens** are strictly sufficient!
- **Hot-Lock Mitigation:**
  - Exponential backoff + jitter if wait queue exceeds `max_waiters` (`429 TooManyWaiters`).
  - **Lock Striping / Sharded Locks** in application design (e.g., instead of locking `"inventory"`, lock `"inventory:shard_0..15"`).
  - **Chubby Client-Side Read Caching:** For mostly-read configuration locks, clients cache the lock value with invalidation pushed before mutations proceed.

---

## 7. Deep Dive #3: Advanced Lock Semantics (35–38 min)

1. **Reentrant Locks:**
   - What if Function A acquires `"order-1"` and calls Function B (same process/thread) which also acquires `"order-1"`? Without reentrancy, it **self-deadlocks**!
   - Solution: Key ownership by `(session_id, owner_token)` where `owner_token` identifies the local thread/coroutine/task. Increment `reentrant_count` on repeat `Acquire` (returning the **same** `fencing_token`); decrement on `Release`; only unlock when `reentrant_count == 0`.
2. **Shared (Read) vs. Exclusive (Write) Locks + Writer Starvation:**
   - Multiple readers can hold `SHARED` mode concurrently.
   - *Trap:* If readers keep arriving while a writer is waiting in the queue, the writer **starves forever**!
   - *Fix:* In our FIFO `WaitQueue`, if **any `EXCLUSIVE` writer is waiting ahead in the queue**, new incoming `SHARED` readers **must queue behind the waiting writer** (rather than jumping ahead onto the active read lock).
3. **Deadlock Avoidance:**
   - Distributed deadlock detection (wait-for graphs across shards) is expensive and fragile.
   - Standard production rules: **(a)** Acquire locks in **canonical lexicographical key order** (`"acct-1"` before `"acct-2"`), **(b)** always use bounded `wait_timeout_ms`, and **(c)** bounded lease TTLs break indefinite deadlocks.
4. **Multi-Region Deployments:**
   - Running a single Raft quorum across US-East, EU-West, and AP-South adds `~150–250 ms` WAN RTT per `Acquire`.
   - Prefer **regional lock clusters** (`home_region` routing per tenant/resource) so 99% of lock ops stay `< 5 ms` within one region.

---

## 8. Low-Level Design (LLD) (38–43 min)

### Class Diagram

```mermaid
classDiagram
    class ClockSource {
        <<interface>>
        +now_ms() int
    }
    class SimulatedMonotonicClock {
        -int _now_ms
        +now_ms() int
        +advance(delta_ms) int
    }

    class ClientSession {
        +str session_id
        +str client_id
        +int ttl_ms
        +int expires_at_mono_ms
        +Set~str~ held_keys
    }

    class LockEntry {
        +str lock_key
        +LockMode mode
        +int last_fencing_token
        +Dict~str, HolderState~ holders
        +Deque~Waiter~ wait_queue
        +has_waiting_writer() bool
    }

    class LockPartition {
        -int partition_id
        -int _term
        -int _log_index
        -ClockSource _clock
        -Dict~str, ClientSession~ _sessions
        -Dict~str, LockEntry~ _locks
        +create_session(client_id, ttl_ms) ClientSession
        +renew_session(session_id) ClientSession
        +acquire(lock_key, session_id, owner_token, mode, reentrant, wait_timeout_ms) AcquireResult
        +release(lock_key, session_id, owner_token, fencing_token) ReleaseResult
        +reap_expired() int
    }

    class ShardedLockService {
        -List~LockPartition~ _partitions
        -int _num_partitions
        +route_partition(lock_key) LockPartition
        +acquire(...) AcquireResult
        +release(...) ReleaseResult
        +reap_all() int
    }

    class FencedResourceStorage {
        -Dict~str, ResourceRecord~ _records
        +fence(resource_id, fencing_token) int
        +write(resource_id, value, fencing_token) ResourceRecord
        +read(resource_id) ResourceRecord
    }

    class LockClient {
        -ShardedLockService _service
        -ClockSource _clock
        -int _safety_margin_ms
        +acquire_lock(lock_key, mode, ...) HeldLock
        +is_locally_valid(held_lock) bool
        +release_lock(held_lock) bool
    }

    SimulatedMonotonicClock ..|> ClockSource
    LockPartition --> ClockSource
    LockPartition *-- ClientSession
    LockPartition *-- LockEntry
    ShardedLockService *-- LockPartition
    LockClient --> ShardedLockService
    LockClient --> ClockSource
```

### Design Patterns & Concurrency Highlights
1. **Session Multiplexing Pattern (`ClientSession` -> `Set[lock_key]`):** Heartbeat renewal updates `session.expires_at_mono_ms` in $O(1)$ time, while expiration iterates only that session's `held_keys`—scaling cleanly to millions of locks.
2. **Thread-Safe Partition Isolation (`threading.RLock` per `LockPartition`):** Each shard owns its own lock and monotonic `_log_index`, eliminating global contention across partitions.
3. **Event-Driven Herd-Free Waiters (`threading.Condition` / per-waiter `threading.Event`):** Each blocked waiter creates its own `threading.Event`. When `release` or `reap_expired` frees the lock, it directly transfers ownership (and increments `_log_index`) to the head waiter(s) and calls `waiter.event.set()`, waking **only** the winning waiter(s)!
4. **Defensive Client Margin (`safety_margin_ms`):** `LockClient.is_locally_valid()` checks `now_ms < expires_at_mono_ms - safety_margin_ms` before issuing downstream RPCs, failing fast locally on stalled heartbeats.

> **Reference Implementation:** See [distributed_locking_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/distributed_locking_lld.py) for a complete, runnable Python implementation covering `LockPartition` (Raft term + `log_index` fencing tokens, Session Multiplexing, Reentrancy, RW locks with writer-starvation prevention, Herd-Free `WaitQueue`, and TTL reaper), `ShardedLockService`, `FencedResourceStorage`, `LockClient` with background auto-renewal, and a full concurrency & zombie-writer test suite.

---

## 9. Edge Cases & Rapid-Fire Tricky Follow-ups (43–45 min)

1. **Q: "What if the Raft leader generates `fencing_token = 42` and crashes BEFORE replicating it to a quorum?"**
   - *A:* The leader **never returns the token to the client until after Raft quorum commit**! If it crashes before commit, the client times out and retries against the new leader, and the uncommitted entry `42` is discarded (or overwritten at the same index in the new `term`, where `(term, index)` or monotonic `index` strictly increases on commit).
2. **Q: "What if the downstream resource is a legacy third-party API (e.g., Stripe or S3) that does NOT accept a `fencing_token`?"**
   - *A:* Two production workarounds:
     1. **Idempotency Keys + Conditional Writes:** For S3/DynamoDB, use `If-Match` / conditional put (`attribute_not_exists` or `version = expected_version`). For Stripe, derive an `idempotency_key` from the task/fencing state.
     2. **Fencing Proxy / Sidecar:** Put a lightweight stateful gateway in front of the legacy API that checks `fencing_token >= max_seen_token` before forwarding. (Note: a tiny race window still exists between the proxy and the external API, so prefer native resource support wherever possible.)
3. **Q: "Where does the Storage Server keep `last_accepted_token` so it doesn't reset on DB reboot?"**
   - *A:* **It MUST be persisted durably in the same atomic transaction/WAL record as the data mutation itself!** If `max_seen_token` is only kept in RAM and the DB restarts, it resets to `0` and a delayed zombie packet could sneak through after reboot!
4. **Q: "Why is a session bound to the *partition* in your LLD, whereas in practice a client holds locks across *multiple* shards?"**
   - *A:* Great catch! In a multi-shard lock service (like multi-Raft etcd or Chubby), either:
     1. Each shard maintains its own lightweight session per client (the client SDK multiplexes heartbeats per shard—still only ~16 heartbeats total instead of 100k!), **OR**
     2. A dedicated **Session / Lease Authority** shard tracks sessions and pushes revocation tombstones to lock shards (at the cost of an extra cross-shard hop on acquire). Per-shard client sessions (Option 1) are simpler, CP-safe, and avoid cross-shard distributed transactions!
5. **Q: "What happens if a client's `Release()` RPC arrives late, AFTER its lease already expired and someone else acquired the lock?"**
   - *A:* Every `Release` carries `(session_id, owner_token, fencing_token)`. The server checks that `holder.fencing_token == fencing_token` (and `holder.session_id == session_id`) before deleting! A stale `Release` is safely ignored as a no-op and **never** releases Client B's lock.
6. **Q: "Can a single lock key scale to 50,000 acquisitions/sec?"**
   - *A:* No—by Amdahl's Law, a single exclusive lock serializes all 50,000 operations on one Raft group leader (`~15k` ops/s max, and even less if critical sections hold the lock for `1 ms` $\implies$ `1,000` ops/s max!). You must **shard the resource key** (e.g., `inventory:item-123:bucket-0..15`) or redesign with optimistic concurrency control (CAS) instead of pessimistic locking.
