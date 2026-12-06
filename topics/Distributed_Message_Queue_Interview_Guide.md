# Distributed Message Queue — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Distributed Message Queue** (Kafka / Pulsar style: **Partitions**, **Offsets**, **Delivery Guarantees**) end-to-end—covering **HLD**, **storage & replication internals**, **exactly-once semantics**, and **clean LLD**—without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Positioning** | Functional (`produce`, `consume`, `commitOffset`, consumer groups, retention/replay), Non-functional (millions of msgs/s, low latency, durability, horizontal scale), **Log-based (Kafka) vs Queue-based (RabbitMQ/SQS)** framing. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | Ingress/egress throughput (e.g., 500k–1M msg/s $\rightarrow$ 500 MB/s–1 GB/s), 7-day retention storage with $RF=3$, NIC & broker sizing, partition count math. |
| **09–13 min** | **3. API Design & Data Model** | `send(topic, key, value, acks)`, `poll(max_records, timeout)`, `commitSync(offsets)`, `seek(partition, offset)`; `Record`, `Topic`, `Partition`, `Segment`, `ConsumerGroup`. |
| **13–20 min** | **4. HLD & Request Flow** | Architecture diagram (Producers, Brokers, Metadata Quorum/KRaft, Consumers); **Pull vs Push**; full Write Path (`acks=all`, ISR, High Watermark) & Read Path (zero-copy). |
| **20–27 min** | **5. Deep Dive #1: Partitions & Consumer Groups** | Key hashing & hot-key skew; Leader/Follower + **ISR + High Watermark + Leader Epoch**; Consumer Group assignment (Range, Sticky, Cooperative) & zombie fencing. |
| **27–33 min** | **6. Deep Dive #2: Offsets & Storage Engine** | Append-only **Segmented Log** (`.log`, `.index`, `.timeindex`); sequential I/O + OS Page Cache + `sendfile()` **zero-copy**; `__consumer_offsets` & Log Compaction. |
| **33–39 min** | **7. Deep Dive #3: Delivery Guarantees** | **At-Most-Once**, **At-Least-Once**, and **Exactly-Once Semantics (EOS)**: Idempotent Producer `(PID, epoch, seq)`, 2PC Transactions (`__transaction_state`), Idempotent Consumer / Outbox. |
| **39–43 min** | **8. LLD (Low-Level Design)** | Class diagram + core classes: `PartitionLog`, `SparseIndex`, `Broker`, `Producer`, `ConsumerGroupCoordinator`, `PartitionAssignor` (Strategy), `IdempotencyTracker`. |
| **43–45 min** | **9. Edge Cases & Rapid-Fire Q&A** | Poison pills (DLQ), unclean leader election, Kafka vs RabbitMQ vs Pulsar vs SQS, rapid-fire follow-ups. |

---

## 1. Requirements & Scope Clarification (00–05 min)

### Functional Requirements (FR)
1. **Topics & Partitions:** Producers publish messages to named **topics** split into multiple ordered **partitions**.
2. **Pub/Sub + Point-to-Point Semantics:**
   - **Consumer Groups:** Within a group, each partition is consumed by *at most one* consumer (work-queue / load balancing).
   - **Broadcast across groups:** Multiple consumer groups independently read the *same* topic from their own offsets (pub/sub).
3. **Ordering Guarantee:** Strict FIFO ordering **within a partition** (typically keyed by `user_id` or `order_id`). Global ordering across all partitions is *not* required (would destroy horizontal write scaling).
4. **Offsets & Replayability:** Messages are persisted for a configurable retention period (e.g., 7 days); consumers track their **offset** and can **seek/replay** older messages.
5. **Configurable Delivery Guarantees:** Support **At-Most-Once**, **At-Least-Once**, and **Exactly-Once** processing/semantics.

### Non-Functional Requirements (NFR)
1. **High Throughput:** Support **500K–1M+ messages/sec** sustained ingress and **2–3x** egress fan-out.
2. **Low End-to-End Latency:** `p99 < 10–20 ms` for produce + consume under normal load.
3. **High Durability & Availability:** Zero data loss on single/AZ broker failure (`acks=all`, $RF = 3$). Survive broker crashes with automated leader failover.
4. **Horizontal Scalability:** Scale storage, throughput, and consumer parallelism linearly by adding partitions and brokers.

### Architectural Positioning (Say This Early!)
- **Smart Broker / Dumb Consumer (RabbitMQ/SQS):** Broker tracks per-message ACKs, deletes on ACK, supports arbitrary routing/priority queues, but struggles at million-msg/sec replayable streams.
- **Dumb Broker / Smart Consumer — Distributed Commit Log (Kafka/Pulsar):** Broker writes sequentially to an **immutable append-only log**; consumers pull by **offset** and commit checkpoints. This unlocks sequential disk I/O, zero-copy reads, fan-out without data duplication, and time-travel replay.

> **Interview Tip — Ask 3 crisp clarifying questions, then lock defaults:**
> *"1) Do we need replayable stream semantics with partitioned ordering (Kafka-style), or per-message priority/delayed queues (SQS/RabbitMQ)? 2) What is our target throughput and retention window (e.g., 500k msg/s, 7 days)? 3) Do we need At-Least-Once by default with optional Exactly-Once for critical topics?"*
> *(Lock defaults: Kafka-style partitioned log, 500K msg/s avg / 1M peak, 1 KB avg message, 7-day retention, $RF=3$, per-partition ordering, EOS supported.)*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

Keep numbers clean so you can compute them live in 60–90 seconds:

### Throughput & Bandwidth
- **Average Ingress:** **500,000 messages/sec**, average message size = **1 KB** (payload + headers/metadata):
  $$\text{Avg Ingress} = 500{,}000 \times 1\text{ KB} = \mathbf{500\text{ MB/s}}$$
  $$\text{Peak Ingress (2x)} = 1{,}000{,}000 \times 1\text{ KB} = \mathbf{1\text{ GB/s}}$$
- **Replication Traffic ($RF = 3$):** Each leader replicates writes to 2 followers:
  $$\text{Internal Replication Bandwidth} = 500\text{ MB/s} \times 2 = \mathbf{1\text{ GB/s}} \quad (\mathbf{2\text{ GB/s}}\text{ peak})$$
- **Consumer Egress:** Assume average **3 consumer groups** reading each topic:
  $$\text{Avg Egress} = 500\text{ MB/s} \times 3 = \mathbf{1.5\text{ GB/s}} \quad (\mathbf{3\text{ GB/s}}\text{ peak})$$

### Storage Capacity (7-Day Retention)
- Daily raw data at 500 MB/s avg:
  $$500\text{ MB/s} \times 86{,}400\text{ s/day} = 43{,}200{,}000\text{ MB/day} \approx \mathbf{43.2\text{ TB/day}}$$
- 7-day raw data:
  $$43.2\text{ TB} \times 7 \approx \mathbf{302\text{ TB}}$$
- With Replication Factor **$RF = 3$** and ~15% index/overhead headroom:
  $$\text{Total Cluster Disk} \approx 302\text{ TB} \times 3 \approx \mathbf{906\text{ TB}} \approx \mathbf{1\text{ PB}}$$
  *(Note: Compression like LZ4/Zstd typically cuts text/JSON payload size by 2–4x, reducing this to ~250–450 TB in practice.)*

### Broker & Partition Sizing
- Assume each broker has **10 Gbps NIC** (~1.25 GB/s theoretical, **~600 MB/s** safe usable bandwidth) and **24 TB NVMe/SSD** (usable ~20 TB):
  - **By Storage:** $1{,}000\text{ TB} / 20\text{ TB} = \mathbf{50\text{ brokers}}$.
  - **By Network (Peak):** Total cluster wire I/O = $1\text{ GB/s (in)} + 2\text{ GB/s (repl)} + 3\text{ GB/s (out)} = 6\text{ GB/s}$. Across 50 brokers $\rightarrow \mathbf{120\text{ MB/s/broker}}$ (very healthy 20% NIC utilization, safe even during rack failure or catch-up storms).
- **Partition Count Rule of Thumb:**
  $$\text{Partitions} = \max\left(\frac{\text{Target Throughput}}{\text{Single-Partition Write Rate}},\ \frac{\text{Target Throughput}}{\text{Single-Consumer Read Rate}}\right)$$
  - If 1 consumer processes ~10 MB/s and a topic gets 100 MB/s, you need at least **10 partitions** (commonly round to **12 or 24** for clean divisibility across consumers).

---

## 3. API Design & Core Data Model (09–13 min)

### Producer, Consumer & Admin APIs (gRPC / Binary TCP Protocol)
```text
// 1. Admin / Metadata
createTopic(topic: string, num_partitions: int, replication_factor: int, retention_ms: long) -> Status
getClusterMetadata(topics: List<string>) -> Map<PartitionId, BrokerEndpoint>

// 2. Producer (batched on client before network send)
produce(
    topic: string,
    partition: int,
    acks: enum { NONE = 0, LEADER = 1, ALL = -1 },
    producer_id: long,          // For idempotency / EOS
    producer_epoch: short,
    first_sequence: int,
    records: List<Record>
) -> ProduceResponse { base_offset: long, error_code: ErrorCode }

// 3. Consumer & Group Coordination
joinGroup(group_id: string, member_id: string, topics: List<string>) -> Assignment
heartbeat(group_id: string, generation_id: int, member_id: string) -> RebalanceFlag
fetch(topic: string, partition: int, offset: long, max_bytes: int, isolation_level: READ_UNCOMMITTED | READ_COMMITTED) -> List<Record>
commitOffset(group_id: string, generation_id: int, offsets: Map<(topic, partition), long>) -> Status
```

### On-Wire & On-Disk Record Format
```text
Record {
    offset:      int64    // Monotonic per-partition ID (0, 1, 2, ...)
    timestamp:   int64    // Event or broker append timestamp (ms)
    crc32:       uint32   // Integrity checksum (detects bit rot / corruption)
    attributes:  uint8    // Compression codec (LZ4/Zstd), timestamp type, control-batch flag
    producer_id: int64    // -1 if non-idempotent
    seq_num:     int32    // Per-(producer_id, partition) monotonic sequence
    key:         bytes    // Optional; used for partition hashing & log compaction
    value:       bytes    // Opaque payload
    headers:     Map<string, bytes>
}
```
> **Pro Tip:** Mention **RecordBatch**! Producers and brokers compress and store a *batch* of records together (sharing `base_offset`, `producer_id`, `base_sequence`, and `crc`), boosting compression ratios and amortizing network/disk syscall overhead.

---

## 4. High-Level Design (HLD) & End-to-End Flow (13–20 min)

### System Architecture
```text
                     +----------------------------------+
                     |   Metadata Quorum (KRaft / Raft) |
                     |  - Cluster topology & Brokers    |
                     |  - Topic/Partition -> Leader/ISR |
                     +----------------+-----------------+
                                      | Metadata Watch / Heartbeats
       +------------------------------+------------------------------+
       |                              |                              |
       v                              v                              v
+------+-------+               +------+-------+               +------+-------+
|   Broker 1   |  Replicate    |   Broker 2   |  Replicate    |   Broker 3   |
| [P0 Leader]  +-------------->| [P0 Follower]|<--------------+ [P1 Leader]  |
| [P1 Follower]|<--------------+ [P2 Leader]  +-------------->| [P2 Follower]|
+------+-------+               +------+-------+               +------+-------+
       ^                              ^                              ^
       | produce()                    | fetch() / commitOffset()     | fetch()
+------+-------+               +------+-------+               +------+-------+
|  Producer A  |               | Consumer G1  |               | Consumer G2  |
| (Batch+Hash) |               | (Pull Loop)  |               | (Pull Loop)  |
+--------------+               +--------------+               +--------------+
                                      |
                                      v
                        [ __consumer_offsets topic ]
                     (Group Coordinator lives on Broker)
```

### Why Pull-Based Consumers (Instead of Broker Push)?
1. **Natural Backpressure:** Slow consumers are *never* overwhelmed; they pull `max_records` only when ready.
2. **Aggressive Batching:** Consumers can accumulate and fetch 1 MB batches at once instead of receiving 1 message at a time.
3. **Long Polling (`max_wait_ms`):** Eliminates busy-polling waste when the topic is idle—broker holds the `fetch()` request until `min_bytes` accumulate or `max_wait_ms` expires.
4. **Stateless Broker Reads & Replay:** Consumers control their own `offset` and can `seek()` backward anytime.

### End-to-End Write Path (`acks = all`)
1. **Route:** Producer caches topic metadata (`Topic/Partition -> Leader Broker`). Computes `partition = hash(key) % P` (or sticky/round-robin if `key == null`).
2. **Buffer & Batch:** Producer accumulates records per partition into a `RecordBatch` (flushes on `batch_size` e.g. 16 KB or `linger_ms` e.g. 5 ms).
3. **Leader Append:** Leader broker validates CRC & `(producer_id, epoch, seq_num)`, assigns monotonic offsets, and appends to its local `.log` segment (in OS Page Cache; optionally `fsync`).
4. **Replicate to ISR:** Followers continuously issue `fetch()` to the Leader. When followers append the batch and send their next `fetch(offset = LEO)`, the Leader knows they received up to `offset - 1`.
5. **Advance High Watermark (HW):** Once *all* replicas in the **ISR (In-Sync Replicas)** reach offset $X$, the Leader advances `HW = X` (provided `min.insync.replicas` e.g. 2 is satisfied).
6. **ACK:** Leader responds `OK(base_offset)` to the Producer.

### End-to-End Read Path
1. **Group Join:** Consumer contacts the **Group Coordinator** broker (chosen via `hash(group_id) % 50` on `__consumer_offsets`), receives assigned partitions.
2. **Fetch Committed Offset:** Consumer loads its last committed offset `next_offset` from the coordinator (or starts from `earliest`/`latest`).
3. **Pull from Leader:** Consumer calls `fetch(partition, offset=next_offset)` directly on that partition's **Leader Broker** (or closest follower in geo-distributed setups).
4. **Visibility Rule:** Broker **only exposes messages with `offset <= High Watermark`** (and `<= Last Stable Offset` if `READ_COMMITTED`). Unreplicated tail messages are hidden so consumers never read data that could vanish on leader failover!
5. **Process & Commit:** Consumer processes batch and calls `commitOffset(next_offset + N)`.

---

## 5. Deep Dive #1: Partitions, Replication & Consumer Groups (20–27 min)

### A. Partitioning & Hot-Key Mitigation
- **Keyed Routing:** `murmur2(key) % num_partitions` ensures all events for `order_123` hit the same partition $\rightarrow$ strict per-entity ordering.
- **Null-Key Routing:** Use **Sticky Partitioning** (fill an entire batch for one partition before switching) rather than per-message round-robin, improving batch compression and latency.
- **Hot Partition Problem:** What if `user_id = celebrity` generates 40% of traffic?
  - *Mitigation 1 (Key Salting):* Append random suffix `key + "#" + (rand % K)` (e.g., `K=4`) when strict global key order can relax into sub-streams, or aggregate downstream.
  - *Mitigation 2 (Two-Stage Processing):* Partition randomly in Stage 1 for stateless pre-aggregation/filtering, then re-key in Stage 2.
- **Partition Scaling Gotcha:** Increasing `num_partitions` from $P$ to $P'$ changes `hash(key) % P'`, breaking ordering for existing keys during transition! *Solution:* Over-partition slightly up front, or only use new partitions for new keys / migrate topics.

### B. Replication: ISR, High Watermark & Leader Epoch
- **LEO (Log End Offset):** Next offset to be written at a replica.
- **ISR (In-Sync Replicas):** Subset of replicas caught up within `replica.lag.time.max.ms` (e.g., 30s). If a follower stalls (GC pause, disk slowdown), the Leader drops it from ISR so it doesn't stall `acks=all` producers.
- **HW (High Watermark):** Highest offset replicated to *every* replica in the ISR. Consumers can only read `< HW`.
- **Why Leader Epoch Matters (Classic Staff+ Detail!):**
  - Relying solely on `HW` during rapid leader switches can cause **log truncation / data loss or divergence** (because followers only learn the new `HW` on the *next* fetch round-trip).
  - Each leadership term gets a monotonic **`leader_epoch`**. Each record stores `(leader_epoch, offset)`. On failover, followers query the new leader for `EpochEndOffset(epoch)` before truncating—preventing divergent logs without data loss.

### C. Consumer Groups & Rebalancing
```text
Topic T (4 Partitions: P0, P1, P2, P3)
   |
   +---> Group A (2 consumers: C1, C2)  --> C1: [P0, P1], C2: [P2, P3]  (Load Balanced)
   +---> Group B (4 consumers: C3..C6)  --> 1 partition each            (Max Parallelism)
   +---> Group C (5 consumers: C7..C11) --> C11 sits IDLE!              (#Consumers <= #Partitions)
```
- **Partition Assignment Strategies:**
  1. **Range:** Contiguous blocks per topic; good for co-partitioned joins, can skew across many topics.
  2. **RoundRobin:** Even spread across all topics.
  3. **Cooperative Sticky (Modern Best Practice):** Minimizes partition movement on rebalance AND avoids "stop-the-world" revocations—consumers keep reading unaffected partitions while only reassigned partitions transfer incrementally over two short rounds.
- **Split-Brain / Zombie Consumer Prevention:**
  - Every rebalance increments a **`generation_id`**.
  - Consumer sends periodic `heartbeat()` on a background thread (`session.timeout.ms`), and must call `poll()` within `max.poll.interval.ms` (detects processing deadlocks).
  - If a stalled consumer wakes up later and tries `commitOffset(gen=4)` when the group is on `gen=5`, the coordinator rejects it with `ILLEGAL_GENERATION`!

---

## 6. Deep Dive #2: Offsets & Storage Engine (27–33 min)

### A. Why Append-Only Log > B-Tree for Queues
- Random disk writes/deletes in a B-Tree suffer $O(\log N)$ page splits and index churn.
- Sequential append-only writes achieve **hundreds of MB/s** (even on HDDs, and saturate NVMe without write amplification), while OS **Page Cache** serves hot tail reads directly from RAM!

### B. Segmented Log Architecture
A partition is a directory on disk split into fixed-size **Segments** (e.g., 1 GB max per segment):
```text
topic-orders-p0/
  ├── 00000000000000000000.log        # Raw RecordBatches starting at offset 0
  ├── 00000000000000000000.index      # Sparse offset index: (rel_offset: 4B, file_pos: 4B)
  ├── 00000000000000000000.timeindex  # Sparse time index: (timestamp: 8B, rel_offset: 4B)
  ├── 00000000000001048576.log        # Next segment starting at base_offset = 1,048,576
  └── 00000000000001048576.index
```
- **How `fetch(offset = 1,049,000)` Works in $O(\log S + \log I)$:**
  1. **Binary search** segment filenames (`base_offset`) $\rightarrow$ finds `00000000000001048576.log`.
  2. **Binary search** the memory-mapped **sparse `.index`** (an entry written every ~4 KB of log data) $\rightarrow$ finds largest `rel_offset <= 424` and its byte position `pos` in `.log`.
  3. **Sequential scan** in `.log` starting at `pos` until `offset == 1,049,000`.

### C. Zero-Copy Read Path (`sendfile()`)
- **Traditional Read:** Disk $\rightarrow$ Kernel Page Cache $\rightarrow$ User-space Broker Buffer $\rightarrow$ Kernel Socket Buffer $\rightarrow$ NIC (4 copies, 4 context switches).
- **Zero-Copy (`sendfile` / `transferTo`):** Disk $\rightarrow$ Kernel Page Cache $\rightarrow$ **DMA directly to NIC** (2 copies, zero user-space copies, 2 context switches!).
  - *Caveat to mention in interviews:* Zero-copy is bypassed if the broker must inspect/modify bytes on the fly—e.g., **TLS termination in broker** or **record format down-conversion** (modern Linux `ktls` can restore zero-copy!).

### D. Offset Storage & Log Compaction
- **`__consumer_offsets` Internal Topic:** Consumer offsets are stored as messages in a compacted internal topic (e.g., 50 partitions), keyed by `(group_id, topic, partition)` $\rightarrow$ `(offset, metadata, commit_ts)`.
  - Why? Reuses the same replication, partitioning, and failover engine as regular data!
- **Retention Policies:**
  1. **Time/Size Retention:** Drop entire old `.log` segments in $O(1)$ file unlink (never delete individual records in the middle!).
  2. **Log Compaction:** Background cleaner merges older segments, keeping **only the latest value per `key`** (and retaining delete tombstones `value = null` for `delete.retention.ms`). Essential for `__consumer_offsets` and CDC/state snapshots.

---

## 7. Deep Dive #3: Delivery Guarantees (33–39 min)

> **Crucial Principle:** Because of the **Two Generals' Problem**, true "exactly-once packet delivery" across an unreliable network is impossible. Instead, distributed queues achieve **Exactly-Once Semantics (EOS)** — meaning *each message takes effect once* via **Idempotency + Atomic Commits**.

| Semantic | Producer Config | Consumer Behavior | Failure Mode | Use Case |
| :--- | :--- | :--- | :--- | :--- |
| **At-Most-Once** | `acks=0`, no retries | Commit offset **before** processing | **Message Loss** if broker or consumer crashes | Metrics, clickstream logs, IoT telemetry |
| **At-Least-Once** | `acks=all`, retries enabled | Commit offset **after** processing | **Duplicates** if ACK lost or consumer crashes pre-commit | Standard microservices, alerts, emails (with idempotent handler) |
| **Exactly-Once (EOS)** | `enable.idempotence=true` + Transactions (`transactional.id`) | `read_committed` + atomic offset-in-txn (or DB dedup) | **No loss, no duplicates** (higher latency + coordination cost) | Financial ledgers, billing, stream-processing (`Kafka Streams`) |

### Deep Dive into Exactly-Once Semantics (3 Legs)

#### Leg 1: Idempotent Producer (Eliminates Producer-Retry Duplicates)
- **Problem:** Producer sends batch `seq=5`, leader commits it, but the `ACK` is lost on the network. Producer retries `seq=5` $\rightarrow$ duplicate in log!
- **Solution:**
  1. Broker assigns producer a unique **`ProducerID (PID)`** and **`epoch`** on init.
  2. Producer tags every batch per partition with a monotonically increasing **`seq_num`** (`0, 1, 2, ...`).
  3. Broker stores the last `5` `(seq_num, offset)` entries per `(PID, partition)` in memory/snapshot:
     - If `seq == expected_seq`: append and advance `expected_seq = seq + 1`.
     - If `seq < expected_seq`: **Duplicate!** Return `OK(original_offset)` without appending.
     - If `seq > expected_seq`: Reject with `OutOfOrderSequenceException` (data gap).
- **Zombie Producer Fencing:** If a new instance starts with the same `transactional.id`, the coordinator bumps `epoch = epoch + 1`. Any late request from the old zombie with `old_epoch` is rejected with `ProducerFencedException`!

#### Leg 2: Atomic Multi-Partition Transactions (2PC via Transaction Coordinator)
- Used in **Consume-Transform-Produce** pipelines (e.g., reading from `Topic A`, writing output to `Topic B`, and committing offset for `Topic A` atomically!).
- **Flow:**
  1. Producer registers `transactional.id` with the **Transaction Coordinator** (backed by compacted `__transaction_state` topic).
  2. Coordinator logs `BEGIN` (with `PID`, `epoch`, participating partitions).
  3. Producer writes records to `Topic B` AND sends `sendOffsetsToTransaction()` to write consumer offset to `__consumer_offsets` (both stay *uncommitted*).
  4. Producer calls `commitTransaction()`:
     - **Phase 1:** Coordinator writes `PREPARE_COMMIT` to `__transaction_state`. (Point of no return!)
     - **Phase 2:** Coordinator writes special **`COMMIT` control markers** into each participating partition of `Topic B` and `__consumer_offsets`.
  5. Consumers with `isolation.level = READ_COMMITTED` buffer uncommitted batches until seeing `COMMIT` (or discard on `ABORT`). Brokers cap reads at **LSO (Last Stable Offset)** — the first offset of any open transaction.

#### Leg 3: End-to-End EOS with External Databases (The Real-World Answer!)
- *Interviewer Trap:* "What if my consumer writes to Postgres/MySQL, not another Kafka topic?"
- Transactions inside the queue *cannot* span an external SQL DB without slow distributed 2PC (XA).
- **Standard Production Pattern — Idempotent Consumer + Outbox:**
  1. Keep queue in **At-Least-Once** mode.
  2. Consumer opens **one local DB transaction**:
     ```sql
     BEGIN;
       INSERT INTO processed_events(event_id) VALUES (:msg_id); -- PK/Unique constraint!
       -- If duplicate key error -> ROLLBACK & commit Kafka offset!
       UPDATE accounts SET balance = balance - 100 WHERE id = :user_id;
     COMMIT;
     ```
  3. Only *after* DB `COMMIT` succeeds, commit the consumer offset!
  - **Result:** Effectively-once business state without distributed 2PC!

---

## 8. Low-Level Design (LLD) (39–43 min)

Let's design clean, modular, SOLID classes you can whiteboard in 5 minutes (implemented in full in [distributed_message_queue_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/distributed_message_queue_lld.py)).

### Class Diagram
```text
+--------------------+         +-------------------------+
|     Producer       |         |  ConsumerGroupCoordinator|
+--------------------+         +-------------------------+
| - cluster: Cluster |         | - assignor: Assignor    |
| - pid, epoch       |         | - groups: Map<id, Group>|
| - seq_map          |         +------------+------------+
+---------+----------+                      |
          | produce(batch)                  | rebalance() / commit()
          v                                 v
+--------------------+         +-------------------------+
|      Cluster       |<>------>|         Broker          |
|  (Metadata/KRaft)  |         +-------------------------+
+--------------------+         | - partitions: Map<id, P>|
                               | - txn_coord: TxnCoord   |
                               +------------+------------+
                                            | owns
                                            v
                               +-------------------------+
                               |    PartitionReplica     |
                               +-------------------------+
                               | - log: SegmentedLog     |
                               | - isr: Set<BrokerId>    |
                               | - high_watermark: int   |
                               | - dedup: IdempotencyMap |
                               +------------+------------+
                                            |
                                            v
                               +-------------------------+
                               |      SegmentedLog       |
                               +-------------------------+
                               | - segments: List<Seg>   |
                               | - index: SparseIndex    |
                               +-------------------------+
```

### Key Design Patterns & Concurrency Choices
1. **Strategy Pattern (`PartitionAssignor`):** Plug in `RangeAssignor`, `RoundRobinAssignor`, or `StickyAssignor` cleanly inside `ConsumerGroupCoordinator`.
2. **Strategy Pattern (`PartitionRouter`):** `MurmurHashRouter` for keyed messages vs `StickyBatchRouter` for null keys.
3. **Segmented Log + Sparse Index (`SegmentedLog`, `LogSegment`):** Enforces immutable appends under a per-partition `RLock`, rolls over segments at `max_segment_bytes`, and resolves `offset -> record` via binary search.
4. **Idempotency State (`IdempotencyTracker`):** Bounded ring-buffer/LRU of last 5 sequence numbers per `(producer_id, epoch)` inside each partition leader—detecting duplicates in $O(1)$ and fencing zombie epochs.
5. **Transaction Coordinator (`TransactionCoordinator`):** Implements `BEGIN -> PREPARE_COMMIT -> COMMIT/ABORT` state machine with control markers and `LSO` (Last Stable Offset) filtering for `READ_COMMITTED` consumers.

---

## 9. Edge Cases, Trade-offs & Rapid-Fire Q&A (43–45 min)

### Critical Edge Cases to Proactively Mention
1. **Unclean Leader Election:** What if all ISR replicas die?
   - `unclean.leader.election.enable = false` (**CP-leaning, default**): Partition stays offline until an ISR member recovers (zero data loss).
   - `true` (**AP-leaning**): Out-of-sync follower becomes leader (high availability, **risks data loss**).
2. **Poison Pill / Slow Consumer Blocking a Partition:**
   - Because ordering is strict per partition, one malformed message crashing a consumer blocks the whole partition.
   - *Fix:* Catch deserialization/transient errors $\rightarrow$ retry topic with backoff $\rightarrow$ route to **Dead Letter Queue (DLQ)** after $N$ retries, then advance offset!
3. **Rebalance Storms ("Stop-the-World"):**
   - Triggered when heavy message processing exceeds `max.poll.interval.ms`.
   - *Fix:* Tune `max.poll.records`, offload heavy work carefully (or pause partition while async processing with bounded queue), use **Cooperative Sticky Assignor** + **Static Group Membership** (`group.instance.id`).
4. **Clock Skew:**
   - Never rely on wall-clock timestamps for ordering! Offsets are strictly monotonic integers assigned by the partition leader; timestamps are only best-effort metadata for `.timeindex`.

### System Comparison Matrix
| Feature | **Kafka / Redpanda** | **Apache Pulsar** | **RabbitMQ** | **AWS SQS** |
| :--- | :--- | :--- | :--- | :--- |
| **Model** | Partitioned Commit Log (Pull) | Segmented Log + BookKeeper (Compute/Storage split) | Smart Broker Queue (Push/Pull) | Managed Distributed Queue (Pull) |
| **Ordering** | Strict per partition | Strict per partition / Key_Shared | Per queue (single consumer) | Best-effort (Standard) or MessageGroupId (FIFO) |
| **Replayability** | Yes (days/weeks/forever) | Yes (tiered storage built-in) | No (deleted on ACK) | No (deleted on ACK) |
| **Throughput** | Millions msg/s | Millions msg/s | 50k–200k msg/s | Virtually unlimited (Standard) / 3k–70k (FIFO) |
| **EOS Support** | Idempotent + Transactions | Idempotent + Transactions | At-least-once (confirms) | Deduplication window (5 min) on FIFO |

### Rapid-Fire Interview Q&A
- **Q: Why does Kafka use its own KRaft (Raft) instead of ZooKeeper now?**
  - ZooKeeper was an external operational dependency and created a metadata bottleneck at ~200K+ partitions (single-leader reload on controller failover took minutes). KRaft embeds an event-sourced Raft metadata log directly inside brokers for millisecond failovers and millions of partitions.
- **Q: How do you handle delayed/scheduled messages (e.g., retry in 15 mins)?**
  - Commit logs don't support arbitrary per-message sleep. Use **tiered retry topics** (`retry-1m`, `retry-5m`, `retry-15m`) where a consumer pauses/sleeps until `now >= msg.timestamp + delay` (works because messages in each retry topic are ordered by enqueue time!), or use a dedicated Timing Wheel / RocksDB scheduler.
- **Q: Why can't we have 100 consumers on a 10-partition topic?**
  - Strict per-partition ordering requires at most 1 active consumer per partition within a consumer group; the extra 90 consumers sit idle. *(Exception: Pulsar's `Key_Shared` mode hashes keys *within* a single partition across multiple consumers while still preserving per-key order.)*
- **Q: What happens if a producer sends `acks=1` and the leader crashes immediately?**
  - The producer gets `OK`, *before* followers replicated the record. When a follower becomes leader, that record is permanently lost. Always use `acks=all` + `min.insync.replicas=2` (with $RF=3$) for zero data loss.
