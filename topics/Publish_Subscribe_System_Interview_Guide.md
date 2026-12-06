# Publish-Subscribe System (Topics, Subscriptions, Fan-Out) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Distributed Publish-Subscribe System** (Google Cloud Pub/Sub / AWS SNS+SQS / Pulsar Pub-Sub style: **Topics**, **Independent Subscriptions**, **1-to-N Fan-Out**, **Push & Pull Delivery**, **Filtering**, **Ordering Keys**, and **Dead-Letter Topics**) end-to-end—covering **HLD**, **fan-out internals**, **slow-subscriber isolation**, and **clean LLD**—without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Framing** | Functional (`createTopic`, `subscribe`, `publish`, `pull`/`push`, `ack`/`nack`, filtering, DLT, replay), Non-functional (millions of deliveries/sec, sub-50ms fan-out, durability, slow-subscriber isolation), **Pub/Sub vs Point-to-Point Queue** framing. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | Publish QPS vs Fan-out Delivery QPS (e.g., 100k pub/s $\times$ 10 subs = 1M deliv/s), ingress vs egress bandwidth, metadata/ack state memory, retention disk sizing ($RF=3$), broker/router fleet sizing. |
| **09–13 min** | **3. API Design & Data Model** | Control Plane (`createTopic`, `createSubscription` with `filter`, `pushConfig`, `deadLetterPolicy`, `enableOrdering`) vs Data Plane (`publish`, `pull`, `streamingPull`, `ack`, `modifyAckDeadline`, `seek`). |
| **13–20 min** | **4. HLD & End-to-End Flow** | Control Plane (Metadata/Raft) vs Data Plane (Publish Routers, Storage Brokers, Fan-Out/Delivery Dispatchers); **Shared Log + Per-Sub Cursor vs Fan-Out-on-Write**; Publish $\rightarrow$ Fan-out $\rightarrow$ Ack lifecycle. |
| **20–27 min** | **5. Deep Dive #1: Fan-Out & Subscription State** | How 1 write fans out to $N$ subscriptions **without duplicating payloads**; **Competing Consumers** within a subscription; **Out-of-order ACKs** (Ack Cursor + Sliding Window Bitmap vs single Kafka offset); **Ack Leases & Deadlines**. |
| **27–33 min** | **6. Deep Dive #2: Push vs Pull, Flow Control & Slow Subscribers** | **Pull / StreamingPull** (gRPC bidirectional streams) vs **Push** (webhook HTTP/2); **Slow Subscriber Isolation** (hot-cache vs disk spillover); **Per-Subscription Flow Control** + **Circuit Breakers** for failing webhooks. |
| **33–39 min** | **7. Deep Dive #3: Filtering, Ordering Keys & Failure Handling** | **Attribute Filtering** (predicate AST / inverted subscription index); **Ordering Keys** (per-key FIFO without global head-of-line blocking); **Exponential Backoff Retries**, **Dead-Letter Topics (DLT)**, and **Seek / Snapshots**. |
| **39–43 min** | **8. Low-Level Design (LLD)** | Class diagram + core classes: `PubSubBroker`, `Topic`, `TopicPartitionLog`, `Subscription`, `SlidingAckWindow`, `OrderingKeyScheduler`, `FilterExpression`, `PushDispatcher` + `CircuitBreaker`. |
| **43–45 min** | **9. Edge Cases & Rapid-Fire Q&A** | Fan-out amplification storms (10,000 subs on 1 topic), poison pills, duplicate delivery vs idempotency, Cloud Pub/Sub vs SNS+SQS vs Kafka vs Redis Pub/Sub, 60-second wrap-up. |

---

## 1. Requirements & Scope Clarification (00–05 min)

### Functional Requirements (FR)
1. **Topics & Subscriptions (Decoupled N:M):**
   - Publishers publish events to named **Topics** without knowing who subscribes.
   - Subscribers attach **Subscriptions** to a topic. Each subscription receives **a logical copy of every matching message** (1-to-$N$ **Fan-Out**).
   - Multiple workers sharing *one* subscription act as **Competing Consumers** (load-balanced work sharing).
2. **Delivery Modes:**
   - **Pull / StreamingPull:** Consumers pull batches over long-lived gRPC/HTTP streams.
   - **Push:** The system pushes messages to subscriber webhook endpoints (HTTP/gRPC) with retries and rate limits.
3. **Message Filtering:** Subscriptions can specify attribute filter predicates (e.g., `attributes.env = "prod" AND attributes.region IN ["us-east", "eu-west"]`) so subscribers only receive relevant events.
4. **Acknowledgements, Leases & Replay:**
   - Explicit `ack(ack_id)`, `nack(ack_id)`, and `modifyAckDeadline(ack_id, ttl)`.
   - Unacked messages whose lease expires are automatically redelivered.
   - Optional retention + `seek(timestamp | snapshot)` for replay.
5. **Ordering Keys & Dead-Letter Topics (DLT):**
   - Optional per-`ordering_key` FIFO delivery within a subscription.
   - Poison-pill messages exceeding `max_delivery_attempts` automatically route to a configured **Dead-Letter Topic**.

### Non-Functional Requirements (NFR)
1. **High Fan-Out Throughput:** **100K+ publishes/sec** with average **10x fan-out** ($\rightarrow$ **1M+ deliveries/sec**), scaling horizontally to millions/sec.
2. **Low Fan-Out Latency:** `p99 < 50 ms` from publish ACK to subscriber receipt (under normal consumption).
3. **At-Least-Once Durability (Zero Data Loss):** Persist before publish ACK ($RF = 3$ across AZs); survive single broker/AZ failure.
4. **Slow Subscriber Isolation:** One stalled or crashed subscription (lagging by hours or returning HTTP 500) **must never** degrade publish latency or starve healthy subscriptions on the same topic.

### Architectural Positioning (Say This Early!)
- **Point-to-Point Queue (SQS):** 1 producer $\rightarrow$ 1 queue $\rightarrow$ 1 consumer receives each message.
- **Ephemeral Pub/Sub (Redis Pub/Sub):** Fire-and-forget in-memory broadcast; offline subscribers miss messages permanently.
- **Durable Fan-Out Pub/Sub (Google Cloud Pub/Sub / SNS+SQS / Pulsar):** Combines **Topic Fan-Out** + **Durable Per-Subscription Queues/Cursors** + **Competing Consumers** + **Per-Message ACKs & Filtering**.

> **Interview Tip — Ask 3 crisp clarifying questions, then lock defaults:**
> *"1) Do we need durable delivery for offline/slow subscribers, or ephemeral fire-and-forget like Redis Pub/Sub? 2) Should a single subscription support competing consumers with per-message ACKs (allowing out-of-order ACKs), or strict partition-level Kafka consumer groups? 3) Do we need both Pull and Push (webhook) delivery, plus attribute filtering and ordering keys?"*
> *(Lock defaults: Durable At-Least-Once fan-out, Pull + Push, per-message ACK leases with out-of-order ACK support, attribute filtering, optional ordering keys, 7-day max retention.)*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

Keep numbers clean and separate **Publish Ingress** from **Fan-Out Egress**:

### Publish vs. Fan-Out Throughput
- **Publish Ingress:** **100,000 messages/sec** average (**300,000/sec** peak), avg payload + attributes = **2 KB**:
  $$\text{Avg Publish Bandwidth} = 100{,}000 \times 2\text{ KB} = \mathbf{200\text{ MB/s}} \quad (\mathbf{600\text{ MB/s}}\text{ peak})$$
- **Average Fan-Out Multiplier:** Suppose average topic has **10 active subscriptions** (and 20% of messages are filtered out, leaving **8x** effective delivery):
  $$\text{Avg Delivery QPS} = 100{,}000 \times 8 = \mathbf{800{,}000\text{ deliveries/sec}} \quad (\mathbf{2.4\text{M/sec}}\text{ peak})$$
  $$\text{Avg Egress Bandwidth} = 200\text{ MB/s} \times 8 = \mathbf{1.6\text{ GB/s}} \quad (\mathbf{4.8\text{ GB/s}}\text{ peak})$$

### Storage Capacity (Shared Log vs. Duplicated Queues!)
- **Why Shared Log wins:** If we copied payloads to 10 subscription queues on write, 100k pub/s would write $200\text{ MB/s} \times 10 = 2\text{ GB/s}$ ($\times 3$ replicas = **6 GB/s** disk write!).
- **With Shared Topic Log (Store Once, Fan-Out Pointers/Cursors):**
  - Daily publish data: $200\text{ MB/s} \times 86{,}400\text{ s} \approx \mathbf{17.3\text{ TB/day}}$.
  - Assume unacked retention + replay retention averages **3 days** (7 days max): $17.3\text{ TB} \times 3 \approx \mathbf{52\text{ TB}}$ raw.
  - With $RF = 3$: $52\text{ TB} \times 3 \approx \mathbf{156\text{ TB}}$ cluster storage (10x smaller than naive copy-on-write!).

### Subscription Metadata & In-Flight Memory
- Assume **100,000 topics**, **500,000 subscriptions** globally.
- Per-subscription state (cursor, ack window, config, filter AST): ~**4 KB** $\rightarrow$ $500{,}000 \times 4\text{ KB} = \mathbf{2\text{ GB}}$ total metadata (fits easily across cluster memory!).
- Hot In-Flight Window: If 1% of 100k pub/s $\times$ 8 fan-out stays in-flight for 10s:
  $$800{,}000 \times 10\text{ s} = 8\text{M in-flight pointers} \times 64\text{ B} \approx \mathbf{512\text{ MB RAM}}$$
  *(Note: Only lightweight `(topic_id, partition, offset, lease_expiry)` pointers are held in the dispatch buffer—not the 2 KB payload!)*

---

## 3. API Design & Core Data Model (09–13 min)

Split cleanly into **Control Plane** (metadata, rarely called) and **Data Plane** (high-QPS hot path).

### Control Plane APIs (gRPC / REST)
```text
createTopic(name, partitions, retention_ms, message_storage_policy) -> Topic

createSubscription(
    name: string,
    topic: string,
    filter: string,                   // e.g. 'attributes.env = "prod" AND attributes.amount >= 100'
    ack_deadline_seconds: int,        // Default 10s, max 600s
    delivery_mode: PULL | PUSH,
    push_config: { endpoint_url, auth_oidc_token, max_in_flight, retry_policy },
    enable_message_ordering: bool,
    dead_letter_policy: { dead_letter_topic, max_delivery_attempts },
    retain_acked_messages: bool,
    retention_duration_seconds: int
) -> Subscription

createSnapshot(subscription: string, snapshot_name: string) -> Snapshot
seek(subscription: string, target: Timestamp | SnapshotName) -> Status
```

### Data Plane APIs (gRPC / Streaming)
```text
// 1. Publish (Client batches messages; ordering_key is optional)
publish(topic: string, messages: List<PubsubMessage>)
    -> PublishResponse { message_ids: List<string> }

// 2. Pull (Batch pull or long-lived bidirectional StreamingPull)
pull(subscription: string, max_messages: int, return_immediately: bool)
    -> PullResponse { received_messages: List<ReceivedMessage> }

streamingPull(stream StreamingPullRequest)   // Client sends acks, modify_deadlines, flow_control_credits
    -> stream StreamingPullResponse          // Server pushes batches up to client's available credits

// 3. Lease & Acknowledgement Control
acknowledge(subscription: string, ack_ids: List<string>) -> Status
modifyAckDeadline(subscription: string, ack_ids: List<string>, ack_deadline_seconds: int) -> Status
```

### Core Data Models
```text
Message {
    message_id:    string   // Globally unique: "{partition}:{offset}" or UUID/Snowflake
    topic:         string
    data:          bytes
    attributes:    Map<string, string>
    ordering_key:  string?  // Optional: FIFO guaranteed per key within a subscription
    publish_time:  int64    // Broker-assigned epoch ms
}

ReceivedMessage {
    ack_id:           string  // Opaque token encoding (sub_id, partition, offset, delivery_attempt, lease_epoch)
    message:          Message
    delivery_attempt: int     // Starts at 1; used for Dead-Letter Topic threshold
}
```
> **Pro Tip:** Putting `(sub_id, partition, offset, lease_epoch)` inside `ack_id` (signed or HMAC-verified) allows **stateless routing** of `ack()` calls to the right subscription shard and instantly rejects stale ACKs from expired leases!

---

## 4. High-Level Design (HLD) & End-to-End Flow (13–20 min)

### System Architecture (Control Plane vs. Data Plane)
```text
                     +------------------------------------------+
                     |       Control Plane / Metadata Quorum    |
                     |   (Raft / etcd / Spanner-style Store)    |
                     | - Topic -> Partitions -> Storage Brokers |
                     | - Topic -> List<SubscriptionId> + Filters|
                     | - Subscription -> Dispatcher Shard Map   |
                     +--------------------+---------------------+
                                          | Watch / Config Sync
         +--------------------------------+--------------------------------+
         |                                |                                |
         v                                v                                v
+--------+---------+           +----------+---------+           +----------+---------+
|  Publish Router  |           |   Storage Brokers  |           |  Fan-Out &         |
|  (Stateless LB)  |  Append   | (Segmented Commit  |  Read     |  Delivery Shards   |
| - Auth & Quotas  +---------->|  Logs, RF = 3 ISR) +<----------+  (Subscription     |
| - Key Hashing    |           | - Hot RAM Cache    |  Batch    |   Coordinators)    |
+--------+---------+           | - NVMe + Object S3 |           +----+----------+----+
         ^                     +--------------------+                |          |
         | publish()                                       Pull /    |          | Push
         |                                            StreamingPull  |          | (HTTP/2
+--------+---------+                                                 v          v  Worker Pool)
|    Publishers    |                                          +------+---+ +----+------+
| (Batch+OrdKey)   |                                          | Pull     | | Webhook   |
+------------------+                                          | Workers  | | Endpoints |
                                                              +----------+ +-----------+
                                                                    |
                                                     (Max Retries)  v
                                                              +-----------+
                                                              | Dead-Letter|
                                                              |   Topic   |
                                                              +-----------+
```

### The Key Architectural Decision: Fan-Out-on-Write vs. Shared Log + Fan-Out Pointers
How do we deliver 1 published message to 10 (or 1,000) subscriptions?

| Strategy | How It Works | Pros | Cons | Verdict |
| :--- | :--- | :--- | :--- | :--- |
| **1. Fan-Out-on-Write (SNS -> SQS copies)** | Publish copies the full 2 KB payload into $N$ separate physical queues at write time. | Simple consumer reads; isolated per-queue storage. | $N\times$ write amplification, $N\times$ disk/network cost; slow if $N=1{,}000$; hard to replay. | Good for small $N$ or decoupled managed queues; **bad at scale**. |
| **2. Pure Pull-Only Shared Log (Kafka)** | Single log; consumers track single monotonic `offset` per partition. | Zero write amplification; huge throughput. | No per-message ACK (head-of-line blocking if 1 msg is slow); no server-side filtering or push webhooks. | Great for stream processing, rigid for work-queue pub/sub. |
| **3. Shared Log + Per-Sub Cursor & Ack Window (Cloud Pub/Sub / Pulsar Hybrid)** | Payload written **once** to Partition Log ($RF=3$); each Subscription maintains lightweight **cursor + out-of-order ACK window** (and hot pointer cache). | **1x write cost**, independent slow-subscriber isolation, out-of-order ACKs, filtering, Push + Pull, instant replay. | More complex subscription coordinator state (`SlidingAckWindow`). | **Gold Standard for Interviews!** |

### End-to-End Request Flow
1. **Publish Path (`publish(topic, msgs)`):**
   - Client batches messages (e.g., 5 ms / 1 MB) and sends to a stateless **Publish Router**.
   - Router checks topic quota/auth, hashes `ordering_key` (if present, else round-robin/sticky) to a **Topic Partition**.
   - Router appends the batch to the Partition's **Storage Broker Leader**, which replicates to $RF=3$ followers (`acks=all` / quorum), writes to the OS page cache + WAL, and returns `message_ids`.
   - **Fan-Out Notification:** Storage Leader notifies active **Subscription Dispatchers** (via lightweight pub/sub event or long-poll tailing) that `(partition, new_high_watermark)` advanced—**zero payload copying on the publish critical path**!
2. **Fan-Out & Dispatch Path:**
   - Each **Subscription Shard** reads new message metadata/payloads from the Storage Broker's **Hot RAM Cache** (if caught up) or disk/object store (if lagging!).
   - **Filter Evaluation:** Drops non-matching messages *before* allocating ACK leases and advances the subscription's filter-skip state.
   - **Dispatch:** Enqueues matching `(partition, offset)` pointers into the subscription's in-memory `ReadyQueue` (respecting `ordering_key` locks and flow-control credits).
   - Sends to `Pull` / `StreamingPull` clients or `PushDispatcher` workers with a lease deadline (`now + ack_deadline_s`).
3. **Ack & Lease Path:**
   - Subscriber calls `ack(ack_id)` $\rightarrow$ Subscription Shard marks `(partition, offset)` as ACKed and slides `acked_below_cursor` forward if contiguous.
   - If subscriber calls `nack()` or lease expires $\rightarrow$ `delivery_attempt += 1`. If `>= max_delivery_attempts`, publish to **Dead-Letter Topic** and ACK in source subscription; otherwise schedule retry with exponential backoff.

---

## 5. Deep Dive #1: Fan-Out & Per-Subscription State (20–27 min)

### 5.1 Handling Out-of-Order ACKs (Why a Single Offset Isn't Enough!)
In a classic Pub/Sub subscription with **Competing Consumers**:
- Worker A pulls Message `100` (takes 8 seconds to process a PDF).
- Worker B pulls Message `101` (takes 20 ms) and immediately calls `ack(101)`!
- If we only stored a single `committed_offset`, we couldn't advance past `100`, and if the shard restarted, `101` would be needlessly redelivered—or worse, we'd lose track of `100` if we advanced to `102`!

**Solution: `SlidingAckWindow` (Base Cursor + Bitmask / Out-of-Order Set + Lease Heap)**
```text
Partition Offsets:  ... 98   99  [100]  [101]  [102]  [103]  [104]  105 ...
Status:                 ACK  ACK  INFL   ACK    INFL   READY  READY  (unread)
                                   ^                    ^
                        acked_below_cursor=100     dispatch_cursor=103
```
- `acked_below_cursor`: Every offset `< 100` is guaranteed ACKed (or filtered/dead-lettered). Persisted periodically (and via WAL) to metadata/bookkeeper store.
- `out_of_order_acked`: Set / Roaring Bitmap of offsets $\ge 100$ that are already ACKed (here `{101}`).
- `in_flight`: Map `offset -> Lease(ack_id, expiry_ts, delivery_attempt)` (here `{100, 102}`).
- **Cursor Advancement:** Whenever `100` is ACKed:
  1. Remove `100` from `in_flight`.
  2. While `acked_below_cursor` is in `out_of_order_acked` (or `== 100`): increment `acked_below_cursor`! Here `100` $\rightarrow$ `101` (in `out_of_order_acked`, pop it!) $\rightarrow$ stops at `102`.
- **Memory Guard:** Bound the window size (`max_unacked_window`, e.g., 10,000 messages per subscription partition). If `dispatch_cursor - acked_below_cursor > max_unacked_window`, pause dispatching new messages (**Backpressure**) so the bitmap stays tiny in RAM!

### 5.2 High Fan-Out Amplification (1000+ Subscriptions on 1 Topic)
What if a popular topic (`user-events`) has **5,000 subscriptions**?
- **Problem:** A single Storage Broker leader cannot accept 5,000 independent tailing connections or evaluate 5,000 filters per message!
- **Solution — Two-Tier Hierarchical Fan-Out:**
  1. **Tier 1 (Broker -> Fan-Out Proxies / Subscription Groups):** Storage Leader sends the message batch **once** to a small pool of stateless **Fan-Out Proxy** nodes (e.g., 10 proxies, each handling 500 subscriptions).
  2. **Tier 2 (Fan-Out Proxy -> Subscription Shards):** Each proxy evaluates an **indexed filter engine** (inverted index over attribute equality predicates, similar to event-matching / Google Cloud Pub/Sub's matcher) in microseconds and routes matching pointers only to the relevant Subscription Shards!
  3. **Storage Retention & Garbage Collection:** A topic segment on disk can be deleted once `timestamp > retention_ms` **OR** (for non-replay topics) once `offset < min(acked_below_cursor across all active subscriptions)`.

---

## 6. Deep Dive #2: Push vs. Pull, Flow Control & Slow-Subscriber Isolation (27–33 min)

### 6.1 Pull vs. StreamingPull vs. Push
| Dimension | **Unary Pull (`pull`)** | **StreamingPull (gRPC)** | **Push (Webhook HTTP/2)** |
| :--- | :--- | :--- | :--- |
| **Mechanism** | Client sends request; server holds up to `max_wait_ms` and returns batch. | Full-duplex persistent gRPC stream; server pushes batches as client sends flow-control credits. | Pub/Sub dispatcher POSTs JSON/Protobuf to subscriber HTTPS endpoint. |
| **Backpressure** | Natural (client decides when to call `pull()`). | Explicit credit-based (`max_outstanding_messages`, `max_outstanding_bytes`). | AIMD / concurrency limiter + circuit breaker on HTTP 429/5xx/timeouts. |
| **Best For** | Serverless/cron batch workers, simple clients. | High-throughput microservices (lowest latency + best CPU efficiency). | Serverless functions (Cloud Run, Lambda), external SaaS webhooks. |

### 6.2 Slow Subscriber Isolation (The #1 Pub/Sub Reliability Requirement!)
Imagine Topic `orders` has 2 subscriptions:
- `sub-fraud` (healthy, caught up to live tail, 0 lag).
- `sub-analytics` (down for 4 hours, 50M messages behind).

If both shared a single memory buffer or thread pool, `sub-analytics` would fill broker RAM and cause OOMs or thread exhaustion for `sub-fraud`!

**3-Layer Isolation Architecture:**
1. **Hot Tail Cache vs. Cold Disk/Tiered Storage Split:**
   - Storage Brokers keep the **last ~60 seconds** of published messages in a **Ring Buffer / OS Page Cache** in RAM.
   - `sub-fraud` reads directly from RAM (**zero disk I/O**, sub-10ms latency!).
   - `sub-analytics` falls out of the hot window $\rightarrow$ its Subscription Shard flips into **`CATCHUP_MODE`** and reads sequentially from NVMe SSD (or S3/GCS tiered storage) using **separate I/O thread pools / cgroups**, never evicting the hot tail cache!
2. **Per-Subscription Flow Control & Bounded Buffers:**
   - Each Subscription Shard enforces `max_outstanding_messages` (e.g., 1,000) and `max_outstanding_bytes` (e.g., 10 MB). Once full, the shard simply stops fetching ahead from the Storage Broker (it just holds its `acked_below_cursor` integer!).
3. **Push Circuit Breaker + Per-Endpoint Concurrency Caps:**
   - Push Dispatchers use **AIMD (Additive Increase, Multiplicative Decrease)** concurrency control per destination URL:
     - Success (`2xx`) $\rightarrow$ slowly ramp concurrent webhooks (`+1` up to `max_concurrency`).
     - `429` / `503` / timeout $\rightarrow$ halve concurrency (`concurrency /= 2`).
     - Sustained failure (>50% errors over 10s) $\rightarrow$ **Circuit Breaker trips `OPEN`** for that subscription only, pausing HTTP dispatch and backing off without wasting worker threads that serve healthy push subscriptions!

---

## 7. Deep Dive #3: Filtering, Ordering Keys & Failure Handling (33–39 min)

### 7.1 Attribute Content Filtering
- **Why filter at the Pub/Sub layer?** Saves 80–99% of network egress and subscriber compute when subscribers only care about a slice of events (e.g., `attributes.event_type = "payment.failed" AND attributes.region = "us"`).
- **Execution Model:**
  - Parse the filter string once at `createSubscription()` into an immutable **Predicate AST** (`Eq`, `Neq`, `Gte`, `Prefix`, `In`, `Has`, `And`, `Or`, `Not`).
  - **Crucial Semantics:** What happens to messages that *do not* match a subscription's filter?
    - They are **automatically acknowledged (skipped)** by the Subscription Shard *before* entering `in_flight`! Otherwise, `acked_below_cursor` could never advance past filtered-out offsets!
  - At very high subscription counts ($1{,}000+$), compile equality predicates into an **Inverted Index** (`("event_type", "payment.failed") -> Set<SubId>`) so each message is matched in $O(\text{num\_attributes} + \text{matched\_subs})$ instead of $O(\text{all\_subs})$.

### 7.2 Ordering Keys (Per-Key FIFO Without Global Head-of-Line Blocking)
- **The Problem:** Global FIFO destroys parallelism, and per-partition FIFO (Kafka) still suffers Head-of-Line (HoL) blocking between *unrelated* keys that hash to the same partition!
- **Pub/Sub Ordering Key Design:**
  1. **Publish Routing:** Messages with the same `ordering_key` (e.g., `"user-42"`) hash consistently to the same **Topic Partition** (preserving ingestion order).
  2. **Per-Key Dispatch Gate (`OrderingKeyScheduler`):** Inside the Subscription Shard, maintain `active_key_inflight: Map<ordering_key, offset>` and `key_queues: Map<ordering_key, Deque<offset>>`.
  3. Only **one** message per `ordering_key` is dispatched at a time!
     - While `"user-42"` offset `10` is `in_flight`, offset `15` (also `"user-42"`) waits in `key_queues["user-42"]`.
     - Meanwhile `"user-99"` offset `11` is dispatched **immediately in parallel** to another worker!
  4. **What if `"user-42"` offset `10` fails?**
     - It retries with backoff *ahead* of `15`. Once `10` is ACKed—or moved to the **Dead-Letter Topic** after `max_delivery_attempts`—the gate unlocks and `15` dispatches immediately!

### 7.3 Retries, Dead-Letter Topics (DLT) & Replay
- **Exponential Backoff + Jitter on NACK/Timeout:**
  $$\text{delay} = \min(\text{max\_backoff},\ \text{min\_backoff} \times 2^{\text{attempt}-1}) \times \text{jitter}(0.8, 1.2)$$
  - Prevents retry storms from hammering a recovering downstream service.
- **Dead-Letter Topic (DLT):**
  - If `delivery_attempt >= max_delivery_attempts` (e.g., 5):
    1. Publish message to `dead_letter_topic` enriched with metadata attributes (`CloudPubSubDeadLetterSourceSubscription`, `CloudPubSubDeadLetterSourceDeliveryCount`).
    2. **Only after DLT publish succeeds**, `ack` the message in the original subscription so it unblocks the `SlidingAckWindow` and `OrderingKey`.
- **Seek & Snapshots (Time-Travel Replay):**
  - Because the Storage Broker retains messages for `retention_ms` even after ACK (if `retain_acked_messages=True` or topic retention is enabled):
    - `seek(timestamp)`: resets every partition's `acked_below_cursor` to the first offset with `publish_time >= timestamp` (using `.timeindex` binary search) and clears `in_flight`.
    - `createSnapshot()`: records the exact `{partition: (acked_below_cursor, out_of_order_acked)}` state so you can deploy a buggy consumer, roll back, and `seek(snapshot)` cleanly!

---

## 8. Low-Level Design (LLD) (39–43 min)

Let's design clean, modular, SOLID classes you can whiteboard in 5 minutes (implemented and verified in full in [publish_subscribe_system_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/publish_subscribe_system_lld.py)).

### Class Diagram
```text
+-----------------------+          +---------------------------+
|     PubSubBroker      |<>------->|           Topic           |
+-----------------------+          +---------------------------+
| - topics: Map         |          | - partitions: List[Log]   |
| - subscriptions: Map  |          | - router: PartitionRouter |
| - push_dispatcher     |          | - subscriptions: Set[Sub] |
+-----------+-----------+          +-------------+-------------+
            | manages                            | notifies on append
            v                                    v
+-----------------------+          +---------------------------+
|     Subscription      |<>------->|     SlidingAckWindow      |
+-----------------------+          +---------------------------+
| - config: SubConfig   |          | - acked_below_cursor: Map |
| - filter: FilterExpr  |          | - out_of_order_acked: Set |
| - ordering: KeySched  |          | - in_flight: Map<ack_id>  |
| - dlt_callback        |          | - retry_heap: MinHeap     |
+-----------+-----------+          +---------------------------+
            | uses (for PUSH mode)
            v
+-----------------------+          +---------------------------+
|    PushDispatcher     |<>------->|      CircuitBreaker       |
+-----------------------+          +---------------------------+
| - endpoints: Map      |          | - state: CLOSED/OPEN/HALF |
| - concurrency: AIMD   |          | - failure_count, reset_ts |
+-----------------------+          +---------------------------+
```

### Key Design Patterns & Concurrency Choices
1. **Shared-Log + Cursor Pattern (`TopicPartitionLog` + `SlidingAckWindow`):** Payload is stored **once** per partition under a per-partition `RLock`; each `Subscription` independently tracks `acked_below_cursor`, `out_of_order_acked`, and `in_flight` leases—zero payload duplication across $N$ subscriptions.
2. **Interpreter / Specification Pattern (`FilterExpression`):** Safe, zero-`eval` recursive predicate AST (`Eq`, `Neq`, `Gte`, `Lte`, `Prefix`, `In`, `Has`, `And`, `Or`, `Not`) evaluated before creating leases; non-matching messages auto-advance the window.
3. **Per-Key Fair Scheduler (`OrderingKeyScheduler`):** Guarantees strict per-`ordering_key` FIFO delivery via per-key waiting queues and an active-key lock map, while unrelated keys execute concurrently.
4. **Circuit Breaker + AIMD Flow Control (`PushDispatcher`, `CircuitBreaker`):** Isolates flaky/slow push webhook endpoints per subscription without blocking healthy subscriptions or starving shared dispatcher threads.
5. **Strategy Pattern (`PartitionRouter`):** `OrderingKeyHashRouter` (Murmur/SHA-based consistent partition mapping when `ordering_key` is set) with sticky/round-robin fallback for unordered messages.

---

## 9. Edge Cases, Trade-Offs & Rapid-Fire Q&A (43–45 min)

### Critical Edge Cases to Proactively Mention
1. **Ack Deadline Expiry While Still Processing:**
   - A worker takes 25s on a message whose `ack_deadline` is 10s $\rightarrow$ broker redelivers to Worker 2 $\rightarrow$ duplicate work!
   - *Fix:* Client SDK background lease-extender thread periodically calls `modifyAckDeadline(ack_id, +10s)` while the worker holds the message in memory, up to a max lease cap.
2. **Zombie ACK After Lease Expiry:**
   - Worker 1 wakes up from GC pause and calls `ack(ack_id)` after lease expired and Worker 2 already started processing.
   - *Fix:* `ack_id` embeds `delivery_attempt` (or `lease_epoch`). When Worker 2 took over, `delivery_attempt` bumped from `1` to `2`. Worker 1's stale `ack(attempt=1)` is rejected/ignored!
3. **Poison Pill Loop:**
   - Malformed JSON causes subscriber crash on every redelivery $\rightarrow$ infinite retry loop.
   - *Fix:* `DeadLetterPolicy` moves message to DLT after $N$ attempts and ACKs the source subscription.
4. **Deleted / Missing Dead-Letter Topic:**
   - What if the DLT itself was deleted or Pub/Sub lacks publish permissions?
   - *Fix:* Do **not** ACK the message in the source subscription! Keep retrying with max backoff and fire a critical alert so data is never silently dropped.
5. **Duplicate Messages (At-Least-Once Reality):**
   - Network retries on `publish()` or lease expiry on `pull()` can deliver duplicates.
   - *Fix:* Provide publisher-side idempotency token / `message_id` and advise subscribers to make handlers idempotent (e.g., `INSERT ... ON CONFLICT DO NOTHING`).

### System Comparison Matrix
| Feature | **Cloud Pub/Sub (Our Design)** | **AWS SNS + SQS** | **Apache Kafka** | **Redis Pub/Sub** |
| :--- | :--- | :--- | :--- | :--- |
| **Fan-Out Mechanism** | Shared Log + Per-Sub Cursor/Window | Fan-out-on-write (SNS copies into SQS queues) | Consumer Groups pulling from shared log | In-memory socket broadcast |
| **Durability & Replay** | Durable ($RF=3$) + `seek()` / Snapshots | Durable in SQS (no replay once ACKed) | Durable log + offset `seek()` | Ephemeral (0 durability) |
| **Out-of-Order ACKs** | Yes (per-message `ack_id`) | Yes (per-message receipt handle) | No (single monotonic offset per partition) | N/A |
| **Delivery Modes** | Pull, StreamingPull, Push | Push (SNS), Pull (SQS) | Pull only | Push (TCP stream) |
| **Filtering** | Server-side attribute filter AST | SNS filter policy (at fan-out) | Client-side (or Kafka Streams) | Channel pattern (`psubscribe`) |
| **Ordering** | `ordering_key` (per-key FIFO) | SNS FIFO + SQS FIFO (`MessageGroupId`) | Strict per-partition FIFO | TCP order per connection |

### Rapid-Fire Interview Q&A
- **Q: How is this different from Kafka if both use a partitioned append-only log?**
  - Kafka pushes subscription complexity to the consumer (1 consumer per partition, monotonic offset commit, pull-only). Our Pub/Sub system adds a **Subscription Coordinator layer** on top of the log to support **competing consumers within a subscription**, **out-of-order per-message ACKs**, **server-side attribute filtering**, **per-`ordering_key` concurrency without HoL blocking**, and **push webhooks with circuit breakers**.
- **Q: How do you avoid sending the same message twice during normal operation?**
  - While we guarantee *At-Least-Once* (not strict Exactly-Once over webhooks), we minimize duplicates using **lease renewal (`modifyAckDeadline`)**, **attempt-epoch fencing in `ack_id`**, and **client-side batch deduplication**. For financial mutations, pair with an **idempotency key** in the subscriber DB.
- **Q: What happens if a topic gets 10,000 subscriptions overnight?**
  - Move from direct broker tailing to **Tiered Fan-Out Proxies** + **Inverted Filter Index** so storage brokers only serve 1 stream per proxy, and inactive/lagging subscriptions read asynchronously from cold/tiered storage without touching the hot RAM tail cache.

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)
> *"To summarize: we designed a durable, horizontally scalable Publish-Subscribe system supporting 100K+ publishes/sec and 1M+ fan-out deliveries/sec. The core architectural insight is separating the **Shared Partitioned Commit Log** from **Per-Subscription Coordinators**: payloads are written once ($RF=3$) and never copied $N$ times on disk. Each subscription tracks its own independent progress via a **SlidingAckWindow** (cursor + out-of-order ACK set + lease heap), evaluates **attribute filters** before allocating leases, prevents head-of-line blocking via **per-`ordering_key` locks**, isolates slow or failing subscribers using **hot-cache vs. disk spillover** and **per-subscription push circuit breakers**, and handles poison pills via **exponential backoff** and **Dead-Letter Topics**."*
