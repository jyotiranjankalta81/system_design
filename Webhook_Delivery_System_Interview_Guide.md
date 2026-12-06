# Webhook Delivery System (Retry Policies & Deduplication) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Webhook Delivery System** (like Stripe, GitHub, or Svix) end-to-end—covering **Event Ingestion & Fan-out**, **Head-of-Line (HoL) Blocking Elimination**, **Exponential Backoff + Jitter & DLQ Replay**, **Idempotent Deduplication**, and **HMAC Dual-Secret Signing & SSRF Defense**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Tenant webhook subscription CRUD, event filtering, at-least-once delivery with retries, DLQ + manual/auto replay, HMAC signing & secret rotation. **NFR:** `50K events/s` ingestion, `100K` endpoints, `< 1–5s` p95 delivery latency (healthy endpoints), noisy-neighbor isolation, SSRF protection. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `50K events/s` ingestion $\times$ fan-out (`~2x` avg $\rightarrow$ `100K deliveries/s`), retry amplification (`+10–15%` steady-state, spikes during outages), egress bandwidth (`100K/s * 2 KB = 200 MB/s`), worker pool sizing (`Little's Law`), DB/Kafka storage. |
| **09–13 min** | **3. Schemas & API Contracts** | `Subscription`, `Event`, `DeliveryAttempt` schemas; `POST /v1/events` (`Idempotency-Key`), `POST /v1/subscriptions`, `POST /v1/dlq/{id}/replay`; webhook HTTP contract (`2xx` = ack, `429`/`5xx`/timeout = retry, `4xx` except `408/429` = terminal). |
| **13–17 min** | **4. High-Level Design (HLD)** | Draw end-to-end pipeline: `Producer API -> Event Kafka -> Subscription Router -> Per-Endpoint Virtual Queues -> Delivery Dispatchers -> Rate Limiter & Circuit Breaker -> Customer Endpoints`, plus `Delay/Retry Queues` and `DLQ + Replay Console`. |
| **17–24 min** | **5. Deep Dive #1: HoL Blocking & Slow-Endpoint Isolation** | Why a single shared Kafka partition / thread pool collapses when 1 customer endpoint hangs for 30s; **Per-Endpoint Virtual Queues**, **Tiered Fast vs. Slow Lanes**, **Per-Endpoint Concurrency Caps (Bulkheads)** & **Circuit Breakers**. |
| **24–31 min** | **6. Deep Dive #2: Retry Policies, Deduplication & Ordering** | **Exponential Backoff + Full Jitter**, multi-tier delay queues / timing wheels, **idempotent ingestion deduplication** (`event_id` / `Idempotency-Key`), receiver-side deduplication contract, **DLQ & Replay**, optional per-entity causal ordering. |
| **31–36 min** | **7. Deep Dive #3: Security & Integrity** | **HMAC-SHA256** (`X-Webhook-Signature: t=<ts>,v1=<sig>`) + replay window (`±300s`), **zero-downtime secret rotation** (dual-signing window `v1=<new>,v1=<old>`), **SSRF defense** (blocking RFC1918/loopback/metadata IPs + DNS pinning against DNS rebinding). |
| **36–42 min** | **8. LLD (Low-Level Design)** | `SubscriptionRegistry`, `IdempotencyStore`, `SSRFValidator`, `HmacSigner`, `IsolatedDispatcher` (`CircuitBreaker` + `ConcurrencyLimiter`), `RetryScheduler`, `DeadLetterQueue`. |
| **42–45 min** | **9. Ops, Edge Cases & Follow-ups** | Thundering herd on endpoint recovery, response body truncation, TLS/HTTP timeout tuning, customer debugging logs, rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Subscription Management:** Tenants register HTTPS endpoint URLs, subscribe to specific event types (e.g., `invoice.paid`, `payment.*`), set custom rate limits, and manage signing secrets (including zero-downtime rotation).
2. **Event Ingestion & Fan-out:** Internal producers publish domain events once (`Idempotency-Key`); the system matches active subscriptions and fans out deliveries asynchronously.
3. **Reliable At-Least-Once Delivery:** Deliver payloads over HTTPS `POST` with strict connect/read timeouts, **exponential backoff + jitter** on transient failures (`5xx`, `429`, `408`, network/TLS errors), and move exhausted attempts to a **Dead Letter Queue (DLQ)** with manual/bulk replay.
4. **Delivery Observability & Replay:** Customers can inspect delivery logs (status code, latency, redacted response snippet) and replay individual failed events or time-range batches.
5. **Security & Payload Integrity:** Sign every webhook with HMAC-SHA256 + timestamp (`t=...,v1=...`) and protect internal infrastructure from **SSRF** (malicious URLs pointing to `169.254.169.254` or internal VPCs).

### Non-Functional Requirements (NFR)
1. **Throughput:** Sustain **50,000 events/s** ingested and **100,000+ outbound HTTP deliveries/s** (with bursts up to 3x).
2. **Low Delivery Latency:** Healthy endpoints receive webhooks within **p95 < 1–5 seconds** of event publication.
3. **Strict Noisy-Neighbor Isolation:** If 500 customer endpoints hang or return `500`s, healthy endpoints must experience **zero Head-of-Line (HoL) latency degradation**.
4. **Durability & Zero Event Loss:** Once `POST /v1/events` returns `202 Accepted`, events are durably persisted in replicated storage/Kafka before acknowledgement.
5. **Bounded Retry Amplification:** Retries must never starve fresh traffic or cause cascading retry storms when a major customer recovers.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a multi-tenant Webhook Delivery Platform ingesting ~50K events/s and fanning out to ~100K external endpoints—prioritizing strict slow-endpoint isolation, at-least-once delivery with jittered retries and DLQ replay, ingestion deduplication, and HMAC + SSRF security. Should we keep ordering best-effort by default with an optional per-entity ordering mode?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Traffic & Fan-Out Math
- **Event Ingestion:** `50,000 events/s` (~4.32 Billion events/day).
- **Fan-Out Factor:** Assume an average event matches **2 active subscriptions** $\rightarrow$ **`100,000` initial delivery tasks/sec**.
- **Retry Amplification:**
  - Suppose `95%` of deliveries succeed on Attempt 1 (`95K/s`).
  - `5%` fail and retry (avg 2.5 retries each) $\rightarrow$ `5,000 * 2.5 = 12,500 retry deliveries/s` steady-state.
  - **Total steady-state outbound rate:** `~112,500 HTTP POSTs/s` (design fleet for `250K–300K/s` peak headroom).

### Bandwidth & Outbound Worker Sizing (Little's Law)
- **Payload Size:** Avg `2 KB` JSON payload + `500 B` headers = `2.5 KB/delivery`.
  - Egress Bandwidth: $112{,}500 \times 2.5\text{ KB/s} \approx \mathbf{281\text{ MB/s}} \approx \mathbf{2.25\text{ Gbps}}$.
- **Worker Concurrency (Why Blocking Threads Die!):**
  - Healthy endpoint RTT: `150 ms` $\rightarrow$ Little's Law: $L = 112{,}500 \times 0.15 \approx \mathbf{16{,}875\text{ concurrent open sockets}}$.
  - **Degraded Scenario:** If `5%` of deliveries (`5,625/s`) hit slow endpoints hanging for the full `10s` timeout:
    - Slow connections alone consume $5{,}625 \times 10 = \mathbf{56{,}250\text{ sockets}}$!
    - With thread-per-request, `56K` threads = `~56 GB` stack memory + collapse. With async non-blocking I/O (Go goroutines / Netty / Tokio / `asyncio`), `75K` sockets spread across **30–50 stateless dispatcher pods** is only `~1,500–2,500` lightweight tasks/pod!

### Storage Sizing
- **Event + Delivery Attempt Logs (Hot 7–30 days):**
  - `50K events/s * 2 KB` = `100 MB/s` raw $\rightarrow$ `~8.6 TB/day` (compressed `~2.5 TB/day`).
  - Keep **3–7 days** in Kafka + operational log store (ClickHouse/Cassandra/partitioned Postgres) and tier older logs/payloads to S3/GCS.
- **Subscription Cache:** `100K` endpoints $\times$ `1 KB` = **`100 MB`** (fits completely in Redis + local LRU cache on routers!).

---

## 3. Data Model, Schemas & API Contracts (09–13 min)

### Core Schemas

#### 1. `Subscription` (Control Plane — Postgres + Redis Cache)
| Field | Type | Notes |
| :--- | :--- | :--- |
| `subscription_id` | `UUID` | Primary Key |
| `tenant_id` | `UUID` | Owner / noisy-neighbor quota scope |
| `endpoint_url` | `TEXT` | Must be `https://`, validated against SSRF |
| `event_types` | `TEXT[]` | e.g., `["invoice.paid", "charge.*"]` |
| `secrets` | `JSONB` | `[{id, ciphertext, created_at, expires_at}]` (supports 2 active secrets during rotation) |
| `max_rps` / `max_inflight` | `INT` | Per-endpoint rate limit & bulkhead cap |
| `status` | `ENUM` | `ACTIVE`, `PAUSED`, `CIRCUIT_OPEN`, `DISABLED` |

#### 2. `Event` (Immutable Domain Fact)
| Field | Type | Notes |
| :--- | :--- | :--- |
| `event_id` | `UUID` | Unique event ID (also sent in webhook payload & header) |
| `tenant_id` | `UUID` | Partition key / scoping |
| `idempotency_key` | `VARCHAR` | Producer-supplied key; `UNIQUE (tenant_id, idempotency_key)` |
| `event_type` | `VARCHAR` | e.g., `invoice.paid` |
| `ordering_key` | `VARCHAR` | Optional (e.g., `customer_123`) for strict FIFO mode |
| `payload` | `JSONB` | Immutable event body |
| `created_at` | `TIMESTAMP` | Ingestion timestamp |

#### 3. `DeliveryAttempt` (Append-Only Audit Log + Retry State)
| Field | Type | Notes |
| :--- | :--- | :--- |
| `delivery_id` | `UUID` | Unique per `(event_id, subscription_id)` |
| `attempt_num` | `INT` | `1..N` (e.g., max `8` attempts over ~24–72h) |
| `status` | `ENUM` | `PENDING`, `SUCCEEDED`, `RETRY_SCHEDULED`, `DEAD_LETTERED` |
| `http_status` | `INT` | `200`, `429`, `503`, or `0` on timeout/DNS/SSRF |
| `latency_ms` | `INT` | End-to-end HTTP call duration |
| `next_retry_at` | `TIMESTAMP` | Computed via Exponential Backoff + Full Jitter |
| `response_snippet` | `VARCHAR(512)` | Truncated first 512 bytes for customer debugging |

### API & Webhook Delivery Contracts
- **Ingest Event:** `POST /v1/events` with header `Idempotency-Key: <key>` $\rightarrow$ returns `202 Accepted` (`{"event_id": "...", "deduplicated": false}`).
- **Manage Subscriptions & Rotate Secrets:** `POST /v1/subscriptions`, `POST /v1/subscriptions/{id}/rotate-secret` (adds new secret while keeping old secret valid for e.g. 24 hours).
- **DLQ Replay:** `POST /v1/subscriptions/{id}/replay` (`{"from_ts": ..., "to_ts": ...}` or `delivery_ids`).
- **Outbound HTTP Contract (Standardized Semantics):**
  - Headers: `X-Webhook-Id` (`delivery_id`), `X-Event-Id`, `X-Webhook-Signature: t=1700000000,v1=<hex>,v1=<old_hex>`.
  - **`2xx`**: Acknowledge delivery (`SUCCEEDED`).
  - **`429 Too Many Requests`**: Respect `Retry-After` header if bounded (e.g. `<= 1h`), shrink per-endpoint token bucket.
  - **`5xx`, `408`, Timeout, Connection Reset**: Retryable transient error $\rightarrow$ schedule backoff retry.
  - **`4xx` (except `408`/`429`)** or **`3xx` Redirects** (never auto-follow redirects—prevents SSRF bypass!): Non-retryable client configuration error $\rightarrow$ move straight to `DLQ` (or alert after brief verification).

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart LR
    Prod(["Internal Producers\n(Payments / Orders)"]) -->|"POST /v1/events\nIdempotency-Key"| IngestAPI["Producer Ingestion API\n+ Deduplicator (Redis/DB)"]
    IngestAPI -->|"Durable Append"| EventKafka["Event Ingestion Kafka\n(Partitioned by tenant_id)"]

    EventKafka --> Router["Subscription Router\n(Match event_type -> Sub Cache)"]
    SubDB[("Subscription DB\nPostgres + Redis Cache")] -.->|"Active Subs & Secrets"| Router

    Router -->|"Fast Lane\n(Healthy Endpoints)"| FastQ["Delivery Queues\n(Sharded / Virtual Queues)"]
    Router -->|"Slow Lane\n(Degraded Endpoints)"| SlowQ["Isolated Slow-Lane\nQueues"]

    FastQ --> Dispatch["Stateless Delivery Dispatchers\n(Async HTTP Pool + SSRF Guard\n+ HMAC Signer)"]
    SlowQ --> Dispatch

    Dispatch <-->|"Token Bucket + Concurrency Cap\n+ Circuit Breaker"| Limiter["Per-Endpoint Limiter &\nCircuit Breaker State (Redis/Local)"]
    Dispatch -->|"HTTPS POST + t,v1 sig"| Target(["Customer Webhook Endpoints"])

    Dispatch -->|"Transient Fail\n(5xx / 429 / Timeout)"| RetryQ["Delay / Retry Tiers\n(10s, 1m, 5m, 30m, 2h...)"]
    RetryQ -->|"Due Time Reached"| FastQ

    Dispatch -->|"Max Retries Exhausted\nor Terminal 4xx"| DLQ[("Dead Letter Queue\n+ Delivery Log Store")]
    DLQ --> Replay["Replay Console / API"]
    Replay -->|"Re-enqueue"| FastQ
```

### End-to-End Flow
1. **Durable Idempotent Ingestion:** Producer calls `POST /v1/events` with `Idempotency-Key`. The Ingestion API checks the deduplication store; if new, it writes to **Event Kafka** (`acks=all`) and returns `202 Accepted` in `< 10 ms`.
2. **Fan-Out Routing:** The **Subscription Router** reads events from Kafka, looks up active subscriptions matching `(tenant_id, event_type)` from cached metadata, creates `delivery_id` tasks, and routes each to either the **Fast Lane** or **Slow Lane** depending on the target endpoint's health score.
3. **Guarded Dispatch:** **Delivery Dispatchers** enforce per-endpoint concurrency caps (bulkhead) and rate limits, check the endpoint's **Circuit Breaker**, resolve DNS + run **SSRF validation** (pinning the validated IP), compute the **HMAC signature**, and execute HTTPS `POST` with a strict timeout (e.g., `5–10s`, no redirects).
4. **Retry or DLQ:** On `2xx`, mark `SUCCEEDED`. On transient failure, push to the appropriate **Delay/Retry tier** (computed with Exponential Backoff + Full Jitter). After `N` attempts (or terminal `4xx`), write to **DLQ** for customer inspection and replay.

---

## 5. Deep Dive #1: Head-of-Line Blocking & Slow-Endpoint Isolation (17–24 min)

This is the **#1 architectural differentiator** in a Webhook Delivery System interview.

### 5.1 Why Naive Shared Queues Collapse
Suppose `100,000` endpoints share a 32-partition Kafka topic `deliveries`.
- Customer A's endpoint (`evil-slow.com`) hangs for `30s` before timing out.
- Customer B's endpoint (`fast-shop.com`) responds in `40 ms`, and happens to land on **the same Kafka partition** behind 1,000 events for Customer A.
- Because Kafka consumer workers process partitions sequentially (or exhaust a shared thread/semaphore pool waiting on Customer A's 30s timeouts), **Customer B's webhooks stall for minutes/hours** even though Customer B is completely healthy!

### 5.2 Four Layers of Isolation (How Stripe / Svix Solve HoL)
1. **Per-Endpoint Virtual Queues + Fair Scheduling (DRR / Weighted Fair Queueing):**
   - Instead of one giant FIFO per worker, store pending deliveries keyed by `endpoint_id` (e.g., Redis Streams/Sorted Sets, or sharded queue engines like RabbitMQ/Postgres-backed virtual queues / RocksDB-backed per-key queues).
   - Dispatchers pull batches using **Deficit Round-Robin (DRR)** or randomized shuffle across active `endpoint_id`s so a spike of `1M` events for Customer A cannot starve Customer B's `10` events.
2. **Tiered Fast vs. Slow Lanes (Topic Segregation):**
   - Maintain separate Kafka topics / worker pools: **`fast-lane`** (endpoints with p95 `< 1s` and error rate `< 5%`) and **`slow-lane`** (endpoints timing out, throwing `5xx`, or hitting `429`).
   - The moment an endpoint's health degrades, the Router/Dispatcher **demotes** its traffic to `slow-lane` workers with lower concurrency and longer timeouts—protecting `fast-lane` SLA (`< 1–5s`).
3. **Per-Endpoint Concurrency Caps (Bulkhead):**
   - Cap in-flight HTTP requests per `endpoint_id` (e.g., `max_inflight = 10` or customer-configured `max_rps`). Even if Customer A receives `10,000 events/s`, at most `10` dispatcher sockets are tied up by Customer A at any instant!
4. **Per-Endpoint Circuit Breaker:**
   - If an endpoint hits e.g. `10` consecutive failures (or `> 80%` failure over 50 calls), trip its breaker **`OPEN`** for a cooldown (e.g., `60s` $\rightarrow$ `5m`).
   - While `OPEN`, tasks **skip the 10-second network timeout entirely** and go straight to the retry/delay queue (or fast-fail to DLQ if endpoint is dead for days), saving 100% of socket & CPU waste.
   - Transition to **`HALF_OPEN`** after cooldown: allow `1` probe delivery; close breaker on `2xx`, re-open on failure.

---

## 6. Deep Dive #2: Retry Policies, Deduplication & Ordering (24–31 min)

### 6.1 Exponential Backoff + Full Jitter (Preventing Thundering Herds)
- **Schedule:** Retry over ~24–72 hours (e.g., 8 attempts: `5s, 30s, 2m, 10m, 30m, 2h, 6h, 12h`).
- **Formula (Full Jitter):**
  $$\text{delay} = \text{random}\Big(0,\ \min(\text{max\_delay},\ \text{base\_delay} \times 2^{\text{attempt}})\Big)$$
  - *Why Full Jitter?* If a major cloud region goes down for 5 minutes and 50,000 endpoints fail together, fixed exponential backoff causes all 50,000 endpoints to wake up at the exact same second (`t+30s`, `t+120s`) and DDoS both your egress and recovering customers. Full Jitter spreads retries smoothly!
- **Delay Queue Mechanics (Why Kafka Alone Doesn't Have Arbitrary Delay):**
  - **Option A — Multi-Tier Delay Topics:** Create fixed delay Kafka topics (`delay_10s`, `delay_1m`, `delay_5m`, `delay_30m`, `delay_2h`). A consumer reads messages whose `deliver_at <= now()` (since messages in a single delay tier have fixed offset duration, timestamps are roughly monotonic—pause the consumer until head-of-line `deliver_at` arrives!).
  - **Option B — Time-Bucketed Redis Sorted Sets (`ZSET`) / Timing Wheel + DB:** `ZADD retry_bucket:<minute> <deliver_at_epoch> <delivery_id>`. A timer scheduler pops `ZRANGEBYSCORE ... -inf <now>` every second and re-enqueues into `fast-lane` / `slow-lane`.

### 6.2 Two-Sided Deduplication (Ingestion + Delivery)
Webhooks are **At-Least-Once**—network drops *after* a customer processes a webhook (or producer retries *before* seeing `202`) create duplicates.

1. **Producer-to-Platform Deduplication (Ingestion):**
   - Producer sends `Idempotency-Key` (or deterministic `event_id`).
   - Check Redis `SETNX idem:<tenant_id>:<key> <event_id> EX 86400` backed by unique constraint `UNIQUE (tenant_id, idempotency_key)` in DB for durability beyond Redis TTL.
   - Duplicate call returns the original `202 Accepted` + `event_id` without re-enqueueing to Kafka.
2. **Router-to-Dispatcher Deduplication:**
   - Deterministic `delivery_id = hash(event_id, subscription_id)` prevents fan-out crashes from creating duplicate delivery records.
3. **Platform-to-Customer Deduplication (Receiver Contract):**
   - Include a stable `event_id` and `delivery_id` in both the JSON body and `X-Webhook-Id` header.
   - Document clearly for customers: *"Your webhook handler must be idempotent—store processed `X-Webhook-Id`s in Redis/DB (`INSERT ... ON CONFLICT DO NOTHING`) because retries can redeliver an event if your `200 OK` timed out in transit."*

### 6.3 Dead Letter Queue (DLQ) & Safe Replay
- When `attempt_num > max_attempts` (or terminal `400`/`404`/`410 Gone`), move delivery to `DEAD_LETTERED` in the DLQ store, auto-pause/notify the tenant via email/dashboard if an endpoint fails continuously for e.g. 7 days.
- **Replay:** Rate-limit replays (e.g., trickle `100 RPS` per endpoint) so replaying 500,000 DLQ events after a customer outage doesn't immediately knock the customer back offline!

### 6.4 Optional Per-Entity Ordering
- **Default = Unordered (Best Effort):** Strict global ordering destroys throughput and causes HoL blocking whenever 1 event retries.
- **When Required (e.g., `order.created` before `order.shipped`):**
  1. Partition by `(subscription_id, ordering_key)` with `max_inflight = 1` per `(subscription_id, ordering_key)`—so `order_1` retries don't block `order_2`.
  2. Even better: include a monotonic **`sequence_num`** or **`updated_at`** inside the webhook payload (and encourage thin "ping + fetch latest state" webhooks) so receivers ignore stale out-of-order events!

---

## 7. Deep Dive #3: Security & Integrity (31–36 min)

### 7.1 HMAC-SHA256 Signing & Anti-Replay (`t=<ts>,v1=<sig>`)
- **Why sign `timestamp + "." + raw_body`?**
  - Signing the raw body alone prevents tampering, **not replay attacks** (an attacker intercepting a valid webhook could replay it hours later).
  - Format (Stripe standard):
    ```text
    X-Webhook-Signature: t=1710000123,v1=5257a869e7ecebeda32affa62cdca3fa51cad7e77a0e56ff536d0ce8e108d8bd
    ```
  - Signed payload: `f"{timestamp}.{raw_json_bytes}"`, computed via `HMAC-SHA256(secret, signed_payload)`.
- **Verification Rules (on Receiver):**
  1. Parse `t` and all `v1` signatures.
  2. Reject if `abs(now - t) > 300s` (5-minute tolerance window kills replay attacks!).
  3. Compute expected HMAC and compare using **constant-time equality** (`hmac.compare_digest` / `crypto.timingSafeEqual`) to prevent timing side-channel attacks.

### 7.2 Zero-Downtime Secret Rotation (Dual-Signing Window)
- Rotating a webhook secret instantaneously breaks the customer's server during deployment!
- **Solution:** Support a **dual-signing transition window** (e.g., 24 hours):
  1. Customer clicks "Rotate Secret" $\rightarrow$ system generates `secret_new` (`PRIMARY`) and marks `secret_old` as `EXPIRING` (`expires_at = now + 24h`).
  2. During the window, the Signer emits **both** signatures in the header:
     `X-Webhook-Signature: t=1710000123,v1=<sig_new>,v1=<sig_old>`.
  3. Customer deploys `secret_new` and verifies *any* matching `v1` signature; once `expires_at` passes (or customer clicks "Expire old secret"), `secret_old` is dropped.

### 7.3 SSRF Defense (Critical for Any Outbound Fetcher!)
Because customers provide arbitrary `endpoint_url`s, an attacker could register `https://169.254.169.254/latest/meta-data/` or `http://10.0.1.5:8080/internal-admin` and turn your dispatcher fleet into an internal network scanner!
- **Defense-in-Depth Checklist:**
  1. **Scheme & Port Lock:** Only allow `https://` on port `443` (or `http://` only in sandbox mode).
  2. **Block Private / Special-Use CIDRs:** Reject loopback (`127.0.0.0/8`, `::1`), RFC1918 (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), link-local / cloud metadata (`169.254.0.0/16`, `fe80::/10`), CGNAT (`100.64.0.0/10`), and multicast/unspecified (`0.0.0.0/8`).
  3. **Defeat DNS Rebinding (Validate at Dial Time, Not Just Registration!):**
     - An attacker's DNS can return `93.184.216.34` at subscription registration, then flip TTL=0 to `127.0.0.1` at delivery time!
     - **Fix:** Resolve DNS inside a custom HTTP client `dialer` / egress proxy, validate **every resolved IP** against the CIDR blocklist right before `connect()`, and **connect directly to that validated IP** (preserving TLS SNI `server_name = hostname`).
  4. **Disable HTTP Redirects:** Never follow `301`/`302`/`307` redirects (an external server could redirect to `http://169.254.169.254/`).
  5. **Network-Level Egress Sandbox:** Run dispatchers in an isolated VPC/egress subnet with NetworkPolicies denying all RFC1918/metadata traffic at the firewall level.

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class WebhookService {
        -IdempotencyStore dedupStore
        -SubscriptionRegistry registry
        -IsolatedDispatcher dispatcher
        +ingestEvent(Event, idempotencyKey) IngestResult
        +processDeliveries() void
    }
    class SubscriptionRegistry {
        -Map~String, List~Subscription~~ byTenant
        +register(Subscription) void
        +rotateSecret(subId, newSecret, graceSec) void
        +matchSubscriptions(tenantId, eventType) List~Subscription~
    }
    class IdempotencyStore {
        +checkAndStore(tenantId, key, eventId) Tuple~bool, String~
    }
    class SSRFValidator {
        +validateUrlAndResolve(url) List~IPAddress~
        +isBlockedIp(ip) bool
    }
    class HmacSigner {
        +sign(secrets, timestamp, payload) String
        +verify(secrets, header, payload, now, tolerance) bool
    }
    class IsolatedDispatcher {
        -Map~String, EndpointQueue~ virtualQueues
        -Map~String, CircuitBreaker~ breakers
        -Map~String, Semaphore~ bulkheads
        -RetryScheduler retryScheduler
        -DeadLetterQueue dlq
        +dispatchRoundRobin() void
    }
    class RetryScheduler {
        -PriorityQueue~RetryTask~ delayHeap
        +scheduleRetry(task, attempt, retryAfter) float
        +popDue(now) List~DeliveryTask~
    }
    class DeadLetterQueue {
        +push(DeliveryTask, reason) void
        +replay(subId, limit) List~DeliveryTask~
    }

    WebhookService --> IdempotencyStore
    WebhookService --> SubscriptionRegistry
    WebhookService --> IsolatedDispatcher
    IsolatedDispatcher --> SSRFValidator
    IsolatedDispatcher --> HmacSigner
    IsolatedDispatcher --> RetryScheduler
    IsolatedDispatcher --> DeadLetterQueue
```

### Key LLD Patterns & Why They Impress Interviewers
1. **Per-Endpoint Virtual Queues + Deficit Round-Robin (`IsolatedDispatcher`):** Decouples `endpoint_id` queues in memory/storage so one stalled endpoint never blocks other tenants' deliveries.
2. **Bulkhead + Circuit Breaker per `endpoint_id`:** Limits max concurrent flights per endpoint (`Semaphore`) and short-circuits failing endpoints (`OPEN -> HALF_OPEN -> CLOSED`) without waiting on network timeouts.
3. **Full-Jitter Backoff Strategy (`RetryScheduler`):** Uses min-heap / timing wheel to schedule retries with `uniform(0, min(cap, base * 2^attempt))` and respects `Retry-After` on `429`.
4. **Dual-Secret Ring (`HmacSigner`):** Signs with all non-expired secrets (`v1=...,v1=...`) and verifies in constant time with replay-window enforcement.
5. **Dial-Time SSRF Guard (`SSRFValidator`):** Resolves and checks IPs at dispatch time (blocking private/metadata CIDRs and DNS rebinding) before any socket opens.

*(See runnable reference implementation in [webhook_delivery_system_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/webhook_delivery_system_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **Golden Signals & Alerting:** Track `ingestion_lag_ms`, `fast_lane_queue_depth`, `slow_lane_queue_depth`, `delivery_latency_p95` (split by fast vs slow lane!), `circuit_breaker_open_count`, and `dlq_rate`.
- **Auto-Disable Dead Endpoints:** If an endpoint stays `100%` failed for `7–14` consecutive days, automatically pause the subscription and notify the tenant via email/dashboard so abandoned URLs don't waste retries forever.
- **Response Handling Safety:** Cap read size on customer HTTP responses (e.g., read at most `4 KB`, discard/close body immediately) so a malicious endpoint cannot OOM your dispatcher by streaming a `10 GB` response!

### Top 10 Rapid-Fire Interview Follow-ups
1. **Why not just use one big Kafka topic with 100 consumer threads?**
   - A single slow endpoint causes **Head-of-Line blocking** on its partition and monopolizes consumer threads while waiting on 10s timeouts, hurting healthy endpoints.
2. **How do you prevent a customer from DDoSing themselves after an outage recovers?**
   - Enforce per-endpoint `max_rps` + `max_inflight` bulkheads, spread retries with **Full Jitter**, and rate-limit **DLQ replays** ("trickle replay").
3. **What HTTP status codes should be retried vs. immediately dead-lettered?**
   - Retry: `408`, `429`, `500–599`, network/TLS/DNS timeouts. Terminal (DLQ): `400`, `401`, `403`, `404`, `410`, and `3xx` redirects.
4. **How do you handle `429 Too Many Requests` from a customer endpoint?**
   - Honor `Retry-After` (clamped to a max like `1h`), reduce the endpoint's local token bucket refill rate (AIMD backoff), and demote to the slow lane.
5. **How do you guarantee webhook authenticity without mTLS for every customer?**
   - **HMAC-SHA256** (`t=<ts>,v1=<sig>`) over `timestamp + "." + raw_body` using a shared per-subscription secret, verified with constant-time compare and `±5 min` timestamp tolerance.
6. **How do you rotate webhook secrets with zero dropped events?**
   - Maintain up to 2 active secrets during a 24h grace window and include **both** `v1=` signatures in the `X-Webhook-Signature` header (`dual-signing`).
7. **How does DNS rebinding bypass naive SSRF checks, and how do you stop it?**
   - Checking the URL only when registered fails if the attacker changes DNS TTL=0 to `127.0.0.1` later. Resolve DNS at **dispatch time**, verify every IP against private/metadata CIDRs, disable HTTP redirects, and dial the validated IP directly.
8. **Can you guarantee strict FIFO ordering of webhooks?**
   - Only per `(subscription_id, ordering_key)` with `max_inflight = 1`, which sacrifices throughput if an earlier event stalls. Better practice: include `sequence_num`/`updated_at` in payloads or send thin notification webhooks.
9. **How do you implement arbitrary retry delays (e.g., 2 hours) on top of Kafka?**
   - Use **tiered delay topics** (`10s`, `1m`, `5m`, `30m`, `2h`) where consumers pause until the message's `deliver_at` timestamp, or store delayed jobs in a **time-bucketed DB/Redis ZSET** polled by a scheduler.
10. **What if a customer's endpoint returns `200 OK` after `11s`, just after our `10s` timeout fired?**
    - That triggers an at-least-once retry. Sending a deterministic `event_id` and `X-Webhook-Id` lets the customer deduplicate safely on their side.

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: we ingest events through an **idempotent API** backed by **Kafka** (`50K events/s`), fan out via a cached **Subscription Router**, and isolate deliveries using **per-endpoint virtual queues, fast/slow lane segregation, concurrency bulkheads, and circuit breakers** so one stalled customer never degrades healthy endpoints. Transient failures retry via **Exponential Backoff + Full Jitter** in tiered delay queues before landing in a **rate-limited replayable DLQ**. Finally, we secure deliveries end-to-end with **timestamped HMAC-SHA256 signatures** supporting **dual-secret rotation** and **dial-time SSRF validation**."*
