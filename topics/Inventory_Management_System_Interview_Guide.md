# Inventory Management System (Concurrency & Reservation) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can lead a 45-minute System Design interview for a **High-Concurrency Inventory Management System (Reservation, Multi-Warehouse Allocation, Concurrency Control & Ledger Reconciliation)** from scratch—covering **HLD**, **Optimistic vs Pessimistic Locking vs Atomic Conditional Updates**, **Time-Bounded Reservations & TTL Expiry**, **Hot-SKU Inventory Splitting**, **Immutable Stock Ledger**, and **clean LLD**—without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Framing** | Functional (`check availability`, `reserve with TTL`, `confirm/commit`, `release/cancel`, `restock/adjust`), Non-functional (**zero overselling**, strong CP consistency on writes, `< 30 ms` p99 reservation, multi-item atomic reserve), **Read Cache vs Write Source of Truth**. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `100M` SKUs across `50` warehouses = `500M` `(sku, warehouse)` rows (`~100 GB` DB), Read QPS (`~100k` availability checks/s), Write QPS (`~5k` avg, `~50k` peak reservations/s), Hot-SKU contention math. |
| **09–13 min** | **3. API Design & Data Model** | gRPC/REST APIs (`Reserve`, `Confirm`, `Release`, `Restock`, `GetAvailability`), `inventory_items` table (`available`, `reserved`, `version`), `reservations` table (TTL + idempotency), `inventory_ledger` (append-only audit log). |
| **13–19 min** | **4. High-Level Architecture** | Read Path (Redis availability cache), Write Path (Sharded Inventory DB by `sku_id`), Multi-Warehouse Allocation Router, Expiration Reaper / Delay Queue, CDC -> Kafka -> Cache & Analytics. |
| **19–27 min** | **5. Deep Dive #1: Concurrency Control & Zero Overselling** | Why `READ -> CHECK -> UPDATE` fails (lost update race), **Atomic Conditional Update** (`available >= qty`), **Pessimistic (`SELECT FOR UPDATE` + canonical lock ordering to avoid deadlocks)** vs **Optimistic Locking (`version`)**, and **Why we don't lock the DB row during Payment**. |
| **27–35 min** | **6. Deep Dive #2: TTL Reservations, Multi-Item Atomicity & Hot SKUs** | Reservation State Machine (`RESERVED -> CONFIRMED / RELEASED / EXPIRED`), Delayed-Queue vs Sweeper Reaper for expiry, **Canonical Deadlock-Free Multi-SKU Locking**, **Inventory Sharding / Bucket Splitting** for hot SKUs (`sku#0..15`). |
| **35–38 min** | **7. Deep Dive #3: Multi-Warehouse Allocation & Ledger Reconciliation** | Proximity + split-shipment cost scoring, immutable double-entry `inventory_ledger` for accounting/reconciliation, handling returns & damaged goods. |
| **38–43 min** | **8. LLD (Low-Level Design)** | Class diagram, `InventoryService`, `WarehouseAllocationStrategy`, `ReservationManager` (state machine + TTL reaper), `StockBucketSplitter` (hot-SKU sharding), `InventoryLedger`. |
| **43–45 min** | **9. Edge Cases & Rapid-Fire Q&A** | Expired reservation races with late `Confirm`, partial multi-item failure, Redis vs DB source of truth drift, warehouse negative adjustment (`damaged < reserved`), idempotent `Release`. |

---

## 1. Requirements & Core Framing (00–05 min)

### Functional Requirements (FR)
1. **Availability Query:** Return real-time or near-real-time sellable quantity (`available_qty`) for `(sku_id, zip/region)` across warehouses.
2. **Idempotent Multi-Item Reservation (`Reserve`):** Atomically reserve `qty` for one or more SKUs on behalf of an order/checkout for a bounded `TTL` (e.g., `10–15 minutes`). Either **all** requested SKUs reserve or **none** do.
3. **Commit / Confirm (`Confirm`):** Convert a `RESERVED` hold into permanently deducted (`COMMITTED`) stock once payment succeeds.
4. **Release / Cancel (`Release` / `Expire`):** Return `reserved_qty` back to `available_qty` on payment failure, user cancellation, or TTL expiration.
5. **Restock & Audit Adjustments (`Restock` / `Adjust`):** Warehouse receives shipments, processes returns, or writes off damaged units with a full immutable audit trail.

### Non-Functional Requirements (NFR)
1. **Zero Overselling (Invariant: `available >= 0` AND `reserved >= 0` ALWAYS):** Strictly CP / ACID on all stock mutations.
2. **Deadlock-Free Multi-SKU Concurrency:** Concurrent orders sharing overlapping SKUs (`Order 1: [A, B]`, `Order 2: [B, A]`) must never deadlock.
3. **Low Latency & High Throughput:** `< 30 ms` p99 for `Reserve`/`Confirm`; gracefully scale hot SKUs beyond single-row lock limits.
4. **Auditability & Idempotency:** Every mutation is idempotent (`reservation_id` / `request_id`) and recorded in an append-only ledger.

> **Interview Tip — Clarify the #1 Confusion Upfront:**
> *"Should inventory be decremented when a user adds to cart, or only when checkout starts?"*
> **Standard Answer:** **Never reserve on Add-to-Cart** (bots would DoS stock for free). Reserve **only at Checkout initiation** with a `10-min TTL`, and finalize (`Confirm`) on Payment success.

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

1. **Data Size:**
   - `100M` distinct SKUs $\times$ average `5` warehouses per SKU = **`500M` inventory rows**.
   - Row size (`sku_id`, `warehouse_id`, `available`, `reserved`, `version`, `updated_at`) $\approx 128\text{ bytes} \implies 500\text{M} \times 128\text{ B} \approx \mathbf{64\text{ GB}}$ (+ indexes $\approx \mathbf{150\text{ GB}}$).
   - *Takeaway:* Easily fits across **16–32 PostgreSQL/MySQL shards** (or CockroachDB/Spanner) partitioned by `hash(sku_id)`.
2. **Active Reservations:**
   - `5,000` checkouts/sec $\times$ `600s` (10-min TTL) = **`3M` active reservation rows** at any instant ($\approx 1\text{ GB}$, hot in buffer pool).
3. **Read vs Write QPS:**
   - Availability checks (PDP/search): `~100,000 QPS` $\to$ served from Redis read-through cache (`1–2s` TTL or CDC-invalidated).
   - Reservations/Confirms/Releases: `~5,000 avg QPS`, **`~50,000 peak QPS`**.
4. **Hot-Row Bottleneck Math:**
   - A single Postgres row lock taking `2 ms` per transaction caps out at **`1,000 / 2 = 500 TPS`**!
   - For a hot SKU seeing `10,000 TPS`, **single-row locking collapses** $\implies$ requires **Inventory Bucket Splitting** (sharding 1 SKU into `K = 32` buckets: `32 * 500 = 16,000 TPS`).

---

## 3. API Design & Data Model (09–13 min)

### gRPC / REST API

```http
GET /v1/inventory/{sku_id}?zip=94105
  -> 200 { sku_id, total_available: 42, status: "IN_STOCK", warehouses: [...] }

POST /v1/inventory/reservations   (Idempotent via reservation_id)
  Body: { reservation_id: "res_uuid", ttl_seconds: 600, items: [{ sku_id, qty }], destination_zip: "94105" }
  -> 201 { reservation_id, status: "RESERVED", allocations: [{ sku_id, warehouse_id, qty }], expires_at }
  # 409 CONFLICT if insufficient stock

POST /v1/inventory/reservations/{reservation_id}/confirm
  -> 200 { reservation_id, status: "CONFIRMED" }
  # 410 GONE / 409 CONFLICT if already EXPIRED or RELEASED

POST /v1/inventory/reservations/{reservation_id}/release
  -> 200 { reservation_id, status: "RELEASED" }

POST /v1/inventory/adjustments   (Idempotency-Key: adj_uuid)
  Body: { sku_id, warehouse_id, delta: +500, reason: "RESTOCK" | "RETURN" | "DAMAGE" }
```

### Core Relational Schema (Sharded by `sku_id`!)

> **Key Sharding Insight:** Always shard `inventory` by `sku_id` (NOT `warehouse_id`), because a popular SKU across 50 warehouses has its records colocated or consistently routed, and all mutations for a single SKU stay on one shard!

```sql
-- 1. Live Stock State (Bucketed for hot SKUs: bucket_id = 0 default, 0..K-1 for hot SKUs)
CREATE TABLE inventory_stock (
    sku_id        VARCHAR(64) NOT NULL,
    warehouse_id  VARCHAR(32) NOT NULL,
    bucket_id     INT NOT NULL DEFAULT 0,
    available_qty INT NOT NULL CHECK (available_qty >= 0),
    reserved_qty  INT NOT NULL CHECK (reserved_qty >= 0),
    version       BIGINT NOT NULL DEFAULT 1,
    PRIMARY KEY (sku_id, warehouse_id, bucket_id)
);

-- 2. Time-Bounded Reservations (Idempotency + TTL)
CREATE TABLE reservations (
    reservation_id VARCHAR(64) PRIMARY KEY,
    status         VARCHAR(16) NOT NULL, -- RESERVED | CONFIRMED | RELEASED | EXPIRED
    expires_at_ms  BIGINT NOT NULL,
    created_at_ms  BIGINT NOT NULL,
    INDEX idx_expiry (status, expires_at_ms)
);

CREATE TABLE reservation_items (
    reservation_id VARCHAR(64) NOT NULL,
    sku_id         VARCHAR(64) NOT NULL,
    warehouse_id   VARCHAR(32) NOT NULL,
    bucket_id      INT NOT NULL,
    qty            INT NOT NULL CHECK (qty > 0),
    PRIMARY KEY (reservation_id, sku_id, warehouse_id, bucket_id)
);

-- 3. Immutable Double-Entry Audit Ledger
CREATE TABLE inventory_ledger (
    ledger_id      BIGINT PRIMARY KEY,
    sku_id         VARCHAR(64) NOT NULL,
    warehouse_id   VARCHAR(32) NOT NULL,
    reference_id   VARCHAR(64) NOT NULL, -- reservation_id or adjustment_id
    event_type     VARCHAR(24) NOT NULL, -- RESERVE | CONFIRM | RELEASE | EXPIRE | RESTOCK
    delta_avail    INT NOT NULL,
    delta_reserved INT NOT NULL,
    created_at_ms  BIGINT NOT NULL
);
```

---

## 4. High-Level Architecture (13–19 min)

```mermaid
flowchart TB
    Callers["Checkout / Order / WMS Services"] --> Router["Inventory API / Shard Router<br/>(Consistent Hash by sku_id)"]

    subgraph ReadTier["Fast Read Path"]
        Router -->|GetAvailability| Redis[("Redis Read Cache<br/>(Short TTL + CDC Invalidation)")]
    end

    subgraph WriteTier["Sharded Inventory Core (CP / ACID)"]
        Router -->|"Reserve / Confirm / Release"| Alloc["Warehouse Allocator +<br/>Hot-SKU Bucket Router"]
        Alloc --> Shard1[("Inventory DB Shard 1<br/>(SKUs A-M + Ledger)")]
        Alloc --> Shard2[("Inventory DB Shard 2<br/>(SKUs N-Z + Ledger)")]
    end

    subgraph ExpirySubsystem["TTL Expiration & Recovery"]
        DelayQ["Delay Queue / Timer Wheel<br/>(or Partitioned DB Reaper)"] -->|"On TTL Expiry"| Router
    end

    Shard1 -->|"Outbox / CDC"| Kafka[("Kafka")]
    Shard2 -->|"Outbox / CDC"| Kafka
    Kafka -->|"Invalidate / Update"| Redis
    Kafka --> Analytics["Reconciliation & Low-Stock Alerts"]
```

### Reservation -> Payment -> Confirm / Expire Sequence

```mermaid
sequenceDiagram
    participant Chk as Checkout Service
    participant Inv as Inventory Service
    participant DB as Inventory Shard (ACID)
    participant DQ as Delay Queue (TTL=10m)

    Chk->>Inv: Reserve(res_id="R1", items=[SKU_A:2])
    Inv->>DB: BEGIN TX (Canonical order by sku_id)
    DB->>DB: UPDATE inventory_stock SET available = available - 2, reserved = reserved + 2 WHERE sku='SKU_A' AND available >= 2
    DB->>DB: INSERT reservations(R1, RESERVED, expires=t+10m) + ledger
    DB-->>Inv: COMMIT OK
    Inv->>DQ: Enqueue ExpireCheck(R1, delay=10m)
    Inv-->>Chk: 201 RESERVED

    alt Payment Succeeds within 10m
        Chk->>Inv: Confirm(R1)
        Inv->>DB: BEGIN TX: UPDATE reservations SET status='CONFIRMED' WHERE id='R1' AND status='RESERVED'
        DB->>DB: UPDATE inventory_stock SET reserved = reserved - 2
        DB-->>Inv: COMMIT OK
    else User Abandons (10m passes)
        DQ->>Inv: ExpireIfStillReserved(R1)
        Inv->>DB: BEGIN TX: UPDATE reservations SET status='EXPIRED' WHERE id='R1' AND status='RESERVED' AND now >= expires_at
        DB->>DB: UPDATE inventory_stock SET available = available + 2, reserved = reserved - 2
        DB-->>Inv: COMMIT OK
    end
```

---

## 5. Deep Dive #1: Concurrency Control & Zero Overselling (19–27 min)

### 5.1 Why Read-Check-Write Fails
```python
# BROKEN: Two threads both read available=1, both pass `if available >= 1`, both write 0 -> OVERSELL!
avail = db.query("SELECT available FROM stock WHERE sku='A'")
if avail >= 1:
    db.execute("UPDATE stock SET available = available - 1")
```

### 5.2 Comparing the 4 Production Approaches

| Mechanism | How It Works | Pros | Cons / When to Use |
| :--- | :--- | :--- | :--- |
| **1. Atomic Conditional Update (Recommended Default)** | `UPDATE stock SET available = available - :q, reserved = reserved + :q WHERE sku=:s AND available >= :q` | Single round-trip, no explicit `SELECT FOR UPDATE` lock held across app logic, DB check constraint guarantees `>= 0`. | Harder if you need complex multi-warehouse splitting logic before knowing which row to decrement. |
| **2. Pessimistic Locking (`SELECT ... FOR UPDATE`)** | Lock rows in DB TX, run multi-warehouse allocation in code, update, commit. | Great for multi-warehouse allocation; zero retry waste under high contention. | Holds row locks for full TX; **deadlock risk** on multi-SKU orders unless sorted canonically! |
| **3. Optimistic Locking (`CAS` with `version`)** | Read `(available, version)`, compute new values, `UPDATE ... WHERE version = :v`. | Zero lock wait on reads. | Terrible under high contention (90% of threads fail CAS and spin-retry!). Use only for low-contention admin edits. |
| **4. Redis `DECRBY` / Lua Script (Fast Path)** | Atomic single-threaded Lua check-and-decrement in Redis, async flush to DB. | Sub-millisecond latency (`50k+ QPS` per shard). | Redis failover can lose recent writes (`AOF everysec` = 1s data loss) $\implies$ only for Flash Sales with DB reconciliation, not general ledger truth! |

> **Golden Rule:** Never hold a DB transaction or row lock open while calling an external Payment Gateway! Instead, commit the short `Reserve` DB transaction in `< 10 ms` (moving `available -> reserved`), release DB locks, call Payment (`500–2000 ms`), and then run a second short `Confirm` or `Release` transaction.

---

## 6. Deep Dive #2: Deadlocks, TTL Expiry & Hot-SKU Sharding (27–35 min)

### 6.1 Deadlock-Free Multi-SKU Locking
Suppose Order 1 requests `[SKU-B, SKU-A]` and Order 2 requests `[SKU-A, SKU-B]`.
- If each locks rows in request order, Order 1 holds `B` waiting for `A`, Order 2 holds `A` waiting for `B` $\to$ **DB Deadlock!**
- **Fix (Canonical Lock Ordering):** Always sort requested items lexicographically by `(sku_id, warehouse_id, bucket_id)` **before** acquiring row locks or issuing conditional updates in a transaction! Zero circular waits = zero deadlocks.

### 6.2 Reservation TTL Expiration (Two Complementary Mechanisms)
1. **Event-Driven Delay Queue (Primary — Fast & Low DB Load):**
   - On `Reserve(R1, ttl=600s)`, publish a delayed message `(R1, deliver_at = now + 600s)` to Kafka Delay Topic / RabbitMQ / Redis ZSET / SQS Delay Queue.
   - At `t + 600s`, worker checks `status == RESERVED` and atomically transitions `RESERVED -> EXPIRED` (restoring `available += qty`).
2. **Sweeper Reaper Fallback (Safety Net):**
   - What if the delay queue message was lost or delayed? A lightweight cron sweeper runs every `30s`:
     `SELECT reservation_id FROM reservations WHERE status='RESERVED' AND expires_at_ms < :now LIMIT 500 FOR UPDATE SKIP LOCKED`
   - `SKIP LOCKED` lets multiple reaper workers sweep expired holds concurrently without blocking each other!

### 6.3 Hot-SKU Contention: Inventory Bucket Splitting
Suppose Taylor Swift drops `10,000` limited-edition vinyls (`SKU-VINYL`) and `20,000` users hit `Reserve` in 1 second:
- Single row `(SKU-VINYL, WH-1)` serializes all `20,000` TXs on **1 mutex** $\to$ massive lock-wait timeouts.
- **Solution (Sharded Stock Buckets):**
  - Split `10,000` units across `K = 16` (or `32`) sub-rows: `bucket_id = 0..15`, each starting with `625` units.
  - Incoming `Reserve` picks a bucket via `hash(user_id) % K` (or random bucket) $\to$ **`16x` parallel write throughput** with zero contention across buckets!
  - **Edge Case (Split Bucket / Last-Unit Fragmentation):** What if `bucket_3` has `0` units left while `bucket_7` still has `5` units?
    - If chosen bucket fails `available >= qty`, **fallback** to probing remaining buckets (or coalesce buckets when total stock drops below a threshold like `K * 5`).

---

## 7. Deep Dive #3: Multi-Warehouse Allocation & Ledger (35–38 min)

1. **Warehouse Allocation Strategy:**
   - Given `destination_zip`, rank candidate warehouses containing the SKU by:
     1. **Single-warehouse fulfillment first** (avoids 2 shipping boxes!).
     2. **Shipping cost / delivery SLA distance** (`haversine` or zone matrix).
     3. **Load balancing / highest stock ratio** (prevents draining one small warehouse).
2. **Cross-Shard Multi-SKU Reservations (When Order Needs SKU-A on Shard 1 & SKU-B on Shard 2):**
   - Within the same shard, use a single ACID transaction.
   - Across shards, use **Try-Confirm-Cancel (TCC)** / Saga: `Reserve(Shard1)` then `Reserve(Shard2)`; if `Shard2` has insufficient stock, immediately `Release(Shard1)`!
3. **Immutable Double-Entry Ledger:**
   - Never overwrite history! Every `Reserve`, `Confirm`, `Release`, `Expire`, `Restock` appends an immutable ledger entry `(delta_avail, delta_reserved)` so nightly reconciliation can assert `SUM(ledger deltas) == current_row_state`.

---

## 8. Low-Level Design (LLD) (38–43 min)

### Class Diagram

```mermaid
classDiagram
    class ClockSource {
        <<interface>>
        +now_ms() int
    }

    class StockBucket {
        +str sku_id
        +str warehouse_id
        +int bucket_id
        +int available
        +int reserved
        +int version
        +RLock lock
    }

    class AllocationStrategy {
        <<interface>>
        +select_buckets(sku_id, qty, buckets, preferred_wh) List~Tuple~StockBucket, int~~
    }

    class Reservation {
        +str reservation_id
        +ReservationStatus status
        +int expires_at_ms
        +List~AllocatedSlice~ slices
    }

    class LedgerEntry {
        +str ledger_id
        +str sku_id
        +str warehouse_id
        +str reference_id
        +str event_type
        +int delta_available
        +int delta_reserved
        +int timestamp_ms
    }

    class InventoryService {
        -Dict~str, List~StockBucket~~ _buckets_by_sku
        -Dict~str, Reservation~ _reservations
        -List~LedgerEntry~ _ledger
        -AllocationStrategy _allocator
        -ClockSource _clock
        +restock(sku_id, warehouse_id, qty, num_buckets)
        +get_availability(sku_id) int
        +reserve(reservation_id, items, ttl_ms, preferred_wh) Reservation
        +confirm(reservation_id) Reservation
        +release(reservation_id) Reservation
        +reap_expired() int
    }

    InventoryService --> ClockSource
    InventoryService --> AllocationStrategy
    InventoryService *-- StockBucket
    InventoryService *-- Reservation
    InventoryService *-- LedgerEntry
```

### Key LLD Highlights
1. **Canonical Lock Ordering (`sorted_keys`):** Before acquiring per-bucket locks for a multi-SKU reservation, `InventoryService.reserve()` sorts target `StockBucket` objects by `(sku_id, warehouse_id, bucket_id)` and acquires all locks atomically in that order—making multi-SKU deadlocks mathematically impossible!
2. **State Machine Guard (`ReservationStatus`):**
   - `RESERVED -> CONFIRMED` (valid)
   - `RESERVED -> RELEASED` (valid)
   - `RESERVED -> EXPIRED` (valid only when `now_ms >= expires_at_ms`)
   - Duplicate `Confirm` on `CONFIRMED` returns idempotently; `Confirm` on `EXPIRED` raises `ReservationExpiredError`!
3. **Bucket Fallback + Split-Bucket Fulfillment:** If the hashed bucket lacks full `qty`, `AllocationStrategy` probes sibling buckets in the same preferred warehouse before considering secondary warehouses.

> **Reference Implementation:** See [inventory_management_system_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/inventory_management_system_lld.py) for a complete, runnable Python implementation featuring bucket-sharded hot SKUs, deadlock-free canonical multi-SKU locking, TTL reaper, double-entry ledger reconciliation, and high-concurrency stress tests.

---

## 9. Edge Cases & Rapid-Fire Tricky Follow-ups (43–45 min)

1. **Q: "What happens if `Confirm(R1)` arrives at `t = 600.01s` right as the Reaper marks `R1` `EXPIRED`?"**
   - *A:* Both `Confirm` and `Expire` contend on the same `reservations` row lock! Whichever commits first wins:
     - If `Confirm` commits first (`RESERVED -> CONFIRMED`), `Expire` sees `status != RESERVED` and becomes a no-op.
     - If `Expire` commits first (`RESERVED -> EXPIRED` and restores stock), `Confirm` fails with `410 ReservationExpiredError`. Checkout must either re-reserve (if stock still exists) or trigger an automatic payment refund!
2. **Q: "Can a warehouse mark 10 units as `DAMAGED` when `available = 3` and `reserved = 10`?"**
   - *A:* `available` cannot go negative! Deduct `3` from `available` (down to `0`), and record a `shortage_debt = 7` (or flag backorder / cancel unfulfilled orders via alert) rather than corrupting active `reserved` commitments without notifying Checkout/OMS.
3. **Q: "Why not just use Redis for everything if Redis is faster?"**
   - *A:* Redis uses asynchronous replication and optional `everysec` AOF fsync—a primary crash can silently lose the last 1 second of committed reservations or un-expire a hold, causing oversells or phantom stock loss. Keep **ACID SQL** as the System of Record for general inventory, and reserve Redis for read caching (or specialized flash-sale token buckets backed by DB reconciliation).
4. **Q: "How do you detect and fix drift between `inventory_stock` and actual warehouse physical counts?"**
   - *A:* Periodic **cycle counts** from Warehouse Management System (WMS) publish authoritative `PHYSICAL_COUNT` events, reconciled against `inventory_stock.available + reserved` via ledger adjustment entries.
5. **Q: "What if a client retries `Reserve(R1)` with different items under the same `reservation_id`?"**
   - *A:* Store `request_hash` on `Reservation`; if `reservation_id` already exists with a mismatched hash, reject with `422 IdempotencyConflictError`.
