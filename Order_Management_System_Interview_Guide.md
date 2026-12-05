# Order Management System (Saga & Event-Driven Architecture) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can lead a 45-minute System Design interview for an **Order Management System (OMS)** from scratch—covering **HLD**, **Order State Machine**, **Orchestration vs Choreography Sagas**, **Transactional Outbox + CDC**, **Idempotent Consumers & Dead-Letter Queues**, **Order Splitting & Partial Refunds**, and **clean LLD**—without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Framing** | Functional (`create order`, `saga workflow`, `status tracking`, `cancel/refund`, `order history`), Non-functional (**zero lost orders**, **exactly-once effective processing**, high durability, eventual consistency across microservices, `< 100 ms` order read), **ACID vs BASE**. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `5M–10M` orders/day (`~100` avg, `~5k` peak QPS), `8–10` state transitions/order (`~50k` events/sec peak), order record size (`~2 KB`), annual storage (`~7 TB/yr` + index + cold archive), read QPS (`~20k QPS` tracking). |
| **09–13 min** | **3. API Design & Data Model** | APIs (`CreateOrder`, `GetOrder`, `ListOrders`, `CancelOrder`, webhook/event contracts), `orders`, `order_items`, `order_state_history`, `saga_state`, and `outbox_events` tables. |
| **13–19 min** | **4. High-Level Architecture** | OMS Core + Saga Orchestrator, Transactional Outbox + Debezium CDC -> Kafka, Downstream Participants (`Payment`, `Inventory`, `Fulfillment/Warehouse`, `Notification`), Read Replica / Elastic Order Search. |
| **19–27 min** | **5. Deep Dive #1: Distributed Saga (Orchestration vs Choreography)** | Why 2PC fails at microservice scale, **Orchestration vs Choreography** trade-offs, forward steps vs **backward compensating transactions** (`Refund`, `ReleaseStock`), handling **Pivot Transaction** (`Payment Capture`). |
| **27–35 min** | **6. Deep Dive #2: Transactional Outbox, CDC & Exactly-Once Semantics** | The **Dual-Write Problem** (`DB Commit` + `Kafka Publish` atomicity), **Transactional Outbox + Debezium CDC**, Consumer **Inbox/Idempotency Table**, Kafka partitioning by `order_id` for per-order ordering, DLQ & Saga timeout sweeper. |
| **35–38 min** | **7. Deep Dive #3: Complex Order Lifecycle (Splitting, Cancellation & History)** | Parent Order vs Child Fulfillment Sub-Orders (multi-warehouse/seller), concurrent cancel vs ship race, partial refunds & ledger immutability, CQRS for fast user order search. |
| **38–43 min** | **8. LLD (Low-Level Design)** | Class diagram, `OrderStateMachine` (guarded transitions), `SagaOrchestrator` (step registry + reverse compensation), `OutboxRelay`, `IdempotentEventConsumer`, `OrderService`. |
| **43–45 min** | **9. Edge Cases & Rapid-Fire Q&A** | Out-of-order Kafka events, compensating action fails permanently, user cancels right as warehouse packs item, poison-pill messages, schema evolution. |

---

## 1. Requirements & Core Framing (00–05 min)

### Functional Requirements (FR)
1. **Order Creation & Immutable Snapshot:** Accept checkout request with an `Idempotency-Key`, persist immutable order line-items (price, tax, shipping address at order time), and initiate fulfillment workflow.
2. **Distributed Order Workflow (Saga):** Coordinate across **Inventory** (`Reserve` -> `Confirm`/`Release`), **Payment** (`Authorize` -> `Capture`/`Refund`), **Fulfillment** (`CreateShipment`), and **Notifications**.
3. **Order State Tracking & History:** Expose real-time order status (`PENDING -> RESERVED -> PAID -> PACKING -> SHIPPED -> DELIVERED` or `CANCELLED / FAILED / REFUNDED`) plus full audit timeline.
4. **Cancellation & Partial Refunds:** Allow safe user/system cancellations before shipment, executing compensating actions (`Refund` + `ReleaseInventory`), or partial item-level returns/refunds.
5. **Order Search & Pagination:** Fast lookup of a user's past orders (cursor-paginated, filterable by status/date/item name).

### Non-Functional Requirements (NFR)
1. **Zero Lost Orders / High Durability:** Once `CreateOrder` returns `201`, the order and its workflow state must survive node crashes, Kafka outages, or downstream timeouts.
2. **Eventual Consistency with Strict Per-Order Ordering:** Downstream services converge cleanly; state transitions for a single `order_id` must apply in valid order without race corruption.
3. **Resilience to Partial Failures:** Downstream timeouts trigger retries with exponential backoff + jitter, or automated saga compensation—never stuck "zombie" orders.
4. **Idempotent End-to-End:** At-least-once Kafka delivery + idempotent consumers = **effectively-once** business execution.

> **Interview Tip — Frame the Core Challenge Immediately:**
> *"An Order spans multiple bounded contexts—Orders, Inventory, Payment, and Shipping—each with its own database. We cannot use distributed 2-Phase Commit (2PC) across external payment gateways and independent services because locks would block on slow networks. Instead, we model the order lifecycle as an **Orchestrated Saga** backed by a **Transactional Outbox** and **Idempotent Consumers**."*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

1. **Order Volume:**
   - `10M` orders/day $\approx \mathbf{115\text{ orders/sec}}$ average, **`~3,000–5,000 orders/sec` peak**.
2. **Event Throughput:**
   - Each order emits ~`8` lifecycle events (`Created`, `StockReserved`, `PaymentAuthorized`, `PaymentCaptured`, `OrderConfirmed`, `ShipmentCreated`, `Shipped`, `Delivered`).
   - Peak Kafka throughput: $5{,}000 \times 8 = \mathbf{40{,}000\text{ events/sec}}$ (easily handled by a 12-partition to 32-partition Kafka topic!).
3. **Storage & Archival:**
   - `1` order + `3` line items + `8` state history rows $\approx \mathbf{4\text{ KB}}$.
   - Daily storage: $10\text{M} \times 4\text{ KB} = \mathbf{40\text{ GB/day}} \approx \mathbf{14.6\text{ TB/year}}$.
   - **Tiering:** Hot operational DB (`PostgreSQL`/`CockroachDB` sharded by `user_id` or `order_id`) keeps last `6–12 months`; older orders archive to **S3/Parquet** or cold read store.
4. **Read Traffic:**
   - Order tracking & history reads (`~20:1` read-to-write) $\approx \mathbf{20{,}000\text{ peak QPS}}$ $\to$ served from Redis/Read-Replicas + OpenSearch (CQRS) for full-text order search.

---

## 3. API Design & Data Model (09–13 min)

### Core APIs

```http
POST /v1/orders   (Header: Idempotency-Key: uuid)
  Body: { user_id, items: [{ sku_id, qty, unit_price_cents }], payment_method_id, shipping_address }
  -> 202 Accepted / 201 Created { order_id, status: "PENDING", created_at }

GET /v1/orders/{order_id}
  -> 200 { order_id, status, sub_orders: [...], timeline: [...], total_cents }

GET /v1/users/{user_id}/orders?cursor=ts_id&limit=20&status=SHIPPED
  -> 200 { orders: [...], next_cursor }

POST /v1/orders/{order_id}/cancel   (Header: Idempotency-Key: uuid)
  Body: { reason: "USER_REQUESTED" }
  -> 200 { order_id, status: "CANCELLING" | "CANCELLED" }
```

### Core Database Schema (Order Service DB — ACID)

```sql
CREATE TABLE orders (
    order_id         VARCHAR(64) PRIMARY KEY,
    user_id          VARCHAR(64) NOT NULL,
    idempotency_key  VARCHAR(64) UNIQUE NOT NULL,
    status           VARCHAR(32) NOT NULL,
    total_cents      BIGINT NOT NULL,
    version          INT NOT NULL DEFAULT 1, -- Optimistic concurrency lock
    created_at_ms    BIGINT NOT NULL,
    updated_at_ms    BIGINT NOT NULL
);

CREATE TABLE saga_instances (
    saga_id          VARCHAR(64) PRIMARY KEY,
    order_id         VARCHAR(64) NOT NULL REFERENCES orders(order_id),
    current_step     VARCHAR(32) NOT NULL, -- RESERVE_STOCK | AUTH_PAY | CONFIRM_STOCK | CREATE_SHIPMENT
    saga_status      VARCHAR(24) NOT NULL, -- RUNNING | COMPENSATING | COMPLETED | FAILED
    step_timeout_ms  BIGINT NOT NULL,
    payload_json     JSONB NOT NULL
);

-- Transactional Outbox (Committed in the EXACT SAME DB TX as orders/saga_instances!)
CREATE TABLE outbox_events (
    event_id         VARCHAR(64) PRIMARY KEY,
    aggregate_id     VARCHAR(64) NOT NULL, -- order_id (used as Kafka partition key!)
    topic            VARCHAR(64) NOT NULL,
    event_type       VARCHAR(64) NOT NULL,
    payload_json     JSONB NOT NULL,
    published        BOOLEAN NOT NULL DEFAULT FALSE,
    created_at_ms    BIGINT NOT NULL
);

-- Idempotent Consumer Inbox (On each downstream service AND inside OMS!)
CREATE TABLE processed_events (
    event_id         VARCHAR(64) PRIMARY KEY,
    processed_at_ms  BIGINT NOT NULL
);
```

---

## 4. High-Level Architecture (13–19 min)

```mermaid
flowchart TB
    Client["Checkout / Web / Mobile"] --> APIGW["API Gateway"]
    APIGW --> OMS["Order Management Service<br/>(State Machine + Saga Orchestrator)"]

    OMS <-->|"Single ACID TX"| OrderDB[("Order DB + Saga State +<br/>Transactional Outbox")]
    OrderDB -->|"Debezium CDC / Relay"| Kafka[("Kafka Event Bus<br/>(Key = order_id)")]

    Kafka -->|"Commands"| Inv["Inventory Service"]
    Kafka -->|"Commands"| Pay["Payment Service"]
    Kafka -->|"Commands"| Ful["Fulfillment / WMS"]
    Kafka -->|"Domain Events"| Notif["Notification Service"]
    Kafka -->|"CQRS Sync"| Search[("Order Search Index<br/>(OpenSearch)")]

    Inv -->|"Reply Events"| Kafka
    Pay -->|"Reply Events"| Kafka
    Ful -->|"Reply Events"| Kafka

    Sweeper["Saga Timeout Sweeper"] -->|"Stuck Step Recovery"| OMS
    Kafka -->|"Poison Pills"| DLQ[("Dead Letter Queue + Ops Replay")]
```

### Orchestrated Saga Sequence (Forward + Failure Compensation)

```mermaid
sequenceDiagram
    participant OMS as OMS Saga Orchestrator
    participant DB as Order DB + Outbox
    participant K as Kafka
    participant Inv as Inventory Service
    participant Pay as Payment Service
    participant WMS as Fulfillment/WMS

    OMS->>DB: TX: Insert Order(PENDING) + Saga(RESERVE_STOCK) + Outbox(Cmd:ReserveStock)
    DB-->>K: CDC publishes Cmd:ReserveStock
    K->>Inv: ReserveStock(order_id)
    Inv-->>K: Event:StockReserved(order_id)
    K->>OMS: Handle StockReserved

    OMS->>DB: TX: Update Order(STOCK_RESERVED) + Saga(CHARGE_PAYMENT) + Outbox(Cmd:ChargePay)
    DB-->>K: CDC publishes Cmd:ChargePay
    K->>Pay: ChargePayment(order_id)

    alt Payment Succeeds (Pivot Point Passed!)
        Pay-->>K: Event:PaymentCharged
        K->>OMS: TX: Order(CONFIRMED) + Outbox(Cmd:ConfirmStock, Cmd:CreateShipment)
        K->>Inv: ConfirmStock(order_id)
        K->>WMS: CreateShipment(order_id)
    else Payment Fails
        Pay-->>K: Event:PaymentFailed
        K->>OMS: TX: Order(CANCELLING) + Saga(COMPENSATING) + Outbox(Cmd:ReleaseStock)
        K->>Inv: ReleaseStock(order_id)
        Inv-->>K: Event:StockReleased
        K->>OMS: TX: Order(CANCELLED) + Saga(FAILED)
    end
```

---

## 5. Deep Dive #1: Distributed Saga Design (19–27 min)

### 5.1 Orchestration vs. Choreography (Interview Comparison)

| Dimension | Choreography (Pure Event-Driven) | Orchestration (Central Saga Coordinator — **Recommended for OMS**) |
| :--- | :--- | :--- |
| **How it works** | Each service listens to events and emits next event (`OrderCreated` -> Inventory -> `StockReserved` -> Payment). | A central `SagaOrchestrator` in OMS owns the workflow, sends commands, and tracks state. |
| **Coupling & Visibility** | Hard to trace where an order is stuck across 6 services; cyclic event dependencies easily creep in. | **Explicit workflow in one place**; trivial to inspect `saga_instances` table and add timeouts/retries. |
| **Complex Flows** | Nightmare for split orders, multi-step compensations, or adding fraud check before payment. | Easy to insert/reorder steps or run parallel steps without modifying Inventory/Payment logic. |
| **Best Use** | Simple notification/analytics fan-out (`OrderConfirmed` -> Email + Analytics + Loyalty). | Core multi-step transactional order workflow (**use Orchestration for core flow + Choreography for side-effects!**). |

### 5.2 Transaction Classification in a Saga (Martin Fowler / Richardson Pattern)
Every step in the Order Saga falls into one of 3 categories:
1. **Compensatable Transactions** (before the point of no return): Can be semantically undone!
   - `ReserveStock` $\leftrightarrow$ compensated by `ReleaseStock`.
   - `AuthorizePayment` $\leftrightarrow$ compensated by `VoidAuthorization`.
2. **Pivot Transaction (Point of No Return):**
   - `CapturePayment` (or `ShipmentDispatched`): Once passed, the saga commits forward to completion. (If `Payment` fails *before* pivot, compensate backward; if `Fulfillment` fails *after* pivot, either retry until warehouse fixes it OR execute a forward-recovery refund!)
3. **Retriable Transactions** (after pivot): Guaranteed to eventually succeed via idempotent retries:
   - `ConfirmStock`, `CreateShipment`, `SendReceiptEmail`.

---

## 6. Deep Dive #2: Outbox, CDC & Exactly-Once Processing (27–35 min)

### 6.1 Solving the Dual-Write Problem
If OMS runs `db.commit(order)` and then `kafka.send(ReserveStock)`:
- **Crash between DB commit and Kafka send:** Order exists in DB in `PENDING` forever, Inventory never notified!
- **Kafka succeeds, DB rollback:** Inventory reserves stock for a non-existent order!
- **Solution — Transactional Outbox Pattern:**
  1. Write `orders` + `saga_instances` + `outbox_events` inside the **same local ACID DB transaction**.
  2. **Debezium (CDC)** tails the Postgres WAL / MySQL binlog and streams `outbox_events` rows reliably into Kafka (zero polling overhead, guaranteed ordering!).
  3. Downstream consumers deduplicate using a `processed_events(event_id PK)` check inside their own local DB transaction (`INSERT INTO processed_events ... ON CONFLICT DO NOTHING`).

### 6.2 Ordering, Retries & Saga Timeouts
- **Per-Order Ordering:** Use `order_id` as the **Kafka Partition Key**. All events for `order-42` land on the same partition and are processed sequentially by one consumer thread!
- **Out-of-Order Guard:** Even with partition ordering, network retries or webhook races can deliver `Delivered` before `Shipped`, or `Cancel` during `Confirming`. Guard every mutation with an explicit **State Machine + Optimistic Version (`WHERE version = :v`)**!
- **Saga Step Timeout Sweeper:** What if Payment Gateway never emits a reply? Every `saga_instances` row sets `step_timeout_ms = now + 30s`. A background sweeper queries expired `RUNNING` sagas and either triggers an idempotent status poll (`GetPaymentStatus`) or starts compensation.

---

## 7. Deep Dive #3: Order Splitting, Cancellations & CQRS (35–38 min)

1. **Order Splitting (Parent Order vs Fulfillment Sub-Orders):**
   - A customer buys 2 items: Item A is in Dallas WH, Item B is in Seattle WH (or from a 3rd-party seller).
   - **Model:** 1 `ParentOrder` (handles billing/payment/customer totals) $\to$ N `SubOrders` / `FulfillmentGroups` (each tracks its own warehouse, carrier, tracking number, and independent `PACKING -> SHIPPED -> DELIVERED` states).
   - Parent order status derives from aggregate sub-order states (e.g., `PARTIALLY_SHIPPED`).
2. **Cancel vs. Ship Race Condition:**
   - User clicks "Cancel" at `12:00:01`; Warehouse scans "Packed/Handed to Carrier" at `12:00:01`.
   - **Rule:** OMS marks order `CANCEL_REQUESTED` and sends `CancelShipment` RPC to WMS. WMS is the **source of truth** for physical dispatch—if not yet loaded on truck, WMS transitions to `CANCELLED` and OMS refunds; if already dispatched, WMS rejects cancel and OMS guides user to "Return upon delivery".
3. **CQRS for Order History:**
   - Operational SQL DB is sharded by `order_id` or `user_id` for OLTP writes.
   - Stream order events to **OpenSearch** so users can search *"orders containing Sony headphones from 2025"* in `< 30 ms` without full-table SQL `LIKE` scans!

---

## 8. Low-Level Design (LLD) (38–43 min)

### Class Diagram

```mermaid
classDiagram
    class OrderStatus {
        <<enumeration>>
        PENDING
        STOCK_RESERVED
        PAYMENT_CAPTURED
        CONFIRMED
        SHIPPED
        DELIVERED
        CANCELLING
        CANCELLED
        FAILED
    }

    class Order {
        +str order_id
        +str user_id
        +str idempotency_key
        +OrderStatus status
        +List~OrderItem~ items
        +int total_cents
        +int version
        +List~StateHistoryEntry~ history
        +transition_to(new_status, reason)
    }

    class OutboxEvent {
        +str event_id
        +str aggregate_id
        +str event_type
        +Dict payload
        +bool published
    }

    class SagaStep {
        +str name
        +str forward_command
        +str compensate_command
    }

    class SagaOrchestrator {
        -List~SagaStep~ _steps
        -Dict~str, SagaInstance~ _sagas
        +start_saga(order) OutboxEvent
        +on_reply(event) Optional~OutboxEvent~
        +request_cancel(order_id) Optional~OutboxEvent~
    }

    class MessageBus {
        -Dict~str, List~Callable~~ _handlers
        -Set~str~ _dead_letter_queue
        +publish(event)
        +subscribe(event_type, handler)
    }

    class OrderManagementService {
        -Dict~str, Order~ _orders
        -List~OutboxEvent~ _outbox
        -SagaOrchestrator _saga
        -MessageBus _bus
        +create_order(user_id, items, idempotency_key) Order
        +cancel_order(order_id) Order
        +flush_outbox() int
    }

    Order *-- OrderStatus
    OrderManagementService *-- Order
    OrderManagementService *-- OutboxEvent
    OrderManagementService --> SagaOrchestrator
    OrderManagementService --> MessageBus
```

### Key LLD Patterns
1. **Explicit Guarded Finite State Machine (`ALLOWED_TRANSITIONS`):** Rejects illegal jumps (e.g., `DELIVERED -> CANCELLED` or `FAILED -> CONFIRMED`) via `InvalidStateTransitionError`.
2. **Table-Driven Saga Steps + Reverse Compensation Stack:** `SagaOrchestrator` maintains `completed_steps: List[str]`. When step `k` fails, it walks `completed_steps` in **reverse order (`k-1 .. 0`)** emitting compensating commands (`RefundPayment`, `ReleaseStock`) until all side effects are cleanly unwound!
3. **Simulated Transactional Outbox + Idempotent Consumer Inbox:** `OrderManagementService` stores `Order` + `SagaInstance` + `OutboxEvent` under one lock (simulating one ACID TX), and `OutboxRelay` flushes events to `MessageBus`, while every participant tracks `_processed_events: Set[str]` so duplicate deliveries are completely safe.

> **Reference Implementation:** See [order_management_system_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/order_management_system_lld.py) for a complete, runnable Python implementation with guarded Order State Machine, Orchestrated Saga with reverse-stack compensation, Transactional Outbox Relay, Idempotent Event Consumers, and end-to-end failure/retry/cancel simulations.

---

## 9. Edge Cases & Rapid-Fire Tricky Follow-ups (43–45 min)

1. **Q: "What if a compensating transaction itself fails (e.g., `RefundPayment` returns 503)?"**
   - *A:* Compensating transactions **MUST be retriable and idempotent**! Retry with exponential backoff; if it exhausts max retries (e.g., card expired or bank outage), route to a **Dead-Letter Queue (DLQ)** + alert ops/automated reconciliation to issue store credit or manual payout—**never** silently drop a failed refund.
2. **Q: "How do you handle duplicate Kafka messages or redeliveries during consumer rebalance?"**
   - *A:* Every event carries a deterministic `event_id` (derived from `saga_id + step + attempt` or Outbox UUID). Consumers check `INSERT INTO processed_events(event_id) ON CONFLICT DO NOTHING` inside the same DB transaction as their state update.
3. **Q: "What if `PaymentSucceeded` arrives AFTER the Saga Timeout Sweeper already started `COMPENSATING`?"**
   - *A:* Because `SagaInstance` tracks `saga_status` guarded by optimistic locking (`version`), when the late `PaymentSucceeded` arrives while `saga_status == COMPENSATING` (or `FAILED`), OMS immediately issues a compensating **`RefundPayment`** command instead of letting the user be charged for a cancelled order!
4. **Q: "How do you evolve event schemas without breaking running sagas?"**
   - *A:* Use Protobuf/Avro with a **Schema Registry** enforcing backward/forward compatibility (only add optional fields, never rename/delete required fields or change enum meanings) and version event types if breaking (`OrderCreated.v2`).
5. **Q: "Should OMS store all product details or just IDs?"**
   - *A:* Store an **immutable purchase snapshot** (`sku_id`, `title`, `unit_price_cents`, `tax_cents`, `seller_id`) in `order_items` so order history and invoices never change when a seller edits a catalog listing months later.
