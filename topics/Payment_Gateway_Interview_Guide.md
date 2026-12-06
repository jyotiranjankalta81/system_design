# Payment Gateway — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Payment Gateway** (Stripe/Adyen/Razorpay-grade) end-to-end—covering **Idempotency & Safe Retries**, **Auth/Capture/Refund State Machines & Double-Entry Ledger**, **Smart PSP Routing**, **Transactional Outbox**, **Signed Webhooks**, **3-Way Reconciliation**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Auth/Capture/Void/Refund, Multi-PSP Routing, Idempotency, Webhooks, Reconciliation. **NFR:** Zero double-charges (exactly-once financial effect), `< 500 ms` gateway overhead, `99.99%` availability, PCI-DSS scope minimization, minor-unit integer math. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `10K` peak TPS (`~200M` txns/day), DB write IOPS (`~50K/s`), ledger storage (`~200 GB/day`, `~75 TB/yr`), Redis idempotency cache (`~15 GB` for 24h hot window). |
| **09–13 min** | **3. Core Contracts, APIs & Data Model** | REST APIs (`POST /v1/payment_intents`, `/capture`, `/refunds`) with `Idempotency-Key`, strict state machine, SQL tables (`payments`, `ledger_entries`, `idempotency_keys`, `outbox_events`), integer `amount_minor`. |
| **13–17 min** | **4. High-Level Design (HLD)** | Mermaid `flowchart TB`: `Merchant -> API Edge -> Payment Orchestrator + Vault (PCI) -> Smart PSP Router -> External PSPs`, plus `DB (Ledger + Outbox) -> Relay -> Kafka -> Webhook & Reconciliation Workers`. |
| **17–24 min** | **5. Deep Dive #1: Idempotency, Retries & Unknown Outcomes** | Atomic idempotency state (`IN_PROGRESS` / `COMPLETED`), payload-hash mismatch detection (`422`), never blindly retrying timeouts without PSP status check, exponential backoff + jitter. |
| **24–31 min** | **6. Deep Dive #2: State Machine, Double-Entry Ledger & Outbox** | Monotonic CAS transitions, double-entry accounting (`SUM(debits) == SUM(credits)`), **Transactional Outbox** pattern eliminating dual-write bugs between DB and Kafka. |
| **31–36 min** | **7. Deep Dive #3: Smart PSP Routing, Webhooks & 3-Way Reconciliation** | Health/fee/success-rate PSP router + circuit breaker, HMAC-SHA256 webhook verification & replay protection, T+1 3-way reconciliation (Internal Ledger vs PSP vs Bank). |
| **36–42 min** | **8. LLD (Low-Level Design)** | Mermaid `classDiagram`: `PaymentGateway`, `IdempotencyStore`, `PaymentStateMachine`, `PspRouter`, `OutboxRelay`, `WebhookVerifier`, `ReconciliationEngine` + link to `payment_gateway_lld.py`. |
| **42–45 min** | **9. Ops, Edge Cases & Follow-ups** | PCI-DSS tokenization vault, clock skew on webhooks, split/partial captures, currency rounding, and top 10 rapid-fire interview follow-ups. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Core Payment Lifecycle:** Support `authorize` (hold funds), `capture` (full or partial settlement), `void` (cancel uncaptured auth), and `refund` (full or partial return after capture), plus one-step `sale` (`auth + capture`).
2. **Strict Idempotency:** Merchants safely retry any mutating request using an `Idempotency-Key` without ever double-charging a customer.
3. **Multi-PSP Smart Routing & Failover:** Route payments across multiple Payment Service Providers (Stripe, Adyen, Chase, Checkout) based on card BIN/currency, success rate, cost, and real-time circuit-breaker health.
4. **Reliable Eventing & Webhooks:** Emit payment state transitions reliably via **Transactional Outbox** and deliver **HMAC-SHA256 signed webhooks** to merchants (and verify inbound PSP webhooks).
5. **Automated 3-Way Reconciliation:** Reconcile Internal Ledger vs. PSP Settlement Reports vs. Bank Statements to catch silent discrepancies, orphan charges, or missed webhooks.

### Non-Functional Requirements (NFR)
1. **Financial Correctness (Zero Double-Charge / Zero Lost Money):** Strong ACID consistency for payment state & double-entry ledger; **integer minor-unit arithmetic** (`cents`, `paise`, `yen` — **never `float`**).
2. **Low Gateway Overhead:** Payment Gateway orchestration overhead **< 50–100 ms p99** (external PSP/card-network RTT dominates at `300–1500 ms`).
3. **High Availability (`99.99%+`):** Survive single-PSP degradation via automatic failover and survive downstream Kafka/webhook slowness via outbox decoupling.
4. **Security & Compliance (PCI-DSS):** Primary gateway services never touch raw PAN/CVV; a tightly scoped **Tokenization Vault** exchanges raw card data for opaque `pm_tok_*` tokens.
5. **Auditability:** Append-only immutable ledger and state transition log retained for **7+ years**.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a multi-PSP Payment Gateway handling Auth/Capture/Void/Refund with strict idempotency, double-entry ledgering, transactional outbox for webhooks, smart PSP routing, and T+1 reconciliation—assuming ~10K peak TPS and zero tolerance for double charges. Sound good?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Traffic & Throughput
- **Daily Volume:** **200M transactions/day** ($\approx 2{,}315$ avg TPS).
- **Peak Traffic (4–5x burst, e.g., Black Friday):** **10,000 TPS** (writes: auth + capture + webhook callbacks $\approx 25{,}000$ state mutations/sec).
- **DB Write IOPS:** Each payment touches ~3–4 rows (`payments` + 2 `ledger_entries` + `outbox_events` + `idempotency_keys`) $\rightarrow$ **~40K–50K write IOPS** across sharded PostgreSQL/CockroachDB/Spanner.

### Storage & Retention
- **Per Payment Footprint:**
  - `payments` row (`~500 B`) + 2 `ledger_entries` (`~200 B` each) + `outbox_events` (`~400 B`) + `audit` (`~300 B`) $\approx \mathbf{1.6\text{ KB/txn}}$.
- **Daily Storage Growth:** $200\text{M} \times 1.6\text{ KB} \approx \mathbf{320\text{ GB/day}}$.
- **Yearly Storage (hot + warm):** $320\text{ GB} \times 365 \approx \mathbf{117\text{ TB/year}}$ (partitioned by `created_at` month and sharded by `merchant_id` or `payment_id`).

### Idempotency Cache Sizing (Hot 24h Window)
- **Active Keys (24h TTL):** `200M` keys $\times$ `~512 B` (key + payload hash + cached JSON response) $\approx \mathbf{100\text{ GB}}$ in Redis Cluster (or **15 GB** if only hot 3-hour window sits in Redis and older keys fall back to DB).

---

## 3. Core Contracts, APIs & Data Model (09–13 min)

### Core Merchant APIs
- `POST /v1/payment_intents` (Header: `Idempotency-Key: <uuid>`)
  - Body: `{ "merchant_id": "m_123", "amount_minor": 4999, "currency": "USD", "payment_method_token": "pm_tok_9a8b", "capture_method": "manual" }`
  - Returns `201 Created` (or cached response on retry) with `{ "payment_id": "pay_01H...", "status": "AUTHORIZED", "authorized_minor": 4999 }`.
- `POST /v1/payment_intents/{payment_id}/capture` (`Idempotency-Key`)
  - Body: `{ "amount_minor": 3500 }` (supports partial capture $\le$ authorized amount).
- `POST /v1/payment_intents/{payment_id}/void` (`Idempotency-Key`)
- `POST /v1/refunds` (`Idempotency-Key`)
  - Body: `{ "payment_id": "pay_01H...", "amount_minor": 1500, "reason": "customer_return" }`

### Payment State Machine
```
CREATED ──► AUTHORIZING ──► AUTHORIZED ──► CAPTURING ──► CAPTURED ──► PARTIALLY_REFUNDED ──► REFUNDED
                 │               │             │
                 ▼               ▼             ▼
               FAILED          VOIDED       FAILED (or UNKNOWN -> RECONCILED_*)
                 ▲
                 └── (timeout / uncertain PSP response enters AUTHORIZING_UNKNOWN / CAPTURING_UNKNOWN)
```

### Core SQL Schema (Sharded Relational DB — ACID Required!)
```sql
CREATE TABLE payments (
    payment_id        VARCHAR(36) PRIMARY KEY,
    merchant_id       VARCHAR(36) NOT NULL,
    amount_minor      BIGINT NOT NULL CHECK (amount_minor > 0),
    captured_minor    BIGINT NOT NULL DEFAULT 0,
    refunded_minor    BIGINT NOT NULL DEFAULT 0,
    currency          CHAR(3) NOT NULL,
    status            VARCHAR(32) NOT NULL,
    psp_name          VARCHAR(32),
    psp_txn_id        VARCHAR(64),
    version           INT NOT NULL DEFAULT 1, -- Optimistic locking / CAS
    created_at        TIMESTAMP NOT NULL
);

CREATE TABLE idempotency_keys (
    merchant_id       VARCHAR(36) NOT NULL,
    idem_key          VARCHAR(128) NOT NULL,
    request_hash      CHAR(64) NOT NULL,      -- SHA-256 of canonical request body
    status            VARCHAR(16) NOT NULL,   -- IN_PROGRESS | COMPLETED
    response_code     INT,
    response_body     TEXT,
    expires_at        TIMESTAMP NOT NULL,
    PRIMARY KEY (merchant_id, idem_key)
);

CREATE TABLE ledger_entries (
    entry_id          VARCHAR(36) PRIMARY KEY,
    txn_group_id      VARCHAR(36) NOT NULL,   -- Balances SUM(DEBIT) == SUM(CREDIT)
    account_id        VARCHAR(64) NOT NULL,   -- e.g. customer_clearing, merchant_m123_payable, psp_stripe_clearing
    direction         VARCHAR(6) NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount_minor      BIGINT NOT NULL CHECK (amount_minor > 0),
    currency          CHAR(3) NOT NULL,
    created_at        TIMESTAMP NOT NULL
);

CREATE TABLE outbox_events (
    event_id          VARCHAR(36) PRIMARY KEY,
    aggregate_id      VARCHAR(36) NOT NULL,
    event_type        VARCHAR(64) NOT NULL,   -- e.g. payment.captured
    payload_json      TEXT NOT NULL,
    published         BOOLEAN NOT NULL DEFAULT FALSE,
    created_at        TIMESTAMP NOT NULL
);
```

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    Merchant["Merchant Server / Checkout SDK"] -->|"HTTPS + Idempotency-Key"| Edge["API Gateway\n(Auth, TLS, Rate Limit)"]
    Merchant -.->|"Raw Card PAN/CVV"| Vault["PCI Tokenization Vault\n(Isolated CDE)"]
    Vault -.->|"Opaque pm_tok_*"| Merchant

    Edge --> Orchestrator["Payment Orchestrator\n(Idempotency + State Machine)"]
    Orchestrator <-->|"ACID Txn: Payment +\nLedger + Outbox"| DB[("Sharded SQL DB\n(Payments, Ledger, Outbox)")]
    Orchestrator -->|"Fast Lock / Cache"| Redis[("Redis Cluster\nIdempotency L1 + Locks")]

    Orchestrator --> Router["Smart PSP Router\n(Health, Cost, Success Rate)"]
    Router --> PSP1["PSP Adapter: Stripe"]
    Router --> PSP2["PSP Adapter: Adyen"]
    Router --> PSP3["PSP Adapter: Local Acquirer"]

    PSP1 -.->|"Signed Webhook"| WebhookIn["Inbound Webhook Ingress\n(HMAC Verify + Replay Guard)"]
    WebhookIn --> Orchestrator

    DB -->|"Polling / CDC (Debezium)"| Relay["Outbox Relay"]
    Relay --> Kafka["Kafka Event Bus"]
    Kafka --> WebhookOut["Outbound Webhook Dispatcher\n(HMAC-SHA256 + Backoff)"]
    WebhookOut -->|"Signed Events"| Merchant

    Kafka --> Recon["3-Way Reconciliation Engine\n(T+0 / T+1 Batch + Streaming)"]
    PSP1 -.->|"SFTP / Settlement API"| Recon
    Bank["Settlement Bank\n(MT940 / ISO20022)"] -.->|"Bank Statement"| Recon
```

### End-to-End Request Lifecycle
1. **Tokenization (PCI Isolation):** Checkout client sends raw PAN/CVV directly to the isolated **PCI Vault** (`vault.gateway.com`), receiving `pm_tok_9a8b`. Merchant backend never touches raw card numbers.
2. **Idempotency Gate:** Merchant calls `POST /v1/payment_intents` with `Idempotency-Key`. Orchestrator checks `(merchant_id, idem_key)` + `SHA-256(body)`:
   - Exact replay of `COMPLETED` key $\rightarrow$ return cached response immediately (`0` PSP calls).
   - Concurrent `IN_PROGRESS` key $\rightarrow$ return `409 Conflict` (`Retry-After: 1s`).
   - Same key with **different payload hash** $\rightarrow$ fail fast with `422 Unprocessable Entity` (prevents catastrophic accidental reuse of keys across different orders).
3. **Pre-Call Persistence (`CREATED -> AUTHORIZING`):** Persist payment intent (`version=1`) *before* calling external PSP so crash recovery always has a record of the attempt! **Never hold a DB transaction open across an external PSP HTTP call.**
4. **Smart PSP Routing & Execution:** Router picks the healthiest/optimal PSP, attaches a deterministic `psp_idempotency_key` (`pay_01H_auth_1`), and sends the request with a strict timeout (e.g., `3s`).
5. **Post-Call Atomic Commit:** Inside a single ACID DB transaction:
   - Transition `AUTHORIZING -> AUTHORIZED` (via `WHERE version = 1`),
   - Write balanced **Double-Entry Ledger** entries,
   - Insert `outbox_events` row,
   - Update `idempotency_keys` to `COMPLETED`.
6. **Async Outbox & Webhook Delivery:** Outbox Relay publishes `payment.authorized` to Kafka $\rightarrow$ Webhook Dispatcher signs payload with merchant secret (`HMAC-SHA256`) and delivers with exponential backoff.

---

## 5. Deep Dive #1: Idempotency, Retries & Unknown Outcomes (17–24 min)

### 5.1 Two-Layer Idempotency (Merchant $\rightarrow$ Gateway AND Gateway $\rightarrow$ PSP)
- **Ingress Idempotency (Merchant $\rightarrow$ Gateway):** Keyed by `(merchant_id, idempotency_key)` in SQL (with Redis as fast-path cache). Storing `request_hash = SHA256(canonical_json)` catches client bugs where the same key is reused for `$10` and `$50`.
- **Egress Idempotency (Gateway $\rightarrow$ PSP):** Gateway generates a deterministic PSP key (`f"{payment_id}:{operation}:{attempt_epoch}"`) when calling Stripe/Adyen. If the gateway crashes *after* the PSP charged the card but *before* committing to our DB, recovery re-queries or retries with the **same** PSP idempotency key.

### 5.2 Handling Network Timeouts & Unknown Outcomes (The Hardest Payment Bug!)
```mermaid
sequenceDiagram
    autonumber
    participant M as Merchant
    participant GW as Payment Gateway
    participant DB as SQL DB
    participant PSP as External PSP

    M->>GW: POST /authorize (Idempotency-Key: k1)
    GW->>DB: Lock idem_key k1 (IN_PROGRESS) + Insert AUTHORIZING
    GW->>PSP: POST /psp/auth (psp_key = pay_1_auth_1, timeout=3s)
    Note over GW,PSP: Network Timeout after 3s! Did PSP charge or drop?
    GW->>DB: Mark status = AUTHORIZING_UNKNOWN (do NOT failover to PSP2!)
    GW-->>M: 504 / 202 PENDING (do NOT tell merchant it failed!)
    Note over GW,PSP: Async Recovery Worker polls PSP Status API
    GW->>PSP: GET /psp/status?psp_key=pay_1_auth_1
    PSP-->>GW: 200 OK (Status: AUTHORIZED, psp_txn_id=ch_99)
    GW->>DB: Atomic Txn: AUTHORIZING_UNKNOWN -> AUTHORIZED + Outbox
    GW-->>M: Webhook: payment.authorized
```

- **Golden Rule of Payment Retries:**
  - **Safe to Failover to PSP2:** Only when PSP1 returns a **deterministic pre-auth failure** (`503` before connection, `429`, or explicit `PSP_DOWN` / `GATEWAY_REJECTED_BEFORE_SEND`) where we *know* the card was not charged.
  - **NEVER Failover to PSP2 on Read Timeout!** If PSP1 timed out after receiving the payload, the customer's card *might already be charged*. Failing over to PSP2 would **double-charge** the customer across two PSPs! Instead: transition to `AUTHORIZING_UNKNOWN`, return `PENDING`/`504`, and let a recovery worker call PSP1's `GET /status` API before resolving.

---

## 6. Deep Dive #2: State Machine, Double-Entry Ledger & Transactional Outbox (24–31 min)

### 6.1 Why Never Hold a DB Lock During an External PSP Call?
- External PSP calls take `300 ms – 5,000 ms`. Holding a PostgreSQL `SELECT ... FOR UPDATE` row lock across HTTP calls exhausts the DB connection pool (`max_connections = 200`) at just `~200 TPS`!
- **Solution (3-Phase Split + Optimistic CAS):**
  1. **Phase A (Short DB Txn, `< 5ms`):** Insert `AUTHORIZING` (`version=1`). Commit and release connection.
  2. **Phase B (Network I/O, `500ms`):** Call PSP adapter with zero DB locks held.
  3. **Phase C (Short DB Txn, `< 5ms`):** `UPDATE payments SET status = 'AUTHORIZED', version = version + 1 WHERE payment_id = $1 AND status = 'AUTHORIZING' AND version = 1`. If `rows_affected == 0`, an async webhook or recovery worker already transitioned it—abort cleanly!

### 6.2 Double-Entry Ledger & Integer Minor Units
- **Never store `balance` as a single mutable float!** Always store amounts as `int` in minor units (`$12.34` = `1234` cents; `¥500` = `500` yen because JPY has 0 decimals) paired with ISO-4217 currency scale.
- Every money movement creates balanced debit/credit rows sharing a `txn_group_id` where `SUM(DEBIT) == SUM(CREDIT)`:
  - **Capture (`$49.99`):** `DEBIT psp_stripe_receivable 4999` / `CREDIT merchant_m123_payable 4999` (plus fee split: `DEBIT merchant_m123_payable 145` / `CREDIT gateway_fee_revenue 145`).
  - **Refund (`$15.00`):** Reverse entries (`DEBIT merchant_m123_payable 1500` / `CREDIT psp_stripe_receivable 1500`). Never delete or mutate past ledger rows!

### 6.3 Transactional Outbox (Solving the Dual-Write Problem)
- **Bug:** If you commit to PostgreSQL and then `kafka.produce()` fails (or crashes in between), the payment is `CAPTURED` in DB, **no webhook is ever sent**, and the merchant never ships the order!
- **Fix:** Write `outbox_events` in the **exact same ACID DB transaction** as `payments` + `ledger_entries`. A separate **Outbox Relay** (using CDC like Debezium or `SELECT ... FOR UPDATE SKIP LOCKED` polling) publishes to Kafka with **at-least-once** guarantees. Downstream consumers deduplicate using `event_id`.

---

## 7. Deep Dive #3: Smart PSP Routing, Webhooks & 3-Way Reconciliation (31–36 min)

### 7.1 Smart PSP Routing & Circuit Breaking
- Score candidate PSPs dynamically for `(currency, country, card_network, amount)`:
  $$\text{Score}(\text{PSP}) = w_1 \cdot \text{AuthRate} - w_2 \cdot \text{FeeBps} - w_3 \cdot \text{LatencyMs}$$
- Wrap each PSP in a **Circuit Breaker** (`CLOSED -> OPEN -> HALF_OPEN`). When Stripe's error rate exceeds `10%` over a 30s sliding window, trip `OPEN` for 30s and shift traffic to Adyen automatically.
- **Sticky PSP Affinity:** Once a payment is `AUTHORIZED` on `PSP_A`, its `CAPTURE`, `VOID`, and `REFUND` **must** route to `PSP_A` (PSPs cannot capture/refund another PSP's auth!).

### 7.2 Signed Webhooks & Replay Protection
- **Outbound (Gateway $\rightarrow$ Merchant):** Include header `X-Gateway-Signature: t=1700000000,v1=<hex_hmac>`.
  - Signed payload = `f"{timestamp}.{raw_body}"` using `HMAC-SHA256(merchant_webhook_secret)`.
  - Deliver with exponential backoff + jitter (e.g., `5s, 30s, 5m, 30m, 2h`) up to 72 hours, then move to DLQ + alert merchant.
- **Inbound (PSP $\rightarrow$ Gateway):** Verify HMAC signature using **`hmac.compare_digest`** (constant-time comparison prevents timing side-channel attacks!), reject timestamps older than `tolerance_sec` (e.g., `300s`) to prevent **replay attacks**, and deduplicate by `psp_event_id`.

### 7.3 Automated 3-Way Reconciliation (T+0 / T+1)
- Even with Outbox + Idempotency, silent drifts happen (chargebacks, manual PSP dashboard refunds, FX settlement rounding, missed webhooks).
- **3 Sources Compared Daily:**
  1. **Internal Ledger** (`gateway_ledger` captured/refunded totals per `psp_txn_id`)
  2. **PSP Settlement Report** (SFTP CSV / API per-transaction breakdown + fees)
  3. **Bank Statement** (ISO 20022 / MT940 net wire deposit)
- **Discrepancy Buckets & Actions:**
  - `MATCHED`: Amounts & status match $\rightarrow$ mark `RECONCILED`.
  - `TIMING_DIFF`: Cutoff boundary (`23:59 UTC`) $\rightarrow$ carry forward to T+2 check before alerting.
  - `MISSING_IN_LEDGER` (Ghost charge): PSP settled a txn we marked `FAILED`/`UNKNOWN` $\rightarrow$ auto-heal state or trigger refund + alert!
  - `AMOUNT_MISMATCH`: Partial capture/FX discrepancy $\rightarrow$ route to Finance Ops Exception Queue + PagerDuty if `> threshold`.

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class PaymentGateway {
        -IdempotencyStore idemStore
        -LedgerService ledger
        -OutboxRepository outbox
        -PspRouter router
        -WebhookDispatcher webhooks
        +authorize(AuthRequest, idemKey) PaymentResult
        +capture(paymentId, amountMinor, idemKey) PaymentResult
        +void(paymentId, idemKey) PaymentResult
        +refund(paymentId, amountMinor, idemKey) PaymentResult
        +handlePspWebhook(headers, rawBody) bool
    }
    class IdempotencyStore {
        -Map~String, IdempotencyRecord~ records
        +acquire(merchantId, key, requestHash) IdempotencyDecision
        +complete(merchantId, key, statusCode, response) void
        +releaseFailed(merchantId, key) void
    }
    class PaymentStateMachine {
        +validateTransition(currentStatus, targetStatus) void
    }
    class PspRouter {
        -List~PspAdapter~ adapters
        -Map~String, CircuitBreaker~ breakers
        +selectPsp(PaymentIntent) PspAdapter
        +getAdapter(pspName) PspAdapter
    }
    class PspAdapter {
        <<interface>>
        +authorize(pspIdemKey, amountMinor, currency, token) PspResponse
        +capture(pspTxnId, pspIdemKey, amountMinor) PspResponse
        +void(pspTxnId, pspIdemKey) PspResponse
        +refund(pspTxnId, pspIdemKey, amountMinor) PspResponse
        +queryStatus(pspIdemKey) PspResponse
    }
    class LedgerService {
        +recordDoubleEntry(txnGroupId, debitAcc, creditAcc, amountMinor, currency) void
        +verifyZeroSum() bool
    }
    class WebhookSigner {
        +sign(secret, timestamp, rawBody) String
        +verify(secret, signatureHeader, rawBody, toleranceSec) bool
    }
    class ReconciliationEngine {
        +reconcile(ledgerTxns, pspSettlements, bankDeposits) ReconReport
    }

    PaymentGateway --> IdempotencyStore
    PaymentGateway --> PaymentStateMachine
    PaymentGateway --> PspRouter
    PaymentGateway --> LedgerService
    PspRouter --> PspAdapter : Strategy + CircuitBreaker
    PaymentGateway --> WebhookSigner
```

### Key LLD Patterns & Why They Impress Interviewers
1. **Explicit Finite State Machine (`PaymentStateMachine`):** Centralizes allowed transitions (`AUTHORIZED -> CAPTURING -> CAPTURED`, `CAPTURED -> PARTIALLY_REFUNDED -> REFUNDED`) and rejects illegal jumps (`VOIDED -> CAPTURED`, `FAILED -> REFUNDED`).
2. **Strategy + Circuit Breaker (`PspRouter` + `PspAdapter`):** Swappable adapters (`StripeAdapter`, `AdyenAdapter`) behind health-aware routing with sticky affinity for post-auth operations.
3. **Atomic Idempotency Gate (`IdempotencyStore`):** Per-key mutex/CAS preventing concurrent race conditions, distinguishing exact retries (`replay`), concurrent in-flight (`409`), and mutated-body retries (`422`).
4. **Integer Minor-Unit Arithmetic + Double-Entry Invariant:** All money fields use `int` (`amount_minor`), and every financial event appends balanced `(DEBIT, CREDIT)` entries verified by `verify_zero_sum()`.
5. **Transactional Outbox + HMAC-SHA256 Signed Webhooks:** Outbox events are staged alongside state updates, and webhook signatures use constant-time comparison + timestamp anti-replay windows.

*(See runnable reference implementation in [payment_gateway_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/payment_gateway_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **PCI-DSS Scope Minimization:** Isolate the **Tokenization Vault** in a separate VPC/account (SAQ-D / PCI Level 1) so the main Payment Orchestrator, Kafka, and logs only ever handle opaque `pm_tok_*` tokens.
- **Golden Signals & Alerting:** Alert immediately on **PSP Auth Rate Drop** (e.g., Visa auth rate drops from `96% -> 82%`), **Outbox Relay Lag > 5s**, **`UNKNOWN` state backlog**, and **Ledger Zero-Sum Assertion Failure** (page immediately!).
- **Graceful Degradation:** If Redis idempotency cache fails, fall back cleanly to the SQL `idempotency_keys` primary key—correctness never relies on Redis!

### Top 10 Rapid-Fire Interview Follow-ups
1. **What if the client sends two concurrent requests with the same `Idempotency-Key` at the exact same millisecond?**
   - The DB primary key `(merchant_id, idem_key)` or Redis `SET NX` lets only one acquire `IN_PROGRESS`. The second receives `409 Conflict` (`Retry-After: 1s`) rather than blocking threads or calling the PSP twice.
2. **What if the Payment Gateway crashes *after* PSP charges the card, *before* our DB commits?**
   - Because Phase A persisted `AUTHORIZING` + deterministic `psp_idempotency_key` before calling the PSP, a background recovery scanner picks up stale `AUTHORIZING` rows (`> 10s`), calls `PSP.queryStatus(psp_idempotency_key)`, and reconciles the DB state cleanly.
3. **Why not use 2PC (Two-Phase Commit) across our DB and the external PSP?**
   - External PSPs over HTTP don't expose XA/2PC coordinators, and holding locks across WAN RTT destroys throughput. Instead, we use **pre-call state (`AUTHORIZING`) + deterministic PSP idempotency keys + async status polling / reconciliation**.
4. **Can you support partial captures and multiple partial refunds?**
   - Yes: track `captured_minor` and `refunded_minor` on `payments` with `CHECK (captured_minor <= amount_minor)` and `CHECK (refunded_minor <= captured_minor)`. Multiple captures can be enabled if the PSP/card network supports split-shipment capture; multiple partial refunds transition `CAPTURED -> PARTIALLY_REFUNDED -> REFUNDED`.
5. **Why `HMAC-SHA256` with a timestamp (`t=...,v1=...`) for webhooks instead of just signing the body?**
   - Without a signed timestamp inside the MAC (`t.body`), an attacker who intercepts a valid webhook can replay it hours later. Including `t` inside the HMAC and rejecting `|now - t| > 300s` blocks replay attacks.
6. **How do you handle multi-currency and zero-decimal currencies like JPY or 3-decimal currencies like BHD?**
   - Store `(amount_minor BIGINT, currency CHAR(3))` and look up ISO-4217 exponent (`USD=2`, `JPY=0`, `BHD=3`) only at display/PSP formatting boundaries—never convert to `float` internally.
7. **Why do you need a Double-Entry Ledger if the `payments` table already has `amount_minor` and `status`?**
   - `payments` tracks *workflow state*; the **immutable double-entry ledger** tracks *financial truth* (fees, reserves, splits, chargebacks, payouts) and enforces `SUM(DEBIT) == SUM(CREDIT)` mathematically so silent accounting bugs are impossible.
8. **How do you prevent a slow merchant webhook endpoint from backing up your Outbox Relay?**
   - Outbox Relay only publishes to **Kafka** (`< 5ms`). A separate **Webhook Dispatcher** pool consumes Kafka and uses per-merchant **circuit breakers / concurrency caps** + dead-letter queues so one slow merchant never stalls other merchants' webhooks.
9. **When a PSP times out, why not immediately fail over to a backup PSP?**
   - A read timeout means the request *may* have succeeded at PSP1. Retrying on PSP2 risks charging the customer twice across two acquirers. Only fail over on *pre-execution* errors (DNS/connect timeout/explicit `503` before processing) or after `ChkStatus` confirms PSP1 never processed it.
10. **How do you shard the Payments DB without breaking transactions?**
    - Shard by `merchant_id` (or `payment_id` hash). Because `payments`, `idempotency_keys`, `ledger_entries` (for a single payment), and `outbox_events` are co-located on the **same shard** by `payment_id`/`merchant_id`, the entire post-PSP commit stays a single-shard ACID transaction!

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: our Payment Gateway guarantees **zero double-charges** via a two-layer **Idempotency** contract—`(merchant_id, idempotency_key)` with payload-hash validation on ingress, and deterministic `psp_idempotency_key`s on egress. We avoid holding DB locks across slow PSP calls using a **3-phase pattern** (`AUTHORIZING` pre-commit $\rightarrow$ PSP call $\rightarrow$ optimistic CAS commit) and never fail over across PSPs on read timeouts without first querying PSP status. Every state transition commits atomically with **integer minor-unit Double-Entry Ledger** rows and a **Transactional Outbox** event, powering **HMAC-SHA256 signed webhooks** and daily **3-way reconciliation** across Ledger, PSP reports, and Bank statements."*
