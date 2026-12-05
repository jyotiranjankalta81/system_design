# Money Transfer System — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Money Transfer System** (Wise / Revolut / Zelle / PayPal Remittance style) end-to-end—covering **Cross-Currency Accounting**, **FX Rate Quote Locking**, **Transaction Isolation Levels**, **2PC vs. Saga + Transactional Outbox**, **Compensating Transactions**, **Idempotency Keys**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Domestic & Cross-Currency Transfers, FX Quote Locking (TTL), Transfer State Tracking, Idempotent Retries, Automated Refunds/Compensations. **NFR:** Exact per-currency conservation (zero-sum), `99.99%` durability (`RPO=0`), `< 300 ms` initiation latency, `< 5 s` end-to-end settlement. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `5K` avg / `20K` peak TPS, Saga state + Outbox + Ledger row sizing (`~1.2 KB/transfer`), `~500 GB/day` raw storage, Redis FX quote cache (`< 2 GB`), Kafka partition sizing. |
| **09–13 min** | **3. Core Contracts, APIs & Data Model** | `POST /v1/fx-quotes`, `POST /v1/transfers` (with `Idempotency-Key` + `quote_id`), `GET /v1/transfers/{id}`; SQL schema (`transfers`, `fx_quotes`, `outbox_events`, `ledger_postings`, `idempotency_keys`). |
| **13–17 min** | **4. High-Level Design (HLD)** | Draw flow: `Client -> Gateway -> Transfer Orchestrator -> FX Service -> Source/Dest Account Shards + Outbox -> Kafka -> Payout/Credit Workers -> Recon`. |
| **17–24 min** | **5. Deep Dive #1: Isolation Levels & Consistency** | Why `READ COMMITTED` causes lost updates; why Snapshot Isolation allows write skew; when to use `SERIALIZABLE` vs `SELECT FOR UPDATE` + `CHECK (balance >= 0)` + `Idempotency-Key`. |
| **24–31 min** | **6. Deep Dive #2: 2PC vs. Saga + Outbox** | Why 2PC fails across microservices & external bank rails (lock-holding, coordinator SPOF); **Orchestration Saga + Transactional Outbox**; **Compensating Transactions** on downstream failure. |
| **31–36 min** | **7. Deep Dive #3: Cross-Currency & FX Quote Locking** | Time-bound `fx_quote_id` (`TTL = 30–60s`), **fixed-point integer arithmetic** (no floats!), **FX Liquidity/Position Accounts** so *each currency* independently sums to zero. |
| **36–42 min** | **8. LLD (Low-Level Design)** | Class diagram + patterns: `TransferOrchestrator` (Saga), `FxQuoteService`, `TransactionalOutbox`, `CurrencyLedger`, `IdempotencyGuard`, `CompensationHandler`. |
| **42–45 min** | **9. Reliability, Ops & Rapid-Fire Q&A** | Stuck-saga watchdog, poison-pill DLQ, FX spread/rounding dust account, rapid-fire interview follow-ups. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Domestic & Cross-Account Transfers:** Transfer funds between internal accounts (potentially on different DB shards or regions) or out to external beneficiary bank rails.
2. **FX Rate Quote Locking:** Before confirming a cross-currency transfer (e.g., `USD -> EUR`), issue a **time-bound FX quote** (`quote_id`, locked exchange rate, fee, guaranteed `dest_amount_minor`, `expires_at`). If the user confirms before expiry, honor the exact quoted rate; if expired, reject cleanly (`410 Gone` / `409 Conflict`).
3. **Transfer Lifecycle & State Visibility:** Track every transfer through explicit states (`INITIATED -> SOURCE_DEBITED -> FX_CONVERTED -> DEST_CREDITED / COMPLETED`, or `COMPENSATING -> FAILED_REFUNDED`).
4. **Idempotent Execution:** Network timeouts or duplicate client submits with the same `Idempotency-Key` must never debit twice or execute two FX conversions.
5. **Compensating Refunds:** If downstream destination credit or external bank payout fails permanently (e.g., closed destination account, compliance reject), automatically unwind FX and credit back the user's source account via a **compensating transaction**.

### Non-Functional Requirements (NFR)
1. **Per-Currency Ledger Conservation:** Money can never be created or destroyed in *any* currency (`SUM(USD postings) == 0`, `SUM(EUR postings) == 0`), even with FX conversions and rounding.
2. **Consistency & Durability:** Zero lost transfers (`RPO = 0`); no dirty reads or negative balances; eventual consistency *across* shards bounded by Saga SLA (`< 5 seconds` p99).
3. **High Availability:** `99.99%` for transfer initiation; survive downstream shard or external rail slowdowns without holding database locks across network calls!
4. **Throughput:** `5,000` avg / `20,000` peak transfers/sec.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a distributed Money Transfer System supporting cross-shard and cross-currency transfers with locked FX quotes, assuming ~20K peak TPS. Because source accounts, FX liquidity pools, and destination accounts may sit on different shards or external banks, I'll compare 2PC vs. an Orchestrated Saga + Transactional Outbox with compensating transactions. Does that focus work for you?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Throughput & Saga Step Amplification
- **Transfers:** `5,000` avg / **`20,000` peak transfers/sec**.
- **Saga Step Amplification:** Each cross-currency transfer executes ~3 Saga steps (Debit Source, FX Convert, Credit Dest) + 1 Outbox relay per step $\rightarrow$ **`~60,000` internal DB/Kafka operations/sec** at peak.
- **FX Quote Requests:** Users preview rates ~4x more often than they transfer $\rightarrow$ **`80,000` quote reads/sec** (served from cached mid-market rates in memory/Redis, persisted only when locked).

### Storage Sizing
- Per transfer:
  - `1` `transfers` row (`~200 B`) + `3` `saga_step_logs` (`~300 B`)
  - `6` `ledger_postings` (2 in source currency, 2 in FX/dest currency, 2 for fee) $\times$ `~100 B` = `~600 B`
  - `~1.1 KB` raw $\rightarrow$ with indexes **`~1.5 KB/transfer`**.
- Daily storage (`5,000` avg TPS):
  $$5{,}000 \times 86{,}400 = 432\text{M transfers/day} \times 1.5\text{ KB} \approx \mathbf{648\text{ GB/day}}$$
  *(With 3x replication and 7-year regulatory retention, archive closed transfers older than 90 days to S3/Iceberg Parquet!)*

### FX Quote Cache Sizing
- Active locked quotes (TTL = `60s`): `20,000/s * 60s = 1.2M` active quotes $\times$ `256 B` $\approx$ **`~300 MB` in Redis** (tiny!).

---

## 3. Core Contracts, APIs & Data Model (09–13 min)

### Core APIs
```text
POST /v1/fx-quotes
  Body: { "source_currency": "USD", "dest_currency": "EUR", "source_amount_minor": 10000 }
  -> 201 Created {
       "quote_id": "fxq_9921",
       "rate_scaled": 921500,        // 0.921500 * 10^6 (integer fixed-point!)
       "fee_minor": 150,             // $1.50 USD fee
       "net_source_minor": 9850,
       "dest_amount_minor": 9077,    // EUR 90.77
       "expires_at": "2026-12-05T15:08:41Z"
     }

POST /v1/transfers
  Headers: Idempotency-Key: <uuid>
  Body: {
    "source_account_id": "acc_us_1",
    "dest_account_id": "acc_eu_9",
    "source_currency": "USD",
    "dest_currency": "EUR",
    "source_amount_minor": 10000,
    "fx_quote_id": "fxq_9921"        // Required if source_currency != dest_currency
  }
  -> 202 Accepted { "transfer_id": "tr_4410", "status": "INITIATED" }

GET /v1/transfers/{transfer_id}
  -> 200 OK { "transfer_id": "tr_4410", "status": "COMPLETED", "dest_amount_minor": 9077 }
```

### Core Schema (Transfers, Quotes & Transactional Outbox)
```sql
CREATE TABLE fx_quotes (
    quote_id            VARCHAR(64) PRIMARY KEY,
    source_currency     CHAR(3) NOT NULL,
    dest_currency       CHAR(3) NOT NULL,
    rate_scaled         BIGINT NOT NULL,       -- Scaled by 10^6 (or 10^8)
    source_amount_minor BIGINT NOT NULL,
    fee_minor           BIGINT NOT NULL,
    dest_amount_minor   BIGINT NOT NULL,
    status              VARCHAR(16) NOT NULL,  -- ACTIVE | CONSUMED | EXPIRED
    expires_at          TIMESTAMPTZ NOT NULL
);

CREATE TABLE transfers (
    transfer_id         VARCHAR(64) PRIMARY KEY,
    idempotency_key     VARCHAR(128) UNIQUE NOT NULL,
    source_account_id   VARCHAR(64) NOT NULL,
    dest_account_id     VARCHAR(64) NOT NULL,
    source_currency     CHAR(3) NOT NULL,
    dest_currency       CHAR(3) NOT NULL,
    source_amount_minor BIGINT NOT NULL,
    dest_amount_minor   BIGINT NOT NULL,
    fx_quote_id         VARCHAR(64),
    status              VARCHAR(24) NOT NULL,
    -- INITIATED | SOURCE_DEBITED | FX_CONVERTED | COMPLETED | COMPENSATING | FAILED_REFUNDED
    failure_reason      TEXT,
    version             BIGINT NOT NULL DEFAULT 0,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Written in the EXACT SAME DB transaction as state updates!
CREATE TABLE outbox_events (
    event_id            VARCHAR(64) PRIMARY KEY,
    aggregate_id        VARCHAR(64) NOT NULL,  -- transfer_id (Kafka partition key)
    event_type          VARCHAR(48) NOT NULL,
    payload             JSONB NOT NULL,
    published           BOOLEAN NOT NULL DEFAULT FALSE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_outbox_unpublished ON outbox_events (created_at) WHERE published = FALSE;
```

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    Client(["Mobile / Web / B2B API"]) --> GW["API Gateway\n(AuthN, Rate Limit, TLS)"]
    GW --> TransferAPI["Transfer Service & Saga Orchestrator\n(Idempotency Check + State Machine)"]

    TransferAPI <-->|"Lock / Validate Quote (TTL)"| FXSvc["FX Quote & Rate Engine\n(Mid-Market Feed + Spread)"]
    TransferAPI <-->|"Idempotency Hot Cache"| Redis[("Redis Cluster")]

    subgraph SourceShard ["Source Currency Shard (e.g., USD DB)"]
        SrcAcc[("Accounts + Ledger\n+ Outbox Table")]
    end

    subgraph DestShard ["Dest Currency Shard (e.g., EUR DB)"]
        DstAcc[("Accounts + Ledger\n+ Outbox Table")]
    end

    TransferAPI -->|"Step 1: Local ACID Debit + Outbox"| SrcAcc
    OutboxRelay["CDC / Outbox Relay\n(Debezium / Poller)"] --> SrcAcc
    OutboxRelay --> DstAcc
    OutboxRelay -->|"Ordered by transfer_id"| Kafka["Kafka Event Bus"]

    Kafka --> FxWorker["FX Liquidity Worker"]
    Kafka --> DestWorker["Dest Credit / Payout Worker"]
    Kafka --> CompWorker["Compensation Worker\n(Auto-Refund on Failure)"]

    FxWorker -->|"Update FX Position Accounts"| TransferAPI
    DestWorker -->|"Step 3: Idempotent Credit + Outbox"| DstAcc
    CompWorker -->|"Reverse Posting on Failure"| SrcAcc
```

### End-to-End Flow (Happy Path)
1. **Quote Lock:** Client requests `POST /v1/fx-quotes` (`\$100 USD -> EUR`). FX Service snapshots live rate (`0.921500`), applies fee (`\$1.50`), computes `dest_amount_minor = 9077` (€90.77), and stores `fxq_9921` with `expires_at = now + 60s`.
2. **Transfer Initiation (Idempotent):** Client calls `POST /v1/transfers` with `Idempotency-Key` and `fx_quote_id`. Transfer Service verifies quote is `ACTIVE` & unexpired, consumes it atomically, and persists `transfer(INITIATED)` + `outbox(TransferInitiated)`.
3. **Saga Step 1 (Debit Source):** Source Shard atomically debits `acc_us_1` (`-\$100.00`), credits `USD_FX_BRIDGE` (`+\$98.50`) and `USD_FEE_REVENUE` (`+\$1.50`), and writes `outbox(SourceDebited)`.
4. **Saga Step 2 (FX Settlement):** FX Liquidity account converts `USD_FX_BRIDGE` to `EUR_FX_BRIDGE` at the locked quote rate (`€90.77`), emitting `FxConverted`.
5. **Saga Step 3 (Credit Destination):** Dest Shard atomically debits `EUR_FX_BRIDGE` (`-€90.77`) and credits `acc_eu_9` (`+€90.77`), marking transfer `COMPLETED`!

---

## 5. Deep Dive #1: Transaction Isolation Levels & Anomalies (17–24 min)

Choosing the wrong SQL isolation level is a classic way money disappears in production:

| Isolation Level | What Can Go Wrong in Money Transfers? | Safe for Ledger Writes? |
| :--- | :--- | :--- |
| **`READ UNCOMMITTED`** | **Dirty Reads:** Transfer B sees funds from Transfer A before A rolls back. | **NEVER.** |
| **`READ COMMITTED`** (Postgres default) | **Lost Update / Non-Repeatable Read:** Two concurrent transfers read `balance = \$100`, both check `100 >= 80`, and if updated blindly (`SET balance = 20`), `$60` vanishes or balance goes negative! | **ONLY** if using atomic relative updates (`UPDATE ... SET balance = balance - 80 WHERE balance >= 80`) or explicit `SELECT ... FOR UPDATE`. |
| **`REPEATABLE READ` (Snapshot Isolation)** | **Write Skew Anomaly:** User has a joint limit or two pockets (`checking \$60 + savings \$60`, rule: `checking + savings >= \$100` overdraft guard). Tx1 reads both, withdraws `\$50` from `checking`; Tx2 reads same snapshot, withdraws `\$50` from `savings`. Both touch *disjoint* rows so Snapshot Isolation commits **both**, violating the invariant (`\$20 < \$100`)! | **NO** for multi-row invariants without explicit locks (`FOR UPDATE`) or `SERIALIZABLE`. |
| **`SERIALIZABLE` (SSI / 2PL)** | Detects read-write (`rw-antidependency`) cycles and aborts one transaction with `40001 serialization_failure` (client retries cleanly). Zero anomalies! | **YES**, or **`READ COMMITTED` + `SELECT FOR UPDATE` in canonical order** (higher throughput, fewer aborts on hot rows). |

> **Interview Rule of Thumb:**
> Use **`READ COMMITTED` + `SELECT ... FOR UPDATE` (ordered by `account_id`)** + **`CHECK (balance_minor >= 0)`** for high-throughput balance updates, and **`SERIALIZABLE` (SSI)** (with retry) when enforcing complex multi-row predicates like daily aggregate velocity limits!

---

## 6. Deep Dive #2: 2PC vs. Saga + Transactional Outbox & Compensations (24–31 min)

### 6.1 Why Distributed 2PC (Two-Phase Commit) Fails Here
- **Locks Across Network Calls:** In XA/2PC, the Coordinator sends `PREPARE` to Shard A, FX Pool, and Shard B, holding exclusive DB locks while waiting over the network. If Shard B or an external bank gateway stalls for 5 seconds, **every concurrent user on Shard A blocks**.
- **Coordinator SPOF / Blocking:** If the 2PC coordinator crashes after `PREPARE`, participants stay **in-doubt** holding locks until manual intervention or recovery.
- **External Banks Don't Speak XA:** SWIFT/ACH/FedNow/SEPA APIs do not implement `XA PREPARE/COMMIT`.

### 6.2 Orchestration Saga + Transactional Outbox
```mermaid
sequenceDiagram
    autonumber
    participant S as Saga Orchestrator
    participant Src as Source Shard DB
    participant Out as Outbox Relay + Kafka
    participant Dst as Dest Shard DB

    S->>Src: BEGIN TX: Debit Source + Insert Outbox(SourceDebited) + COMMIT
    Out->>S: Deliver SourceDebited (at-least-once)
    S->>Dst: Credit Dest (idempotent by transfer_id)
    alt Dest Credit Succeeds
        Dst-->>S: DestCredited
        S->>S: Mark Transfer COMPLETED
    else Permanent Failure (Account Closed / Compliance Block)
        Dst-->>S: DestCreditFailed(reason)
        S->>Src: Compensate: Credit Source Refund (New Journal!) + Mark FAILED_REFUNDED
    end
```

1. **Why Transactional Outbox?**
   - **Anti-pattern:** `COMMIT DB` then `kafka.publish()`. If the process crashes between those two lines, the money was debited from Alice, and Bob never gets credited (**zombie debit**)!
   - **Solution:** Write the business mutation **and** the `outbox_events` row in the **exact same local ACID commit**. A separate relay (Debezium CDC or polling publisher) reads committed outbox rows and publishes to Kafka **at-least-once**.
   - **Idempotent Consumers:** Since Outbox + Kafka guarantees *at-least-once* delivery, every downstream worker (`DestWorker`, `CompWorker`) deduplicates using `UNIQUE(transfer_id, step_name)` in its target DB!
2. **Compensating Transactions (Semantic Undo):**
   - Never `DELETE` or `UPDATE` an existing `ledger_posting` on failure!
   - Instead, execute a **compensating forward transaction** in reverse Saga order (`COMPENSATE_FX` $\rightarrow$ `COMPENSATE_SOURCE_REFUND`), linking `original_transfer_id` for full auditability.

---

## 7. Deep Dive #3: Cross-Currency Accounting & FX Quote Locking (31–36 min)

### 7.1 How Do You Balance Double-Entry Across Different Currencies?
You **cannot** add `-\$100 USD + €90.77 EUR == 0`!
- **Solution — Per-Currency Zero-Sum via FX Position / Bridge Accounts:**
  - Maintain dedicated internal **`FX_POOL_USD`** and **`FX_POOL_EUR`** accounts (owned by the platform's FX treasury).
  - **USD Ledger Postings:**
    - `DEBIT acc_us_1` (`-10,000` cents)
    - `CREDIT USD_FEE_REVENUE` (`+150` cents)
    - `CREDIT FX_POOL_USD` (`+9,850` cents) $\rightarrow$ **USD Sum = 0!**
  - **EUR Ledger Postings:**
    - `DEBIT FX_POOL_EUR` (`-9,077` cents)
    - `CREDIT acc_eu_9` (`+9,077` cents) $\rightarrow$ **EUR Sum = 0!**
- Now **every single currency** satisfies `SUM(postings) == 0` independently!

### 7.2 Fixed-Point Integer Math & FX Quote Locking
- **Never use `float`:** Represent rates as scaled integers (`RATE_SCALE = 1_000_000`, so `0.9215` $\rightarrow$ `921_500`).
- **Deterministic Rounding:** `dest_minor = (net_source_minor * rate_scaled + HALF_UP_OFFSET) // RATE_SCALE` (or Python `Decimal` converted strictly to `int` minor units at quote creation time—and **persisted as `int` `dest_amount_minor`** on the quote so execution never recomputes!).
- **Quote Locking & Expiry:**
  - Quote includes `expires_at` (e.g. `now + 60s`), `status = ACTIVE`.
  - When `create_transfer` runs, it atomically transitions quote `ACTIVE -> CONSUMED` (`WHERE quote_id = ? AND status = 'ACTIVE' AND expires_at >= NOW()`) so a single quote cannot be replayed across two transfers, and expired quotes are rejected!
- **Currency Decimal Differences:** Remember `JPY` has `0` decimals (`100` JPY = `100` minor units), `USD/EUR` have `2`, `BHD/KWD` have `3`. Store a currency exponent table (`MINOR_SCALE = {"USD": 100, "JPY": 1, "KWD": 1000}`) and normalize rates cleanly!

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class TransferOrchestrator {
        -AccountStore accounts
        -CurrencyLedger ledger
        -FxQuoteService fxService
        -TransactionalOutbox outbox
        -IdempotencyGuard idempotency
        +initiateTransfer(TransferRequest) TransferRecord
        +processNextOutboxBatch() int
        +executeCompensation(transferId, reason) void
    }
    class FxQuoteService {
        -Map~String, int~ ratesScaled
        -Map~String, FxQuote~ quotes
        +createQuote(srcCurr, dstCurr, srcMinor, ttlSec) FxQuote
        +consumeQuote(quoteId, nowTs) FxQuote
    }
    class TransactionalOutbox {
        -List~OutboxEvent~ events
        +enqueueInTx(event) void
        +fetchUnpublished(limit) List~OutboxEvent~
        +markPublished(eventId) void
    }
    class CurrencyLedger {
        -List~LedgerPosting~ postings
        +postBalanced(currency, entries) void
        +verifyPerCurrencyZeroSum() Map~String, int~
    }
    class StepConsumer {
        -Set~String~ processedKeys
        +handle(OutboxEvent) void
    }

    TransferOrchestrator --> FxQuoteService
    TransferOrchestrator --> TransactionalOutbox
    TransferOrchestrator --> CurrencyLedger
    TransactionalOutbox --> StepConsumer : at-least-once relay
```

### Key LLD Patterns to Highlight
1. **Saga Orchestrator (`TransferOrchestrator`):** Explicit state machine (`INITIATED -> SOURCE_DEBITED -> FX_CONVERTED -> COMPLETED`, and `COMPENSATING -> FAILED_REFUNDED`), keeping each step a small local ACID transaction.
2. **Transactional Outbox (`TransactionalOutbox`):** Enqueues `OutboxEvent` inside the same atomic lock/commit as the account balance mutation, then relays asynchronously to workers—supporting simulated crash/retry and at-least-once duplicate delivery.
3. **Idempotent Step Consumers:** Every Saga step worker deduplicates by `(transfer_id, step_name)` so duplicate outbox deliveries never double-credit or double-refund.
4. **Fixed-Point FX Quote Locking (`FxQuoteService`):** Uses `RATE_SCALE = 1_000_000` integer arithmetic (accounting for currency decimal exponents like `USD=2` vs `JPY=0`), atomic `ACTIVE -> CONSUMED` transition, and strict TTL enforcement.
5. **Per-Currency Double-Entry Conservation (`CurrencyLedger`):** Separate FX Position Pool accounts per currency so `verify_per_currency_zero_sum()` proves `0` drift in every currency at all times.

*(See runnable reference implementation in [money_transfer_system_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/money_transfer_system_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **Stuck-Saga Watchdog:** Sweeper queries transfers stuck in `SOURCE_DEBITED` or `FX_CONVERTED` for `> 60 seconds`, re-drives the next step or triggers compensation/manual ops alert if retries exhaust.
- **FX Volatility & Hedging:** When users lock quotes for 60s, the platform holds short-term FX risk; treasury hedges net `FX_POOL` exposure in batches with liquidity providers.
- **Outbox Table Bloat:** Partition `outbox_events` by day or delete/archive `published = TRUE` rows older than 24h so partial index `WHERE published = FALSE` stays tiny in RAM.

### Top 8 Rapid-Fire Interview Follow-ups
1. **Why Orchestration Saga over Choreography Saga for money transfers?**
   - Choreography (services reacting blindly to events) becomes hard to trace, debug, and compensate when there are 4+ steps (Debit, AML check, FX, Credit, Notification). An **Orchestrator** gives a single explicit state machine for timeouts, retries, and reverse-order compensations.
2. **What if the Saga crashes *after* debiting the source account and *before* writing to Kafka?**
   - Impossible with **Transactional Outbox**: the debit and the `OutboxEvent` commit in the **same local DB transaction**. On restart, the Outbox Relay reads the unpublished row and emits it to Kafka.
3. **What if the Outbox Relay publishes to Kafka and crashes before marking `published = TRUE`?**
   - On restart, it publishes the event a second time (**at-least-once**). Downstream consumers remain safe because they check a `processed_events(event_id / transfer_id + step)` table inside their own DB transaction!
4. **What if the *compensation* (refund) itself fails (e.g., user closed their source account mid-transfer)?**
   - Never silently drop the money! Route failed refunds to a dedicated **`UNCLAIMED_FUNDS_SUSPENSE`** account, emit a `HIGH` PagerDuty ops alert, and notify the customer to provide an alternate payout account.
5. **How do you handle `READ COMMITTED` vs `SERIALIZABLE` performance trade-offs?**
   - `SERIALIZABLE` (SSI) can trigger high abort rates (`40001`) under contention on hot FX pool accounts. Therefore, use `READ COMMITTED` + `SELECT FOR UPDATE` (canonical order) on hot accounts, and shard FX pool accounts (`FX_POOL_USD#0..K-1`) if needed.
6. **How do you prevent a user from locking 1,000 FX quotes to arbitrage stale rates?**
   - Short quote TTL (`30–60s`), per-user active quote rate limits, and optional spread buffer during high market volatility (circuit breaker on FX feed staleness `> 5s`).
7. **How do you convert between currencies with different minor units (e.g., `USD` 2 decimals vs `JPY` 0 decimals)?**
   - Convert `source_minor` to major-unit rational via `10^(-src_exp)`, multiply by `rate_scaled`, and multiply by `10^(dst_exp)` before integer rounding—never assume every currency has 100 minor units!
8. **How do you handle an external bank payout (ACH/SWIFT) whose outcome arrives asynchronously hours later?**
   - Model `PAYOUT_PENDING` as a distinct Saga state. Funds sit in `OUTBOUND_CLEARING` GL account; webhook/ISO-20022 settlement confirmation transitions to `COMPLETED`, whereas an ACH Return (`R01`/`R03`) triggers the compensation workflow.

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: our Money Transfer System uses **Orchestrated Sagas + Transactional Outbox** instead of distributed 2PC so we never hold database locks across network or bank-rail calls. Every local shard update uses **ordered pessimistic locking** (avoiding `READ COMMITTED` lost updates and Snapshot Isolation write skew) and commits its `OutboxEvent` atomically. Cross-currency transfers lock time-bound **integer fixed-point FX quotes** and settle through per-currency **FX Pool accounts**, guaranteeing exact zero-sum conservation in every currency independently, while **idempotent step consumers** and **reverse-order compensating transactions** guarantee safe retries and automatic refunds on permanent downstream failures."*
