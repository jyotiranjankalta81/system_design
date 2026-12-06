# Digital Wallet — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Digital Wallet** (Apple Cash / PayPay / Venmo / GrabPay style) end-to-end—covering **Double-Entry Ledger Architecture**, **Atomic Holds (Reserve / Capture / Release)**, **Deadlock-Free Lock Ordering**, **Optimistic vs. Pessimistic Concurrency**, **Hot-Account Sharding**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Top-up/Withdrawal, P2P Transfer, Merchant Pay, Two-Phase Holds (Reserve/Capture/Release/Expire), Transaction History. **NFR:** Strong consistency (zero negative balance / double spend), `< 100 ms` p99 P2P latency, `99.99%` availability, `10K–50K TPS`, full auditability. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `100M` users, `10K` avg / `50K` peak TPS, integer minor-unit sizing (`BIGINT`), ledger row storage (`~250 B/entry` $\rightarrow$ `~100 TB/yr` partitioned), Redis idempotency cache (`~5 GB`), DB shard count (`16–32` shards). |
| **09–13 min** | **3. Core Contracts, APIs & Data Model** | REST/gRPC APIs with mandatory `Idempotency-Key`; SQL schema (`wallets`, `wallet_holds`, `ledger_journals`, `ledger_postings`, `idempotency_records`); `BIGINT` minor units (never `FLOAT`!). |
| **13–17 min** | **4. High-Level Design (HLD)** | Draw end-to-end flow: `Client -> API Gateway -> Wallet Service (Shard Router) -> Sharded Ledger DB (Primary + Sync Replica)`, plus `Redis (Idempotency/Cache)`, `Kafka (Async Events/Notifications)`, and `Reconciliation Engine`. |
| **17–24 min** | **5. Deep Dive #1: Ledger & Hold/Capture** | Why materialized balance (`available` + `held`) + append-only double-entry ledger; Two-Phase Hold lifecycle (`RESERVED` $\rightarrow$ `CAPTURED` / `PARTIAL_CAPTURED` / `RELEASED` / `EXPIRED`); integer minor-unit & zero-sum invariants. |
| **24–31 min** | **6. Deep Dive #2: Concurrency & Deadlocks** | **Pessimistic (`SELECT FOR UPDATE`)** vs **Optimistic (OCC `version` CAS)**; canonical **lexicographical lock ordering** (`min(a,b)` then `max(a,b)`) to eliminate deadlocks; idempotency state machine. |
| **31–36 min** | **7. Deep Dive #3: Hot-Account Sharding** | Mega-merchant / promo / fee account bottleneck (`1` row = max ~1K TPS); **Account Sharding** (`merchant#0..N-1`), scatter-gather balance reads, shard-aware debit routing, and async shard consolidation. |
| **36–42 min** | **8. LLD (Low-Level Design)** | Class diagram + patterns: `WalletEngine`, `ConcurrencyStrategy` (Pessimistic vs Optimistic), `HotAccountRouter`, `HoldManager`, `DoubleEntryLedger`, `IdempotencyStore`. |
| **42–45 min** | **9. Reliability, Ops & Rapid-Fire Q&A** | Daily ledger reconciliation, hold expiry sweeper, multi-region active-passive vs shard-homed active-active, rapid-fire follow-ups. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Wallet Lifecycle & Funding:** Create multi-state wallets (`ACTIVE`, `FROZEN`, `CLOSED`) per user/merchant; support **Top-Up** (deposit from bank/card clearing) and **Withdrawal** (payout to external rail).
2. **Atomic P2P & Merchant Payments:** Instant wallet-to-wallet transfers and merchant checkout payments with optional platform fee splits—all-or-nothing atomicity.
3. **Two-Phase Authorization Holds (Reserve / Capture / Release):**
   - **Reserve (Hold):** Lock funds on a payer's wallet before final amount is known (e.g., rideshare pre-auth `\$50.00`, hotel deposit, e-commerce order placement).
   - **Capture (Full or Partial):** Settle up to the reserved amount (e.g., capture `\$37.50` and automatically release the unused `\$12.50` back to `available`).
   - **Release / Expire:** Cancel a hold explicitly or auto-expire stale holds via TTL sweeper.
4. **Transaction History & Audit Trail:** Immutable, queryable ledger statement showing every credit, debit, hold, and fee with exact before/after accountability.

### Non-Functional Requirements (NFR)
1. **Strict Financial Correctness (Zero-Loss / Zero-Double-Spend):** Linearizable balance updates; `available_balance >= 0` and `held_balance >= 0` invariants enforced atomically; **zero `float`/`double`** arithmetic (always `int64` minor units like cents/paise).
2. **Low Latency:** `p99 < 100 ms` for P2P transfers and merchant pay/reserve operations.
3. **High Availability & Durability:** `99.99%` availability; synchronous replication (`RPO = 0`) within region across Availability Zones.
4. **High Throughput & Hot-Key Resilience:** Sustain `10K` avg / `50K` peak TPS globally, including flash-sale spikes where thousands of users pay **one mega-merchant** simultaneously.
5. **Idempotency:** Retries due to mobile network drops or gateway timeouts must **never** double-charge a user.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a single-currency (or per-currency-pocket) Digital Wallet supporting top-up, P2P, merchant pay, and Reserve/Capture/Release holds at ~50K peak TPS and <100ms p99. I'll prioritize strict ledger consistency (no double spend, no lost money), deadlock-free concurrency, and hot-account sharding. Should we keep external card/bank settlement abstracted behind a clearing account?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Traffic & QPS
- **Users:** `100M` registered users, `20M` DAU.
- **Transaction Volume:** Average `10,000 TPS`, Peak (lunch/flash-sale/payday) **`50,000 TPS`**.
- **Read-to-Write Ratio:** Balance checks & history reads are ~5x writes $\rightarrow$ **`250,000` read QPS** peak (served largely from read replicas / short-TTL cache for non-authoritative UI reads; writes & balance checks during debit always hit Primary).

### Storage & Ledger Sizing
- Every financial transaction writes:
  - `1` `ledger_journal` row (`~120 B`)
  - `2–4` `ledger_postings` rows (debit user, credit merchant/peer, optional fee split) $\times$ `~100 B` = `~300 B`
  - Total per transaction: `~420 B` + indexes (`~180 B`) $\approx$ **`600 B/tx`**.
- Daily storage at `10,000` avg TPS:
  $$10{,}000 \times 86{,}400 = 864\text{M tx/day} \approx 8.64 \times 10^8 \times 600\text{ B} \approx \mathbf{518\text{ GB/day}}$$
  *(If 10K TPS is peak and avg is ~3K TPS $\rightarrow$ ~155 GB/day $\approx$ **56 TB/year** raw, ~170 TB with 3x replication).*
- **Sharding Strategy:** Partition by `wallet_id` (or `shard_key`) across **`32` PostgreSQL / Vitess / CockroachDB shards** $\rightarrow$ `~1,560 TPS/shard` at 50K peak (very comfortable for NVMe SSDs with connection pooling!).

### Idempotency Cache Sizing (Redis)
- Keep `24-hour` hot idempotency keys in Redis (backed by durable `idempotency_records` table in DB for longer retention):
  - `864M` keys/day (or `~260M` at 3K avg TPS) $\times$ `128 B` $\approx$ **33 GB** across a Redis cluster (or `4-hour` Redis hot window = `~5.5 GB`, falling back to DB unique index on miss).

---

## 3. Core Contracts, APIs & Data Model (09–13 min)

### Core HTTP/gRPC APIs
Every mutating endpoint **requires** `Idempotency-Key` (UUIDv4 generated by client per user intent).

```text
POST /v1/wallets/{wallet_id}/topups
  Headers: Idempotency-Key: <uuid>
  Body:    { "amount_minor": 5000, "currency": "USD", "source_ref": "ach_981" }
  -> 200 OK { "tx_id": "tx_101", "available_minor": 15000, "held_minor": 0 }

POST /v1/transfers/p2p
  Headers: Idempotency-Key: <uuid>
  Body:    { "from_wallet_id": "w_alice", "to_wallet_id": "w_bob", "amount_minor": 2500, "currency": "USD" }
  -> 200 OK { "tx_id": "tx_102", "status": "POSTED" }

POST /v1/holds                      # Two-Phase Reserve
  Headers: Idempotency-Key: <uuid>
  Body:    { "wallet_id": "w_alice", "merchant_id": "m_uber", "amount_minor": 5000, "ttl_seconds": 3600 }
  -> 201 Created { "hold_id": "h_77", "status": "RESERVED", "available_minor": 10000, "held_minor": 5000 }

POST /v1/holds/{hold_id}/capture    # Full or Partial Capture
  Headers: Idempotency-Key: <uuid>
  Body:    { "capture_amount_minor": 3750 }   # auto-releases remaining 1250 minor units!
  -> 200 OK { "hold_id": "h_77", "status": "CAPTURED", "captured_minor": 3750, "released_minor": 1250 }

POST /v1/holds/{hold_id}/release    # Explicit Void / Cancel
  Headers: Idempotency-Key: <uuid>
  -> 200 OK { "hold_id": "h_77", "status": "RELEASED" }
```

### Relational Data Model (ACID Ledger Schema)
```sql
-- 1. Materialized Balance Table (Fast O(1) authorization checks)
CREATE TABLE wallets (
    wallet_id       VARCHAR(64) PRIMARY KEY,
    owner_id        VARCHAR(64) NOT NULL,
    wallet_type     VARCHAR(16) NOT NULL,  -- USER | MERCHANT | SYSTEM_CLEARING | FEE
    currency        CHAR(3) NOT NULL,
    available_minor BIGINT NOT NULL CHECK (available_minor >= 0),
    held_minor      BIGINT NOT NULL CHECK (held_minor >= 0),
    status          VARCHAR(16) NOT NULL DEFAULT 'ACTIVE', -- ACTIVE | FROZEN | CLOSED
    version         BIGINT NOT NULL DEFAULT 0,             -- For Optimistic Locking (OCC)
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Two-Phase Authorization Holds
CREATE TABLE wallet_holds (
    hold_id         VARCHAR(64) PRIMARY KEY,
    wallet_id       VARCHAR(64) NOT NULL REFERENCES wallets(wallet_id),
    merchant_id     VARCHAR(64) NOT NULL,
    amount_minor    BIGINT NOT NULL CHECK (amount_minor > 0),
    captured_minor  BIGINT NOT NULL DEFAULT 0,
    status          VARCHAR(20) NOT NULL,  -- RESERVED | CAPTURED | RELEASED | EXPIRED
    expires_at      TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. Immutable Double-Entry Ledger (Source of Truth)
CREATE TABLE ledger_journals (
    journal_id      VARCHAR(64) PRIMARY KEY,
    idempotency_key VARCHAR(128) UNIQUE NOT NULL,
    tx_type         VARCHAR(24) NOT NULL,  -- TOPUP | P2P | MERCHANT_PAY | CAPTURE | WITHDRAWAL
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE ledger_postings (
    posting_id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    journal_id      VARCHAR(64) NOT NULL REFERENCES ledger_journals(journal_id),
    wallet_id       VARCHAR(64) NOT NULL,
    direction       SMALLINT NOT NULL CHECK (direction IN (-1, 1)), -- -1=DEBIT, +1=CREDIT
    amount_minor    BIGINT NOT NULL CHECK (amount_minor > 0),
    balance_after   BIGINT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
-- Invariant per journal_id: SUM(direction * amount_minor) == 0
```

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    Client(["Mobile App / Merchant Checkout"]) --> GW["API Gateway\n(AuthN, TLS, Rate Limit)"]
    GW --> WalletSvc["Wallet Service Cluster\n(Stateless Workers + Idempotency Guard)"]

    WalletSvc <-->|"Fast Idempotency Lock\n& UI Read Cache"| Redis[("Redis Cluster")]
    WalletSvc -->|"Hot-Account Routing\n(merchant#0..N-1)"| Router["Shard & Lock Coordinator"]

    subgraph Storage ["Sharded ACID Ledger Storage (Multi-AZ)"]
        Router -->|"Tx Shard A"| DB1[("Ledger DB Shard 1\nPrimary + Sync Replica")]
        Router -->|"Tx Shard B / Cross-Shard Saga"| DB2[("Ledger DB Shard 2\nPrimary + Sync Replica")]
        Outbox["Transactional Outbox Poller"] --> DB1
        Outbox --> DB2
    end

    Outbox -->|"At-Least-Once Events"| Kafka["Kafka Event Bus"]
    Kafka --> Notif["Push / Receipt Service"]
    Kafka --> Fraud["Real-Time Fraud / AML"]
    Kafka --> Analytics["Data Warehouse / Daily Recon"]
    Sweeper["Hold Expiry Sweeper"] -->|"Release Expired Holds"| WalletSvc
```

### End-to-End Request Lifecycle (P2P / Merchant Pay)
1. **Gateway Validation:** Client sends `POST /v1/transfers/p2p` with `Idempotency-Key` and JWT. Gateway authenticates user and checks rate limits.
2. **Idempotency Check:** Wallet Service checks `(caller_id, idempotency_key)` in Redis / DB.
   - If `COMPLETED` with matching request hash $\rightarrow$ immediately return stored response (`200 OK`).
   - If `COMPLETED` with **different** request hash (same key reused for different amount/recipient!) $\rightarrow$ reject `422 Unprocessable Entity` / `409 Conflict`.
   - If `IN_PROGRESS` $\rightarrow$ reject `409 Conflict` (concurrent duplicate retry).
3. **Hot-Account Resolution:** If recipient is a hot merchant (`m_mega`), resolve credit target to one of its sharded sub-accounts (`m_mega#shard_3`).
4. **Atomic Ledger Transaction:**
   - Acquire locks in **canonical sorted `wallet_id` order** (or run OCC retry loop).
   - Validate `status == ACTIVE` and `available_minor >= amount_minor`.
   - Update `wallets` (`available_minor` debit/credit), insert `ledger_journals` + balanced `ledger_postings` (`SUM == 0`), insert `outbox_events`, and mark `idempotency_records` `COMPLETED`—all inside **one ACID transaction**.
5. **Async Fan-Out:** Outbox publisher pushes `WalletTransferCompleted` to Kafka for push notifications, fraud scoring, and warehouse ETL.

---

## 5. Deep Dive #1: Ledger-Backed Balances & Hold/Capture Mechanics (17–24 min)

### 5.1 Why Not Just `UPDATE accounts SET balance = balance - 100`?
- **Mutable balance alone has no audit trail:** If a bug corrupts a balance or a user disputes a charge, you cannot reconstruct *why* the balance is `\$42.00`.
- **Event-sourcing (`SUM(postings)`) alone is too slow for writes:** Summing 100,000 historical rows on every debit would crush DB latency.
- **Production Solution — Hybrid Dual-Write in One ACID Tx:**
  - `wallets` stores **materialized `available_minor` + `held_minor`** for $O(1)$ balance checks.
  - `ledger_postings` stores the **immutable double-entry log** (`SUM(debits) == SUM(credits)` across user wallets + `SYSTEM_CLEARING` + `FEE_REVENUE`).
  - Both are updated in the **same database transaction**, guaranteeing 100% consistency between the materialized cache and the source-of-truth ledger.

### 5.2 Two-Phase Authorization Hold State Machine
```mermaid
stateDiagram-v2
    [*] --> RESERVED: "reserve(amount)"
    RESERVED --> CAPTURED: "capture(amount <= reserved)\nunused -> available"
    RESERVED --> RELEASED: "release() / void"
    RESERVED --> EXPIRED: "TTL Sweeper\n(expires_at < now)"
    CAPTURED --> [*]
    RELEASED --> [*]
    EXPIRED --> [*]
```

- **Step 1 — `reserve(wallet_id, amount)`:**
  - Verify `available_minor >= amount`.
  - Atomically set: `available_minor -= amount`, `held_minor += amount`.
  - Total balance (`available + held`) is unchanged! The user simply cannot double-spend the held `amount`.
- **Step 2 — `capture(hold_id, capture_amount)` (Full or Partial):**
  - Verify hold is `RESERVED`, not expired, and `0 < capture_amount <= hold.amount_minor`.
  - `unused = hold.amount_minor - capture_amount`.
  - Atomically:
    - `payer.held_minor -= hold.amount_minor`
    - `payer.available_minor += unused` *(instant partial-capture refund!)*
    - `merchant.available_minor += capture_amount` (minus optional `platform_fee` credited to `FEE` wallet).
    - Write balanced `ledger_postings` for the captured transfer.
    - Mark hold `CAPTURED`.
- **Step 3 — `release(hold_id)` or `expire`:**
  - Atomically: `payer.held_minor -= hold.amount_minor`, `payer.available_minor += hold.amount_minor`, mark `RELEASED` or `EXPIRED`.
  - **Idempotency on Expiry vs Capture:** Use `WHERE status = 'RESERVED'` (or lock the hold row first) so an expiry sweeper and a late `capture()` **never** race to both credit and release the same hold!

---

## 6. Deep Dive #2: Concurrency Control & Deadlock-Free Locking (24–31 min)

### 6.1 The Classic Wallet Deadlock
Suppose `Alice -> Bob (\$10)` runs concurrently with `Bob -> Alice (\$20)`:
- Tx 1 locks `Alice`, waits for `Bob`.
- Tx 2 locks `Bob`, waits for `Alice`.
- **Result:** Circular wait $\rightarrow$ DB deadlock detector aborts one transaction after 100–1000 ms, tanking tail latency!

### 6.2 Deadlock-Free Canonical Lock Ordering
- **Rule:** Whenever a transaction must lock multiple wallets `[w1, w2, ... wn]`, **deduplicate and sort wallet IDs lexicographically** (`sorted(set(wallet_ids))`) before acquiring locks!
- Now both `Alice -> Bob` and `Bob -> Alice` lock **`Alice` first, then `Bob`**. A cycle in the lock-wait graph is **mathematically impossible** (Coffman's circular-wait condition is broken).

### 6.3 Pessimistic Locking vs. Optimistic Concurrency Control (OCC)
| Dimension | Pessimistic (`SELECT ... FOR UPDATE`) | Optimistic (`version` CAS + Retry) |
| :--- | :--- | :--- |
| **Mechanism** | Acquire exclusive row locks upfront in canonical order. | Read `(balance, version)`, compute locally, `UPDATE ... WHERE version = old_ver`. |
| **Best When** | **High contention** (popular merchant, joint family wallet, frequent concurrent writes). | **Low contention** (typical P2P consumer wallet: 1–2 tx/day). |
| **Failure Mode** | Lock queuing increases latency; requires canonical lock order to prevent deadlocks. | Retry storms under contention (`N` concurrent writers $\rightarrow$ 1 succeeds, `N-1` retry!). |
| **Hybrid Rule** | **Use Pessimistic** for high-contention merchant/clearing wallets (or when `retry_count > 1`); **OCC with bounded exponential backoff + jitter** works great for low-contention user wallets. |

---

## 7. Deep Dive #3: Hot-Account Sharding & Cross-Shard Transfers (31–36 min)

### 7.1 The Hot-Account Bottleneck
Imagine Uber, Starbucks, or a `"PLATFORM_FEE"` / `"PROMO_BUDGET"` wallet receiving **20,000 credits/sec**.
- Even with canonical lock ordering, **all 20,000 tx/sec serialize on one `UPDATE wallets WHERE wallet_id = 'm_starbucks'` row lock!**
- Postgres/MySQL single-row update ceiling is ~`1,000–3,000 TPS` $\rightarrow$ lock queue explodes, connection pool exhausts, P2P traffic on the same shard suffers collateral damage!

### 7.2 Solution: Sharded Sub-Accounts (Scatter-Credit / Gather-Read)
```mermaid
flowchart LR
    P1["Payer 1"] -->|"Credit Shard 0"| S0["m_starbucks#0\n(Shard A)"]
    P2["Payer 2"] -->|"Credit Shard 1"| S1["m_starbucks#1\n(Shard B)"]
    P3["Payer 3"] -->|"Credit Shard K-1"| SK["m_starbucks#K-1\n(Shard C)"]
    S0 & S1 & SK -.->|"Periodic Rollup / Settlement"| Master["m_starbucks#main\n(Payout Account)"]
```

- **Fan-Out Shards (`K = 16` or `64`):** Flag hot accounts (`is_sharded = true, num_shards = 16`).
- **Credits (Incoming Payments):** Pick `shard_idx = hash(tx_id) % K` (or random/local-shard affinity). Contention drops by **$K\times$** (e.g., `20,000 TPS / 32 = 625 TPS/shard`)!
- **Balance Reads:** Return `SUM(available_minor)` across the $K$ shards (or serve cached periodic rollup for merchant dashboard).
- **Debits / Payouts from a Hot Account:**
  - *Option A (Async Consolidation):* Background sweeper periodically transfers balances from `#0..#K-1` into `#main` (via standard idempotent ledger journals), and merchant payouts debit `#main`.
  - *Option B (Direct Multi-Shard Debit):* Try debiting a single shard with enough funds; if fragmented, lock the needed shards in canonical order and debit across them.

### 7.3 What If Payer & Payee Live on Different DB Shards?
- **Within same DB shard:** Single local ACID transaction.
- **Across DB shards:** Either:
  1. **Co-locate by region/tenant** where possible, OR
  2. **2-Step Saga / Outbox Transfer:** Debit Payer on Shard A (`PENDING_CREDIT` to local `INTER_SHARD_TRANSIT` GL) $\rightarrow$ Outbox event $\rightarrow$ Credit Payee on Shard B (idempotent by `journal_id`) $\rightarrow$ mark completed. *(Covered in full depth in Money Transfer System!)*

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class WalletService {
        -WalletStore store
        -DoubleEntryLedger ledger
        -IdempotencyStore idempotency
        -HotAccountRouter hotRouter
        -ConcurrencyStrategy concurrency
        +createWallet(ownerId, currency, initialMinor) Wallet
        +topup(walletId, amount, idempotencyKey) TxReceipt
        +transfer(fromId, toId, amount, idempotencyKey) TxReceipt
        +reserveHold(walletId, merchantId, amount, ttlSec, key) Hold
        +captureHold(holdId, captureAmount, feeWalletId, feeMinor, key) TxReceipt
        +releaseHold(holdId, key) Hold
        +getTotalBalance(walletId) BalanceSummary
    }

    class ConcurrencyStrategy {
        <<interface>>
        +execute(walletIds, fn) Result
    }
    class PessimisticOrderedLockStrategy {
        -StripedLockManager lockManager
        +execute(walletIds, fn) Result
    }
    class OptimisticRetryStrategy {
        -int maxRetries
        +execute(walletIds, fn) Result
    }
    class HotAccountRouter {
        -Map~String, int~ shardCounts
        +registerHotAccount(walletId, shards) void
        +resolveCreditTarget(walletId, txSeed) String
        +allShardIds(walletId) List~String~
    }
    class DoubleEntryLedger {
        -List~LedgerJournal~ journals
        +post(txType, entries, idempotencyKey) LedgerJournal
        +verifyZeroSumInvariant() bool
    }

    WalletService --> ConcurrencyStrategy : Strategy
    ConcurrencyStrategy <|.. PessimisticOrderedLockStrategy
    ConcurrencyStrategy <|.. OptimisticRetryStrategy
    WalletService --> HotAccountRouter
    WalletService --> DoubleEntryLedger
```

### Key LLD Patterns to Highlight
1. **Strategy Pattern (`ConcurrencyStrategy`):** Cleanly separates `PessimisticOrderedLockStrategy` (canonical lexicographical lock ordering via striped/per-wallet locks) from `OptimisticRetryStrategy` (`version` CAS with exponential backoff + jitter), letting the interviewer see both side-by-side.
2. **State Machine + Guarded Transitions (`HoldStatus`):** Explicit `RESERVED -> CAPTURED | RELEASED | EXPIRED` transitions; partial capture atomically settles `capture_minor` and refunds `hold.amount - capture_minor`.
3. **Integer Minor-Unit Arithmetic (`int`):** All amounts are positive integer minor units (e.g., `1050` = `\$10.50`). Zero floating-point rounding drift.
4. **Canonical Lock Ordering (`sorted(set(wallet_ids))`):** Prevents deadlocks even under adversarial simultaneous `A -> B` and `B -> A` bursts.
5. **Hot-Account Sharding (`HotAccountRouter`):** Transparently routes credits to `merchant#shard_i` and aggregates `available_minor` / `held_minor` across shards on read + supports shard consolidation.

*(See runnable reference implementation in [digital_wallet_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/digital_wallet_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **Continuous Reconciliation:** Hourly/daily batch job verifies:
  1. Every `ledger_journal` sums to `0` (`SUM(debits) == SUM(credits)`).
  2. For every wallet: `wallets.available + wallets.held == SUM(postings for wallet)` (accounting for active holds).
  3. External bank settlement files match `SYSTEM_CLEARING` postings.
- **Hold Expiry Sweeper:** Indexed scan `WHERE status = 'RESERVED' AND expires_at < NOW() LIMIT 500` runs every 30s to unlock forgotten pre-authorizations.
- **Graceful Degradation:** If Redis idempotency cache fails, fall back directly to the DB `UNIQUE(idempotency_key)` constraint—never bypass idempotency!

### Top 8 Rapid-Fire Interview Follow-ups
1. **Why use `BIGINT` minor units instead of `DECIMAL` or `FLOAT`?**
   - `FLOAT`/`DOUBLE` cannot represent `0.1` cleanly in IEEE-754 binary (`0.1 + 0.2 != 0.3`), causing penny leaks. `BIGINT` minor units (cents/paise/satoshis) give exact integer arithmetic, faster CPU instructions, and compact 8-byte storage (`DECIMAL` works in SQL too, but integer minor units prevent precision mismatches across Python/Go/JS/JSON).
2. **How do you prevent a client from double-spending via two simultaneous requests on the same wallet?**
   - Both requests either acquire the exclusive row/wallet lock on `wallet_id` (pessimistic) or race on `version` CAS (optimistic). Only the first commits; the second sees the updated `available_minor` and fails with `InsufficientFundsError`.
3. **What if a user sends two concurrent requests with the *same* `Idempotency-Key` before the first finishes?**
   - Insert an `idempotency_records` row with status `IN_PROGRESS` (or `SET NX` in Redis). The second request hits the unique conflict: either return `409 Conflict (Request in progress)` or wait briefly and replay the result once committed.
4. **What if a client reuses an `Idempotency-Key` with a different amount or recipient?**
   - Store `request_hash = SHA256(canonical_payload)` with the idempotency key. If `request_hash` differs, reject with `422 Unprocessable Entity`—preventing silent bugs or replay attacks.
5. **Can a wallet balance ever match `ledger_postings` if a hold is active?**
   - Yes, if you model holds either as (a) `available_minor + held_minor == ledger_balance` (materialized hold column, where holds don't leave the wallet until capture), OR (b) moving funds to a `HOLD_ESCROW` sub-account in the ledger on reserve and back on release. Both preserve zero-sum!
6. **How do you handle a partial capture followed by a second capture on the same hold?**
   - In standard card/wallet pre-auth, a single capture finalizes the hold and auto-releases the remainder (`RESERVED -> CAPTURED`). If multi-capture (like split e-commerce shipments) is required, track `remaining_minor` on the hold until explicit `close_hold` or expiry.
7. **How do you handle hot accounts when a merchant also issues frequent refunds (debits)?**
   - Keep `num_shards` moderate (e.g., 16–32), run an async consolidation job every few seconds moving shard balances to `merchant#main`, and route refunds out of `#main` (or pick a shard with `available >= refund_amount`).
8. **How do you prevent a deadlock if a transaction locks a `wallet_hold` AND two `wallets`?**
   - Always enforce a global lock hierarchy: lock **wallets first (in sorted `wallet_id` order)**, or lock **holds first, then sorted wallets**—never mix orders across code paths!

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: we built a **ledger-backed Digital Wallet** where every balance mutation updates materialized `(available_minor, held_minor)` columns and an **immutable double-entry ledger** (`SUM == 0`) inside the same ACID transaction using **integer minor units**. We guarantee **idempotency** via `(key, payload_hash)` enforcement, support **Two-Phase Holds** (Reserve, full/partial Capture, Release, Expiry), eliminate deadlocks via **canonical sorted lock ordering** (with OCC as an alternative for low-contention wallets), and solve mega-merchant bottlenecks via **hot-account sharding** (`merchant#0..K-1`) with periodic consolidation and continuous reconciliation."*
