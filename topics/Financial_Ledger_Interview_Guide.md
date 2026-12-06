# Financial Ledger (Double-Entry, Immutability & Hot-Account Partitioning) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Financial Ledger** (TigerBeetle / Stripe Ledger / Modern Core Banking style) end-to-end—covering **Double-Entry Accounting**, **Strict Append-Only Immutability**, **Integer Minor-Unit Arithmetic**, **Balance Checkpoints**, **Two-Phase Pending/Posted Holds**, **Hot-Account Sub-Ledger Partitioning**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Double-entry `JournalEntry` (`sum(debits) == sum(credits)` per currency), strict immutability (no `UPDATE`/`DELETE`), reversing/adjustment entries, two-phase holds (`PENDING -> POSTED/VOID`), point-in-time balance & statement queries. **NFR:** Zero lost/corrupted cents, strict serializability per account, `10K–50K TPS`, `< 20 ms` p99 write latency, 7+ year auditability. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | Write TPS (`10K` entries/s $\rightarrow$ `25K–40K` postings/s), storage (`~150 B/posting` $\rightarrow$ `~450 GB/day`, `~165 TB/yr`), hot-account lock math (`1` row = ~1,000 TPS max vs `16` sub-accounts = `16,000 TPS`), checkpoint speedup (`O(1)` vs scanning millions of postings). |
| **09–13 min** | **3. Core Contracts, APIs & Data Model** | `post_entry(idempotency_key, legs)`, `create_pending_hold`, `commit_hold`, `reverse_entry`; normalized SQL DDL (`accounts`, `journal_entries`, `postings`, `balance_checkpoints`) + `CHECK` / trigger invariants. |
| **13–17 min** | **4. High-Level Design (HLD)** | Draw full write & read topology: `Clients -> API / Idempotency Layer -> Ledger Engine (Deterministic Lock Order / Partitioned Shards) -> WAL + Ledger DB -> Checkpoint Workers + CDC/Outbox -> Read Replicas / Warehouse`. |
| **17–24 min** | **5. Deep Dive #1: Double-Entry, Immutability & Reversals** | Why `UPDATE accounts SET balance = balance - 10` fails at scale; debit/credit normal-balance algebra; append-only postings; `REVERSAL` vs `ADJUSTMENT` entries; two-phase `PENDING` holds & available balance. |
| **24–31 min** | **6. Deep Dive #2: Balance Snapshots, Checkpoints & Sharding** | Calculating balances from append-only postings without full table scans (**Incremental Checkpoints** + optimistic/versioned `account_balances` cache); sharding by `entry_id` vs `account_id` (**Saga / Orchestrated Cross-Shard Transfer** vs **Single-Partition Deterministic Engine**). |
| **31–36 min** | **7. Deep Dive #3: Hot-Account Sub-Ledger Partitioning** | The merchant/platform-fee/escrow lock contention problem; splitting hot accounts into $N$ sub-ledgers (`fee#0..#N-1`), load-balanced routing, aggregated read views, and periodic background sweep consolidation. |
| **36–42 min** | **8. LLD (Low-Level Design)** | Class diagram + clean Python patterns: `AccountType` normal-balance algebra, `LedgerEngine`, `IdempotencyStore`, `HotAccountRouter`, `CheckpointStore`, deterministic deadlock-free locking, integer minor units (`int`). |
| **42–45 min** | **9. Reliability, Ops & Rapid-Fire Q&A** | Multi-currency FX bridge accounts, backdated entries & close periods, PostgreSQL vs Spanner vs TigerBeetle, rapid-fire follow-ups. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Strict Double-Entry Bookkeeping:** Every financial mutation is recorded as an atomic `JournalEntry` containing $K \ge 2$ `Posting` legs where, for every currency involved, $\sum \text{Debits} = \sum \text{Credits}$ and every amount is a strictly positive integer in minor units (e.g., cents, paise, satoshis).
2. **Account Taxonomy (Chart of Accounts):** Support the 5 canonical accounting types—`ASSET`, `LIABILITY`, `EQUITY`, `REVENUE`, `EXPENSE`—with enforced normal-balance semantics:
   - **Debit-Normal (`ASSET`, `EXPENSE`):** $\text{Balance} = \text{Debits} - \text{Credits}$.
   - **Credit-Normal (`LIABILITY`, `EQUITY`, `REVENUE`):** $\text{Balance} = \text{Credits} - \text{Debits}$.
3. **Strict Immutability:** Committed `JournalEntry` and `Posting` rows are **never updated or deleted**. Mistakes, chargebacks, or refunds are modeled exclusively via new **Reversing** or **Adjustment** journal entries linked via `reverses_entry_id`.
4. **Two-Phase Holds (Pending $\rightarrow$ Posted / Void):** Support reserving funds (`PENDING` hold) before final settlement (`COMMIT` or `VOID`), enforcing non-negative available balance checks (`posted_balance - pending_debits >= 0`) for constrained user wallets.
5. **Balance Checkpoints & Audit Statements:** Serve low-latency current balances (`available`, `pending`, `posted`), historical point-in-time balances (`as_of_seq` / `as_of_ts`), and paginated account statements.
6. **Hot-Account Scalability:** Prevent lock contention on system-wide hot accounts (e.g., `platform_fee_revenue`, `card_clearing_escrow`, mega-merchant settlement accounts).

### Non-Functional Requirements (NFR)
1. **Financial Correctness (ACID / Strict Serializability):** Zero penny loss, zero phantom money, zero double-spend under concurrent retries or crashes.
2. **Idempotency:** Every mutating API requires a client-supplied `idempotency_key`; retries with identical payloads return the exact original `JournalEntry`, while mismatched payloads fail loudly (`409 Conflict`).
3. **High Throughput & Low Latency:** **10,000+ Journal Entries/sec** (~30,000 postings/sec) with **p99 < 20 ms** commit latency, even with hot accounts.
4. **Zero Floating-Point Arithmetic:** Never use IEEE-754 `float`/`double`. Store integer minor units (`BIGINT` / `int64` or `int128`) alongside explicit ISO-4217 currency + exponent metadata.
5. **Auditability & Retention:** Complete causal lineage (`entry_id`, `correlation_id`, `created_at`, `effective_at`, `reverses_entry_id`) retained for 7–10+ years.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a double-entry financial ledger as the system of record for a high-throughput payments platform (~10K journal entries/sec, ~30K postings/sec). I'll prioritize strict immutability, integer minor-unit math, idempotent commits, fast checkpointed balances, and sub-ledger partitioning for hot accounts. Should we assume a multi-currency ledger with two-phase holds?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

Keep numbers clean and tie every calculation directly to an architectural choice:

### Throughput & Write Volume
- **Peak Journal Entries:** **10,000 entries/sec** (avg ~3,000 entries/sec).
- **Postings per Entry:** Average **3 postings** (e.g., Buyer Wallet Debit, Merchant Payable Credit, Platform Fee Credit — or 4 legs with tax):
  - **Peak Postings:** $10{,}000 \times 3 = \mathbf{30{,}000\text{ postings/sec}}$.
  - **Daily Postings (avg 3K entries/s $\times$ 3):** $9{,}000 \times 86{,}400 \approx \mathbf{778\text{M postings/day}}$ ($\sim 284\text{B postings/year}$).

### Storage Sizing
- **Posting Row Size:** `posting_id (16 B)` + `entry_id (16 B)` + `account_id (16 B)` + `seq_no (8 B)` + `direction (1 B)` + `amount (8 B)` + `currency (3 B)` + `created_at (8 B)` + tuple/index overhead ($\sim 75\text{ B}$) $\approx \mathbf{150\text{ bytes/posting}}$.
- **Daily Raw Growth:** $778\text{M} \times 150\text{ B} \approx \mathbf{117\text{ GB/day}}$ (plus ~100 GB/day for `journal_entries`, `idempotency_keys`, and B-tree indexes $\rightarrow$ **~220 GB/day**).
- **1-Year Active Storage:** $220\text{ GB} \times 365 \approx \mathbf{80\text{ TB/year}}$ (with $3\times$ replication $\rightarrow$ **~240 TB/year**).
  - *Implication:* We **must** partition `postings` & `journal_entries` by time (`created_at` month/week) or shard by ledger partition, and archive cold closed periods to immutable object storage (Parquet/Iceberg) while keeping **checkpoints** hot.

### Hot-Account Contention Math (Why Partitioning Matters)
- Suppose a single PostgreSQL row lock + fsync round-trip takes `~1 ms` under contention:
  - Theoretical ceiling on **1 hot account row**: $\frac{1000\text{ ms}}{1\text{ ms}} = \mathbf{1{,}000\text{ TPS}}$ (and degrades badly with lock queues!).
  - If `100%` of payments touch `platform_fee_revenue`, that single row caps the entire company at `< 1,000 TPS`!
  - Splitting that account into **$N = 32$ sub-ledger shards** (`fee#00..#31`) lifts theoretical ceiling to $32 \times 1{,}000 = \mathbf{32{,}000\text{ TPS}}$ with zero lock contention between shards.

### Checkpoint Read Math
- A busy merchant with `10M` postings:
  - Scanning `10M` rows on read: **seconds** (catastrophic for `GET /balance` at 50K QPS).
  - Reading latest `checkpoint` (every `1,000` postings) + `SUM` of `< 1,000` delta rows: **`< 1 ms`**.

---

## 3. Core Contracts, APIs & Data Model (09–13 min)

### Core APIs (gRPC / REST)
```text
// 1. Create Account
POST /v1/accounts
{
  "account_id": "acct_user_123_usd",
  "type": "LIABILITY",           // User wallet is a Liability on our books!
  "currency": "USD",
  "allow_overdraft": false,
  "partition_count": 1           // > 1 for hot system/merchant accounts
}

// 2. Post Balanced Journal Entry (Idempotent)
POST /v1/journal-entries
Headers: { "Idempotency-Key": "pay_99881_capture_v1" }
{
  "effective_at": "2026-12-05T15:00:00Z",
  "entry_type": "STANDARD",      // STANDARD | REVERSAL | ADJUSTMENT
  "description": "Order #99881 payment capture",
  "legs": [
    { "account_id": "acct_user_123_usd", "direction": "DEBIT",  "amount_minor": 10000, "currency": "USD" },
    { "account_id": "acct_merch_45_usd", "direction": "CREDIT", "amount_minor": 9700,  "currency": "USD" },
    { "account_id": "acct_platform_fee", "direction": "CREDIT", "amount_minor": 300,   "currency": "USD" }
  ]
}
-> 201 Created { "entry_id": "je_01J...", "status": "POSTED", "balances": { ... } }

// 3. Reverse an Existing Entry (Never DELETE/UPDATE!)
POST /v1/journal-entries/{entry_id}/reverse
Headers: { "Idempotency-Key": "pay_99881_refund_v1" }
{ "reason": "Full customer refund" }

// 4. Two-Phase Hold APIs
POST /v1/holds                   -> Reserves funds (PENDING debit/credit)
POST /v1/holds/{hold_id}/commit  -> Converts hold to POSTED journal entry (partial or full)
POST /v1/holds/{hold_id}/void    -> Releases remaining reserved funds

// 5. Query Balance & Statement
GET /v1/accounts/{account_id}/balance?as_of_seq=45000
GET /v1/accounts/{account_id}/postings?cursor=...&limit=100
```

> **Crucial Accounting Insight to State Aloud:**
> *"In a fintech/bank ledger, a **user's wallet balance is a `LIABILITY` account** on our balance sheet (we owe the user that money). Depositing \$100 debits our `Cash/Nostro ASSET` account and credits the `User Wallet LIABILITY` account. Buying something debits the `User Wallet LIABILITY` (reducing what we owe them) and credits `Merchant Payable LIABILITY` + `Fee REVENUE`."*

### Normalized Relational Schema (Append-Only Core)
```sql
CREATE TABLE accounts (
    account_id        VARCHAR(64) PRIMARY KEY,
    account_type      VARCHAR(16) NOT NULL CHECK (account_type IN ('ASSET','LIABILITY','EQUITY','REVENUE','EXPENSE')),
    currency          CHAR(3) NOT NULL,
    allow_overdraft   BOOLEAN NOT NULL DEFAULT FALSE,
    parent_account_id VARCHAR(64) NULL,          -- Non-null for sub-ledger shards (e.g. fee#00 -> fee)
    shard_count       INT NOT NULL DEFAULT 1,
    next_seq_no       BIGINT NOT NULL DEFAULT 1, -- Monotonic per-account sequence
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE journal_entries (
    entry_id          UUID PRIMARY KEY,
    idempotency_key   VARCHAR(128) NOT NULL UNIQUE,
    payload_hash      CHAR(64) NOT NULL,         -- Detects conflicting reuse of idempotency_key
    entry_type        VARCHAR(16) NOT NULL CHECK (entry_type IN ('STANDARD','REVERSAL','ADJUSTMENT')),
    reverses_entry_id UUID NULL REFERENCES journal_entries(entry_id),
    status            VARCHAR(16) NOT NULL CHECK (status IN ('PENDING','POSTED','VOIDED')),
    effective_at      TIMESTAMPTZ NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE postings (
    posting_id        UUID PRIMARY KEY,
    entry_id          UUID NOT NULL REFERENCES journal_entries(entry_id),
    account_id        VARCHAR(64) NOT NULL REFERENCES accounts(account_id),
    account_seq_no    BIGINT NOT NULL,           -- Strict gapless sequence per account!
    direction         VARCHAR(6) NOT NULL CHECK (direction IN ('DEBIT','CREDIT')),
    amount_minor      BIGINT NOT NULL CHECK (amount_minor > 0),
    currency          CHAR(3) NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (account_id, account_seq_no)
);

-- Fast O(1) Balance & Checkpoint Materialization
CREATE TABLE account_balance_checkpoints (
    account_id        VARCHAR(64) NOT NULL REFERENCES accounts(account_id),
    as_of_seq_no      BIGINT NOT NULL,
    posted_debits     BIGINT NOT NULL,
    posted_credits    BIGINT NOT NULL,
    pending_debits    BIGINT NOT NULL,
    pending_credits   BIGINT NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, as_of_seq_no)
);
```

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    Client["Payment / Checkout Services"] --> APIGW["Ledger API Gateway (TLS, Auth, Idempotency)"]
    APIGW --> Router["Hot-Account Sub-Ledger Router"]
    Router --> Engine["Ledger Transaction Coordinator"]

    subgraph Storage["Transactional Ledger Core"]
        Idem["Idempotency Store (Key + Hash)"]
        LockMgr["Deterministic Lock / Partition Sequencer"]
        WalDB[("Primary Ledger DB (Accounts, Entries, Postings, Checkpoints)")]
        Outbox[("Transactional Outbox Table")]
    end

    Engine --> Idem
    Engine --> LockMgr
    LockMgr --> WalDB
    Engine --> Outbox

    Outbox --> CDC["Debezium / CDC Relay"]
    CDC --> Kafka["Kafka: ledger.entries.posted"]
    Kafka --> CkptWorker["Async Checkpoint & Consolidation Worker"]
    Kafka --> ReadStore["Read Replica / OLAP (Statements, BI, Recon)"]
    CkptWorker --> WalDB
```

### End-to-End Write Path (Happy Path)
1. **Idempotency Gate:** Caller submits `POST /v1/journal-entries` with `Idempotency-Key`. Engine hashes canonical request payload (`SHA-256`).
2. **Pre-Validation (Stateless):** Verify $K \ge 2$ legs, all `amount_minor > 0`, and $\sum \text{Debits}[c] == \sum \text{Credits}[c]$ for every currency $c$.
3. **Hot-Account Routing:** Any leg targeting a partitioned account (e.g., `acct_platform_fee`) is deterministically/randomly mapped to one of its shards (`acct_platform_fee#07`) *before* locking.
4. **Deadlock-Free Lock Acquisition:** Deduplicate and **sort target `account_id`s lexicographically**, then lock them (`SELECT ... FOR UPDATE` or single-partition actor queue).
5. **Balance & Sequence Check:** For each debited/credited account, compute current `posted` and `pending` balance from latest checkpoint + tail postings, verify `allow_overdraft` constraint, and assign the next `account_seq_no`.
6. **Atomic Commit:** In one ACID transaction, insert `idempotency_key`, `journal_entries`, `postings`, update materialized `account_balances` / emit `outbox` event, and commit.
7. **Async Fan-Out:** CDC reads `outbox` $\rightarrow$ publishes `ledger.entries.posted` to Kafka for downstream Reconciliation, Audit Trail, Notifications, and Periodic Checkpoint/Sweep Workers.

---

## 5. Deep Dive #1: Double-Entry, Immutability & Reversals (17–24 min)

### 1. Why Single-Row `UPDATE balance` Fails in Finance
- **No Causal History:** If `balance` jumps from `\$500` to `\$420`, an overwritten row cannot prove *why*, *when*, or *who* caused the `-80`.
- **Lost-Update & Race Hazards:** Concurrent adjustments without append-only sequence checks silently clobber balances.
- **Immutability Enforcement:** At the database layer, revoke `UPDATE`/`DELETE` grants from the application role on `journal_entries` and `postings`, and attach `BEFORE UPDATE OR DELETE` triggers that raise an exception. Even a compromised app server cannot rewrite history.

### 2. Normal Balance Algebra (Zero Ambiguity)
Let $D$ be total debits and $C$ be total credits on an account:
- For **Debit-Normal** (`ASSET`, `EXPENSE`): $\text{NetBalance} = D - C$
  - Debit increases balance; Credit decreases balance.
- For **Credit-Normal** (`LIABILITY`, `EQUITY`, `REVENUE`): $\text{NetBalance} = C - D$
  - Credit increases balance; Debit decreases balance.
- **Global Trial Balance Invariant:** At any point in time across the entire ledger, for each currency:
  $$\sum_{\text{all accounts}} \text{Debits} = \sum_{\text{all accounts}} \text{Credits}$$
  And by the Accounting Equation:
  $$\text{Assets} + \text{Expenses} = \text{Liabilities} + \text{Equity} + \text{Revenue}$$

### 3. Reversing & Adjustment Entries (Correcting Mistakes)
- **Full Reversal:** Create a new `JournalEntry` with `entry_type = REVERSAL`, `reverses_entry_id = original.entry_id`, and **invert every posting's direction** (`DEBIT <-> CREDIT`) with identical amounts.
  - Guard against **double-reversal**: enforce `UNIQUE (reverses_entry_id) WHERE entry_type = 'REVERSAL'` (or track `reversed_by_entry_id` on an auxiliary state table / unique index) so two concurrent refund retries cannot refund twice!
- **Partial Adjustment:** E.g., customer got a `\$15` partial refund on a `\$100` order $\rightarrow$ post an `ADJUSTMENT` entry for `\$15` reversing a subset of legs (e.g., Debit Merchant Payable `\$15`, Credit User Wallet `\$15`), leaving the original `\$100` entry untouched.

### 4. Two-Phase Holds (`PENDING` $\rightarrow$ `POSTED` / `VOID`)
When a card authorization or payout initiation happens, funds are not settled yet, but **must not be double-spent**:
- **Phase 1 (`create_hold`):** Insert a `PENDING` entry. For a user wallet (`LIABILITY`), a pending withdrawal creates a `PENDING DEBIT`.
  - **Available Balance** = $\text{PostedBalance} - \text{PendingOutgoing}$ (for `LIABILITY`: `(PostedCredits - PostedDebits) - PendingDebits`).
  - Incoming `PENDING CREDIT` does **not** increase `Available Balance` until committed (prevents spending unsettled deposits!).
- **Phase 2A (`commit_hold`):** Void/consume the pending hold and atomically record a `POSTED` `JournalEntry` for `captured_amount <= hold_amount` (releasing any unused excess).
- **Phase 2B (`void_hold`):** Mark hold `VOIDED` (via a compensating hold-release record, preserving immutability) $\rightarrow$ immediately restores `Available Balance`.

---

## 6. Deep Dive #2: Balance Snapshots, Checkpoints & Distributed Sharding (24–31 min)

### 1. Checkpointing Append-Only Balances
If an account has `10,000,000` postings, `SELECT SUM(...)` on every write or read is impossible. We combine two mechanisms:
1. **Materialized Current Balance Row (Write-Path Fast Path):**
   - An `account_balances` table holds `(account_id, last_seq_no, posted_debits, posted_credits, pending_debits, pending_credits)` updated **inside the same ACID transaction** as the posting insert.
   - Wait—doesn't updating `account_balances` violate immutability? **No!** `postings` is the immutable source of truth; `account_balances` is merely a **derived materialized view / latest checkpoint** that can be deterministically rebuilt from `postings` at any moment!
2. **Periodic Immutable Checkpoints (Historical Point-in-Time Fast Path):**
   - Every $K$ postings (e.g., $K = 1{,}000$) or at daily UTC midnight (end-of-day close), write an immutable snapshot row to `account_balance_checkpoints(account_id, as_of_seq_no, ...)`.
   - To query historical balance at `as_of_seq = 250,432`:
     ```sql
     -- 1. Fetch nearest checkpoint <= 250,432 (e.g. seq 250,000) -> O(1) B-tree seek
     -- 2. Sum only delta postings: WHERE account_id = :id AND account_seq_no > 250000 AND account_seq_no <= 250432
     ```
   - Bounded scan of **at most $K$ rows** (`< 1 ms`) for *any* historical point in time!

### 2. Scaling Beyond One Database Node: Sharding Strategies
When `30,000 postings/sec` exceeds a single PostgreSQL primary:

| Architecture | How Cross-Shard Entries Work | Throughput & Latency | Trade-Off |
| :--- | :--- | :--- | :--- |
| **A. Distributed SQL (Spanner / CockroachDB)** | Global TrueTime / Raft + 2PC across shard leaders automatically. | High horizontal scale; `15–40 ms` cross-region, `5–15 ms` regional. | Operational complexity / cost; cross-node 2PC still sensitive to hot rows. |
| **B. Account-Sharded Postgres + Saga/2PC** | Shard by `account_id`. Cross-shard `JournalEntry` uses an internal **Clearing / Suspense Account** or 2PC coordinator. | Very high throughput; `~10 ms` same-shard. | Requires Saga/2PC recovery for partial cross-shard crashes; temporary in-flight suspense balance. |
| **C. Single-Thread Deterministic Partition Engine (TigerBeetle / LMAX style)** | Group accounts into deterministic partitions, batch `1,000` entries into Raft consensus, execute sequentially in RAM with zero locks. | **100K–1M+ TPS**, `< 5 ms` p99! | Custom storage engine or specialized deployment; cross-partition transfers still need 2PC/clearing legs. |

> **Recommendation to State in Interview:**
> *"Start on a single partitioned PostgreSQL / Spanner-compatible cluster up to ~10K TPS. When scaling beyond that, shard by `account_id` (co-locating a user's multi-currency/sub-accounts on the same shard via shard key `tenant_id` or `user_id`) and use an **Orchestrated 2-Phase Pending Transfer** (or clearing account) for cross-shard movements so no partial posting is ever visible."*

---

## 7. Deep Dive #3: Hot-Account Sub-Ledger Partitioning (31–36 min)

### The Problem
Every checkout transaction credits `acct_platform_fee` or `acct_clearing_escrow`. Even with deterministic lock ordering (`sorted(account_ids)`), **every single transaction** must lock `acct_platform_fee`! That serializes the entire global payments pipeline onto **one mutex/row lock**.

### The Solution: Sub-Ledger Sharding (Fan-Out Write, Fan-In Read)
1. **Partition Creation:** Configure `acct_platform_fee` as a logical **Control/Parent Account** backed by $N$ physical sub-ledger shard accounts: `acct_platform_fee#00` ... `acct_platform_fee#31`.
2. **Write-Time Routing (`HotAccountRouter`):**
   - For **Credit-Only / Unconstrained Revenue or Escrow Accounts** (where overdraft check is not needed, or each shard maintains positive balance): route writes across shards using `hash(entry_id) % N`, `thread_id % N`, or round-robin.
   - What if a hot account **is debited** (e.g., a mega-merchant payout account with overdraft protection)?
     - **Option 1 (Power-of-Two Choices / Balance-Aware Routing):** Credits go randomly to `#0..#N-1`; small debits pick a shard with sufficient funds; large payouts **split into multiple debit legs** across shards or trigger a **pre-payout consolidation sweep**.
     - **Option 2 (Periodic Micro-Sweep):** Incoming credits hit shards `#0..#N-1` lock-free; an async worker sweeps balances every $T$ seconds (`Debit shard#i, Credit master_payout_account`) in batch entries so the payout account only sees 1 entry/sec instead of 10,000/sec!
3. **Read-Time Aggregation:**
   - `GET /accounts/acct_platform_fee/balance` sums the latest checkpoints/balances across all $N$ shards (`SUM` over 32 rows takes `< 0.5 ms` and is easily cached/read-replicated).
4. **Trial Balance Integrity:**
   - Because each sub-ledger shard *is* a real double-entry `Account` and sweeps are real balanced `JournalEntry` postings, **$\sum \text{Debits} = \sum \text{Credits}$ holds at every microsecond**, even mid-sweep!

```mermaid
sequenceDiagram
    participant Checkout1 as Checkout Thread 1
    participant Checkout2 as Checkout Thread 2
    participant Router as HotAccountRouter
    participant ShardA as fee#03 (Shard 3)
    participant ShardB as fee#19 (Shard 19)
    participant Sweeper as Async Sweep Worker
    participant Master as fee_consolidated

    par Concurrent Payments (Zero Lock Contention!)
        Checkout1->>Router: Credit fee $3.00 (entry_1)
        Router->>ShardA: Post Credit $3.00 to fee#03
    and
        Checkout2->>Router: Credit fee $4.50 (entry_2)
        Router->>ShardB: Post Credit $4.50 to fee#19
    end

    Note over Sweeper: Every 60s (or threshold)
    Sweeper->>ShardA: Debit fee#03 $3.00
    Sweeper->>ShardB: Debit fee#19 $4.50
    Sweeper->>Master: Credit fee_consolidated $7.50 (Balanced!)
```

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class AccountType {
        <<enumeration>>
        ASSET
        LIABILITY
        EQUITY
        REVENUE
        EXPENSE
        +is_debit_normal() bool
    }
    class LedgerAccount {
        +str account_id
        +AccountType account_type
        +str currency
        +bool allow_overdraft
        +int shard_count
        +str parent_account_id
    }
    class PostingLeg {
        +str account_id
        +Direction direction
        +int amount_minor
        +str currency
    }
    class JournalEntry {
        +str entry_id
        +str idempotency_key
        +EntryType entry_type
        +EntryStatus status
        +List~Posting~ postings
        +str reverses_entry_id
    }
    class BalanceCheckpoint {
        +str account_id
        +int as_of_seq_no
        +int posted_debits
        +int posted_credits
        +int pending_debits
        +int pending_credits
    }
    class HotAccountRouter {
        +route_account(account_id, entry_id, shard_count) str
    }
    class LedgerEngine {
        -Dict accounts
        -Dict account_locks
        -List entries
        -Dict checkpoints
        -IdempotencyStore idem_store
        -HotAccountRouter router
        +create_account(...)
        +post_entry(idempotency_key, legs, ...) JournalEntry
        +create_hold(...) JournalEntry
        +commit_hold(hold_id, capture_amount) JournalEntry
        +void_hold(hold_id) JournalEntry
        +reverse_entry(entry_id, idempotency_key) JournalEntry
        +get_balance(account_id, as_of_seq) BalanceSnapshot
        +verify_trial_balance() Dict
    }

    LedgerEngine --> LedgerAccount
    LedgerEngine --> JournalEntry
    LedgerEngine --> BalanceCheckpoint
    LedgerEngine --> HotAccountRouter
    JournalEntry --> PostingLeg
```

### Key LLD Patterns & Why They Impress Interviewers
1. **Strict Integer Minor-Unit Value Object / Validation:** Reject floats/non-positive amounts at the boundary; validate per-currency `sum(debits) == sum(credits)` before acquiring any lock.
2. **Deadlock-Free Deterministic Lock Ordering:** Always acquire per-account `threading.RLock`s in sorted `account_id` order (`sorted(set(routed_account_ids))`), guaranteeing a cycle-free wait-for graph even under arbitrary multi-party transfers (`A -> B` concurrently with `B -> A`).
3. **Checkpoint + Delta Balance Computation:** Store immutable checkpoints every $K$ postings (`checkpoint_interval`), and compute any `as_of_seq` balance in $O(K)$ bounded time without scanning full history.
4. **Hot-Account Sub-Ledger Strategy (`HotAccountRouter` + `consolidate_hot_account`):** Route writes lock-free across $N$ physical shards, aggregate parent balance transparently on read, and support balanced sweep consolidation entries.
5. **Idempotency with Payload Digest Verification:** Store `(idempotency_key -> (payload_hash, entry_id))` so exact retries return the cached `JournalEntry` while altered retries raise `IdempotencyConflictError`.

*(See runnable reference implementation in [financial_ledger_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/financial_ledger_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **Continuous Trial Balance Auditor:** Run an hourly/daily invariant verifier on read replicas confirming $\sum \text{Debits} = \sum \text{Credits}$ per currency and checking `account_balances == SUM(postings)` for sampled accounts. Page immediately (`P0`) on any single-cent drift.
- **Database Protection:** Revoke `UPDATE`/`DELETE` permissions on `journal_entries` & `postings` at the PostgreSQL role level + add `BEFORE UPDATE OR DELETE` defensive triggers.
- **Close Periods / Accounting Cutoff:** Support soft/hard accounting period locks (`closed_before_effective_at`) so backdated adjustments cannot silently alter an already-filed monthly/quarterly financial close; force adjustments into the current open period.

### Top 10 Rapid-Fire Interview Follow-ups
1. **How do you handle multi-currency conversions (e.g., user pays USD, merchant receives EUR)?**
   - A single journal entry **must balance per currency**! Use an **FX Bridge / Currency Trading Account** pair (`fx_clearing_USD` and `fx_clearing_EUR`): Debit User `\$100 USD`, Credit `fx_clearing_USD \$100 USD`; Debit `fx_clearing_EUR €92 EUR`, Credit Merchant `€92 EUR`. Both currencies balance independently, and FX P&L is tracked cleanly on the FX clearing accounts.
2. **How do you prevent deadlocks when `A -> B` and `B -> A` run concurrently?**
   - Canonical lock ordering: sort all participating `account_id`s lexicographically before acquiring `FOR UPDATE` row locks (or use single-threaded partition queues / optimistic concurrency).
3. **Why not store `float` or `DECIMAL(18,2)`? Why integer minor units?**
   - IEEE-754 `float` cannot represent `0.1 + 0.2 == 0.3` accurately, causing penny drift. Integer minor units (`int64` cents/paise/satoshis) are exact, fast in CPU registers, and avoid scale-rounding bugs; store `currency` metadata (`USD -> 2`, `JPY -> 0`, `BHD -> 3`, `BTC -> 8`) for display.
4. **What if an external PSP callback arrives after a `PENDING` hold expired?**
   - Do not fail silently or blindly overdraft. Commit if available balance covers it; otherwise post to an **Unfunded/Recovery Receivable (`ASSET`)** or **Overdraft Suspense** account and flag for collections/reconciliation.
5. **How do you handle `idempotency_key` table growth over years?**
   - Partition `idempotency_keys` by date and TTL/archive keys older than the business retry window (e.g., 30–90 days), while keeping `journal_entries` forever.
6. **What happens if a hot account needs strict non-negative balance enforcement (can't just split blindly)?**
   - Route incoming **credits** across shards `#0..#N-1`. For **debits**, either route to a shard with sufficient balance (via shard metadata/round-robin retry) or run a fast periodic sweep into a single payout account, or split a large debit across multiple shards in one balanced `JournalEntry`.
7. **How do you implement "point-in-time" balance queries for regulatory audits?**
   - Distinguish `effective_at` (economic/accounting time) vs `created_at` (immutable system booking time), and anchor queries to `account_seq_no` + nearest `BalanceCheckpoint` so replays are 100% deterministic.
8. **PostgreSQL vs. TigerBeetle vs. Spanner—when do you pick each?**
   - **PostgreSQL:** Best default up to ~5K–15K TPS with strict triggers, partitioned tables, and rich SQL reporting. **Spanner/CockroachDB:** Multi-region active-active strong consistency. **TigerBeetle:** Ultra-high-throughput (`100K–1M TPS`) deterministic financial state machine when single-DB row locks bottleneck.
9. **How do you guarantee Kafka events aren't lost after DB commit (Dual-Write Problem)?**
   - **Transactional Outbox Pattern:** Insert the outbox event inside the *same* ACID DB transaction as `journal_entries` and `postings`; a CDC connector (Debezium) or poller relays it to Kafka with at-least-once delivery.
10. **What if two threads try to reverse the exact same `entry_id` at the same time?**
    - Enforce a `UNIQUE` constraint on `reverses_entry_id` (for full reversals) or lock the original entry row / target accounts before checking if it is already reversed—only one succeeds, the second receives an idempotent response or `AlreadyReversedError`.

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: we designed an **append-only, double-entry financial ledger** using **integer minor units** where every `JournalEntry` balances per currency ($\sum \text{Debits} = \sum \text{Credits}$) and mutations are strictly immutable—reversals and adjustments create new linked entries. Writes pass an **idempotency digest gate**, route hot accounts across **sub-ledger shards** (`acct#0..#N-1`) to eliminate row-lock contention, acquire locks in **sorted `account_id` order** to prevent deadlocks, and commit postings alongside a **transactional outbox**. Reads and balance checks achieve `< 1 ms` latency via **incremental `BalanceCheckpoints`** + bounded tail scans, while a continuous **Trial Balance Auditor** guarantees zero-penny drift."*
