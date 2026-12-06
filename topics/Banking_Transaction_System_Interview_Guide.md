# Banking Transaction System — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Core Banking Transaction System** (Temenos / Thought Machine / Chase Core Ledger style) end-to-end—covering **ACID Double-Entry General Ledger**, **Serializable Snapshot Isolation (SSI)**, **Overdraft, Lien & Freeze Guards**, **Cryptographic Audit Logs**, **RBAC / mTLS / PCI-DSS Security**, **Inter-Bank Clearing (ACH/FedNow/SWIFT)**, **Hot GL Account Aggregation**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Core Deposit/Withdrawal/Transfer, Overdraft & Lien/Freeze enforcement, Inter-Bank Clearing (`PENDING -> SETTLED/RETURNED`), Tamper-Evident Audit Log, EOD Trial Balance. **NFR:** Strict `SERIALIZABLE` / ACID correctness, `RPO = 0`, `99.999%` durability, PCI-DSS + SOX/SOC2 compliance, `10K–30K TPS`. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `50M` accounts, `5K` avg / `25K` peak TPS, double-entry postings (`~500 B/posting` $\rightarrow$ `~450 GB/day`), 7–10 yr immutable WORM audit storage, hot GL lock math (`25K TPS` vs `1K TPS/row`). |
| **09–13 min** | **3. Core Contracts, APIs & Data Model** | Authenticated gRPC/REST APIs (mTLS + RBAC + tokenized PAN); SQL schema (`gl_accounts`, `customer_accounts`, `liens`, `journal_entries`, `postings`, `audit_hash_chain`, `clearing_instructions`). |
| **13–17 min** | **4. High-Level Design (HLD)** | Draw Core Banking topology: `Channels / Payment Rails -> mTLS API Gateway + RBAC -> Core Posting Engine (SSI / Lock Manager) -> Sharded Core DB (Sync Multi-AZ) + WORM Audit Log + Clearing Gateway (ACH/FedNow/SWIFT)`. |
| **17–24 min** | **5. Deep Dive #1: ACID, SSI & Account Guards** | Why **SSI (Serializable Snapshot Isolation)** prevents write skew on daily limits & linked overdrafts; exact `spendable = balance - lien + overdraft_limit` math; `ACTIVE` vs `DEBIT_FROZEN` vs `FROZEN` vs `CLOSED`. |
| **24–31 min** | **6. Deep Dive #2: Security, Audit Log & Clearing** | **Cryptographic Hash-Chained Audit Log** (SHA-256 + HMAC/Merkle root in WORM storage); **RBAC + mTLS + PCI-DSS** (PAN vault tokenization, zero CVV storage); **Inter-Bank Clearing** via Nostro/Vostro & Suspense GLs. |
| **31–36 min** | **7. Deep Dive #3: Hot GL Account Aggregation** | Why central GLs (`FEE_INCOME`, `CLEARING_SUSPENSE`, `INTEREST_PAYABLE`) melt under core posting locks; **Sub-GL Partitioning (`GL#0..K-1`)** + **Micro-Batch / EOD Rollup** preserving Trial Balance parity. |
| **36–42 min** | **8. LLD (Low-Level Design)** | Class diagram + patterns: `CoreBankingEngine`, `SsiTransactionManager`, `AccountGuard`, `CryptographicAuditLog`, `AccessController` (RBAC + PCI Masking), `HotGlAggregator`, `InterBankClearingService`. |
| **42–45 min** | **9. Reliability, Ops & Rapid-Fire Q&A** | EOD Trial Balance (`Assets == Liabilities + Equity`), DR/zero-RPO failover, regulatory retention, rapid-fire follow-ups. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Core Double-Entry Accounting:** Every deposit, withdrawal, internal transfer, fee, and interest posting writes a balanced **Journal Entry** (`SUM(debits) == SUM(credits)`) across customer sub-ledgers and bank General Ledger (GL) accounts.
2. **Account State, Lien & Overdraft Guards:**
   - Enforce **account freezes** (`ACTIVE`, `DEBIT_FROZEN`—allows incoming salary/credits but blocks debits, `FROZEN`—blocks all, `CLOSED`).
   - Enforce **legal/regulatory liens** (court garnishment / tax hold locking e.g. `\$500` of balance) and **overdraft limits** (`spendable = balance - lien + overdraft_limit`).
   - Enforce **daily aggregate withdrawal velocity limits** across transactions.
3. **Inter-Bank Clearing & Settlement:** Support asynchronous external rails (ACH, FedNow/RTP, SWIFT) using Clearing Suspense & Nostro/Vostro GL accounts (`CLEARING_PENDING -> SETTLED` or `RETURNED` bounce reversal).
4. **Tamper-Evident Audit & Compliance:** Cryptographically hash-chained audit trail recording *who* (RBAC actor + mTLS cert), *what* (tokenized, PCI-masked metadata), and *when* every mutation occurred.

### Non-Functional Requirements (NFR)
1. **ACID & Serializable Isolation:** Zero dirty reads, lost updates, or write-skew anomalies; **`RPO = 0`** (synchronous Raft/Paxos or sync standby commit before returning `200 OK`).
2. **Security & Compliance (PCI-DSS / SOX / GDPR):** Zero-trust service-to-service **mTLS**, strict **RBAC** (least privilege + maker-checker for admin overrides), and **PCI-DSS** (never store raw CVV; tokenize PAN in a dedicated CDE Vault).
3. **High Throughput & Low Latency:** `5K` avg / `25K` peak TPS, `< 50–100 ms` p99 internal posting latency—even when thousands of transactions simultaneously credit a central Bank Fee GL!
4. **Immutable Auditability:** Append-only ledger & WORM (Write-Once-Read-Many) audit log; End-of-Day (EOD) **Trial Balance** must match to the exact cent.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design the Core Banking Transaction Engine: ACID double-entry accounting, SSI isolation to prevent write skew on overdraft/daily limits, lien/freeze enforcement, hash-chained audit logs, RBAC/mTLS/PCI-DSS boundaries, inter-bank clearing suspense workflows, and hot GL aggregation. Does that cover the core banking depth you're looking for?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Throughput & Operations
- **Accounts:** `50M` retail & commercial accounts + `5,000` internal General Ledger (GL) accounts.
- **Transaction Rate:** `5,000` avg TPS, **`25,000` peak TPS** (payroll Fridays, market open).
- **GL Amplification:** Every customer transfer/fee touches `1–2` customer accounts and `1–2` central GL accounts (e.g., `GL_FEE_INCOME`, `GL_ACH_SUSPENSE`). Without sharding, a single GL row would face **`25,000` lock acquisitions/sec** (guaranteed collapse!).

### Storage & Audit Sizing
- Per banking transaction:
  - `1` `journal_entries` row (`~150 B`) + `2–4` `postings` rows (`~400 B`)
  - `1` `audit_log` hash-chain entry (`~350 B`)
  - Total $\approx$ **`900 B` raw** (`~1.2 KB` with B-tree indexes).
- Daily ledger growth at `5,000` avg TPS:
  $$5{,}000 \times 86{,}400 = 432\text{M tx/day} \times 1.2\text{ KB} \approx \mathbf{518\text{ GB/day}}$$
- **7-Year Regulatory Retention:** `~190 TB/year` $\rightarrow$ `~1.3 PB` over 7 years (hot NVMe for last 90 days $\approx 46\text{ TB}$, older partitions archived to immutable S3 Object Lock / WORM compliance vault).

---

## 3. Core Contracts, APIs & Data Model (09–13 min)

### Core Banking Posting & Clearing APIs
```text
// All requests require mTLS Client Cert + JWT/RBAC Role + Idempotency-Key
POST /v1/core/postings
  Headers: X-Client-Cert-CN: payment-orchestrator, Authorization: Bearer <rbac_jwt>, Idempotency-Key: <uuid>
  Body: {
    "tx_type": "INTERNAL_TRANSFER",
    "entries": [
      { "account_id": "chk_1001", "direction": "DEBIT",  "amount_minor": 25000 },
      { "account_id": "chk_2002", "direction": "CREDIT", "amount_minor": 24900 },
      { "account_id": "GL_FEE_INCOME", "direction": "CREDIT", "amount_minor": 100 }
    ],
    "card_token": "tok_visa_9f8a2b"   // NEVER raw PAN or CVV!
  }
  -> 201 Created { "journal_id": "jrn_881", "audit_seq": 994120, "audit_hash": "a3f9..." }

POST /v1/core/accounts/{id}/liens
  Role Required: COMPLIANCE_OFFICER (Maker-Checker approved)
  Body: { "lien_amount_minor": 50000, "reason": "COURT_GARNISHMENT_992" }

POST /v1/clearing/outbound
  Role Required: SETTLEMENT_ENGINE
  Body: { "account_id": "chk_1001", "routing": "021000021", "amount_minor": 100000, "rail": "ACH" }
  -> 202 Accepted { "clearing_id": "clr_501", "status": "CLEARING_PENDING" }
```

### Core Relational Schema
```sql
CREATE TABLE accounts (
    account_id            VARCHAR(64) PRIMARY KEY,
    account_class         VARCHAR(16) NOT NULL,  -- ASSET | LIABILITY | EQUITY | REVENUE | EXPENSE | CUSTOMER
    currency              CHAR(3) NOT NULL,
    balance_minor         BIGINT NOT NULL DEFAULT 0,
    lien_minor            BIGINT NOT NULL DEFAULT 0 CHECK (lien_minor >= 0),
    overdraft_limit_minor BIGINT NOT NULL DEFAULT 0 CHECK (overdraft_limit_minor >= 0),
    daily_debit_used      BIGINT NOT NULL DEFAULT 0,
    daily_debit_limit     BIGINT NOT NULL DEFAULT 500000,
    status                VARCHAR(16) NOT NULL DEFAULT 'ACTIVE', -- ACTIVE | DEBIT_FROZEN | FROZEN | CLOSED
    version               BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT chk_spendable CHECK (
        account_class != 'CUSTOMER' OR (balance_minor - lien_minor + overdraft_limit_minor) >= 0
    )
);

CREATE TABLE journal_entries (
    journal_id      VARCHAR(64) PRIMARY KEY,
    idempotency_key VARCHAR(128) UNIQUE NOT NULL,
    tx_type         VARCHAR(32) NOT NULL,
    actor_id        VARCHAR(64) NOT NULL,
    actor_role      VARCHAR(32) NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE postings (
    posting_id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    journal_id      VARCHAR(64) NOT NULL REFERENCES journal_entries(journal_id),
    account_id      VARCHAR(64) NOT NULL REFERENCES accounts(account_id),
    direction       SMALLINT NOT NULL CHECK (direction IN (-1, 1)),
    amount_minor    BIGINT NOT NULL CHECK (amount_minor > 0),
    balance_after   BIGINT NOT NULL
);

CREATE TABLE audit_chain (
    seq_num         BIGINT PRIMARY KEY,
    journal_id      VARCHAR(64) NOT NULL,
    prev_hash       CHAR(64) NOT NULL,
    entry_hash      CHAR(64) NOT NULL,
    hmac_sig        CHAR(64) NOT NULL,
    masked_metadata JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    Channels(["Mobile / Branch Teller / Card Network"]) -->|"TLS 1.3 + Tokenized PAN"| PCIVault["PCI-DSS CDE Token Vault\n(Isolates Raw PAN / Never Logs CVV)"]
    PCIVault -->|"mTLS + RBAC JWT"| EdgeGW["Internal Banking Gateway\n(mTLS Cert Verify + Policy Check)"]

    EdgeGW --> CoreSvc["Core Banking Posting Engine\n(RBAC + Account Guards + SSI Coordinator)"]

    subgraph CoreStorage ["ACID Core Ledger Cluster (Sync Multi-AZ Raft / Postgres SSI)"]
        CoreSvc -->|"SSI / Ordered Locks"| AcctDB[("Customer Accounts +\nSharded GL Sub-Accounts")]
        CoreSvc -->|"Same ACID Commit"| JournalDB[("Immutable Journal +\nPostings + Audit Chain")]
    end

    CoreSvc -->|"Outbox Event"| ClearingGW["Inter-Bank Clearing Gateway\n(ACH / FedNow / SWIFT ISO-20022)"]
    ClearingGW <-->|"Settlement & Return Files"| ExtBanks(["Federal Reserve / Partner Banks"])

    GLRollup["Hot GL Aggregator\n(Periodic & EOD Rollup)"] --> AcctDB
    JournalDB -.->|"Immutable Stream"| WORM[("WORM Compliance Archive\nS3 Object Lock / 7-Yr")]
```

### End-to-End Request Lifecycle
1. **PCI Isolation & mTLS Edge:** Any card PAN enters the isolated **PCI Cardholder Data Environment (CDE)** first and is swapped for an opaque `tok_...` token before reaching the Core Banking Engine. Services communicate exclusively via **mTLS** with SPIFFE/X.509 identity verification.
2. **RBAC & Policy Enforcement:** Core Engine checks caller role (e.g., `TELLER` can post deposits/withdrawals up to branch limit; `COMPLIANCE_OFFICER` can place/lift liens; `AUDITOR` has read-only access).
3. **Guards & SSI Execution:** Engine validates `status`, `lien_minor`, `overdraft_limit_minor`, and `daily_debit_limit`, routes any central GL posting to a **sub-GL shard** (`GL_FEE#0..N-1`), and commits the double-entry journal + account updates + **cryptographic audit hash entry** atomically.
4. **Clearing & Reconciliation:** Outbound inter-bank transfers park funds in `GL_CLEARING_SUSPENSE` (`CLEARING_PENDING`), settling upon FedNow/ACH confirmation or reversing cleanly on `RETURNED`.

---

## 5. Deep Dive #1: Serializable (SSI) Isolation & Account Guards (17–24 min)

### 5.1 Why Snapshot Isolation Alone Fails (The Write-Skew Banking Bug)
Consider a customer with **two linked accounts** (`Checking = \$600`, `Savings = \$600`) and a bank rule: *"Combined balance must stay $\ge \$1{,}000$ (or total daily withdrawal across all accounts $\le \$1{,}000$)."*
- Under **Snapshot Isolation (`REPEATABLE READ`)**:
  - Tx A reads `Checking (\$600) + Savings (\$600) = \$1,200`, withdraws `\$400` from `Checking`.
  - Tx B reads the *same snapshot* `(\$1,200)`, withdraws `\$400` from `Savings`.
  - Because Tx A only writes `Checking` and Tx B only writes `Savings` (disjoint write sets!), Snapshot Isolation lets **both commit** $\rightarrow$ combined balance drops to **`\$400`** (or daily limit breached by `2x`)!
- **How Serializable Snapshot Isolation (SSI) Fixes It:**
  - SSI tracks **SIREAD predicate/read-set locks** alongside snapshots.
  - Tx A read `Savings` (which Tx B wrote) $\rightarrow$ `rw-antidependency` $A \xrightarrow{rw} B$.
  - Tx B read `Checking` (which Tx A wrote) $\rightarrow$ `rw-antidependency` $B \xrightarrow{rw} A$.
  - Detecting this **dangerous rw-cycle**, SSI **aborts Tx B** with `40001 SerializationFailure`; Tx B retries on the fresh snapshot and sees the updated balance, enforcing the invariant!

### 5.2 Overdraft, Lien & Freeze Guard Formula
Every debit (`amount_minor > 0`) must pass three deterministic guards inside the transaction:
1. **Freeze Check:**
   - `FROZEN` or `CLOSED` $\rightarrow$ reject **all** postings (credits & debits).
   - `DEBIT_FROZEN` $\rightarrow$ allow **credits** (salary, refunds), reject **debits**!
2. **Spendable Balance Guard (Overdraft + Lien):**
   $$\text{spendable\_minor} = \text{balance\_minor} - \text{lien\_minor} + \text{overdraft\_limit\_minor}$$
   - Reject if `amount_minor > spendable_minor`.
   - Note: `balance_minor` *can* legally go negative down to `-overdraft_limit_minor` (when `lien_minor == 0`), unlike a prepaid digital wallet!
3. **Daily Velocity Guard:**
   - `daily_debit_used + amount_minor <= daily_debit_limit`.

---

## 6. Deep Dive #2: Cryptographic Audit Log, Security & Inter-Bank Clearing (24–31 min)

### 6.1 Tamper-Evident Cryptographic Audit Log
Regulatory audits (SOX, PCI-DSS, central bank examiners) require proving nobody—not even a rogue DBA—altered or deleted historical transactions:
- Maintain a monotonic `seq_num` and compute a **SHA-256 hash chain + HMAC**:
  $$\text{entry\_hash}_n = \text{SHA256}(\text{entry\_hash}_{n-1} \parallel \text{seq}_n \parallel \text{journal\_id}_n \parallel \text{actor}_n \parallel \text{canonical\_postings}_n \parallel \text{ts}_n)$$
  $$\text{hmac}_n = \text{HMAC-SHA256}(K_{\text{HSM}}, \text{entry\_hash}_n)$$
- Periodically anchor every `1,000` entries' **Merkle Root** to external immutable WORM storage (S3 Object Lock / HSM-signed notarization).
- Any `UPDATE` or `DELETE` of even 1 byte breaks `verify_chain()` immediately!

### 6.2 RBAC, mTLS & PCI-DSS Security Boundaries
| Control | Implementation in Core Banking |
| :--- | :--- |
| **mTLS (Zero-Trust Network)** | Every internal microservice presents an X.509 SPIFFE cert (`spiffe://bank.internal/svc/settlement`); Core rejects unauthenticated or mismatched CN/SAN callers. |
| **RBAC (Least Privilege)** | `CUSTOMER` (own transfers), `TELLER` (branch cash ops), `SETTLEMENT_ENGINE` (inter-bank clearing), `COMPLIANCE_OFFICER` (liens/freezes), `AUDITOR` (read-only audit verify). |
| **PCI-DSS Scope Reduction** | Raw PANs (`16`-digit card numbers) **never** enter Core Banking DB or logs; CDE Vault issues `tok_...`, and logs store only masked last-4 (`****-****-****-4242`). CVV is **never stored** post-auth. |

### 6.3 Inter-Bank Clearing Lifecycle (ACH / FedNow / SWIFT)
```mermaid
stateDiagram-v2
    [*] --> CLEARING_PENDING: "Debit Customer -> Credit GL_CLEARING_SUSPENSE"
    CLEARING_PENDING --> SETTLED: "Settlement Ack / FedNow ISO-20022\nDebit GL_CLEARING_SUSPENSE -> Credit GL_NOSTRO"
    CLEARING_PENDING --> RETURNED: "ACH Return (R01/R03)\nDebit GL_CLEARING_SUSPENSE -> Credit Customer"
    SETTLED --> [*]
    RETURNED --> [*]
```

- **Why a Suspense GL?** You must **never** credit an external bank directly inside your core customer commit because external rails settle asynchronously (seconds in FedNow, hours/days in ACH). Moving funds to `GL_CLEARING_SUSPENSE` keeps the core ledger balanced at every instant!

---

## 7. Deep Dive #3: Hot GL Account Aggregation (31–36 min)

### 7.1 The Central GL Bottleneck
Every customer wire fee (`\$1.00`), card interchange, or ACH clearing hits central General Ledger accounts (`GL_FEE_INCOME`, `GL_CLEARING_SUSPENSE`, `GL_CENTRAL_CASH`).
- At `25,000 TPS`, all transactions serialize on **one GL row lock**—collapsing core throughput!

### 7.2 Sub-GL Partitioning + Micro-Batch / EOD Rollup
1. **Write-Time Sharding:** Split each hot GL into `K = 32` or `64` sub-accounts (`GL_FEE_INCOME#0..K-1`). Each posting hashes `(journal_id % K)` (or pins to local DB shard / worker thread ID) so contention drops **$K\times$**.
2. **Read / Reporting Aggregation:** Real-time CFO/treasury dashboards query `SUM(balance_minor)` across the `K` sub-GLs (fast `64`-row index scan!).
3. **Periodic / EOD Master Rollup:** Every 5 minutes (or at End-of-Day cutover), an aggregator sweeps `GL_FEE_INCOME#0..K-1` into `GL_FEE_INCOME#MASTER` via balanced internal journal entries—keeping **100% Trial Balance parity** (`SUM(Assets) == SUM(Liabilities + Equity)`).

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class CoreBankingEngine {
        -SsiTransactionManager txManager
        -AccessController rbac
        -AccountGuard guard
        -HotGlAggregator glAggregator
        -CryptographicAuditLog auditLog
        -InterBankClearingService clearing
        +postJournal(AuthContext, PostRequest) JournalReceipt
        +placeLien(AuthContext, accountId, amount) void
        +setAccountStatus(AuthContext, accountId, status) void
        +initiateOutboundClearing(AuthContext, accountId, amount, rail) ClearingTx
        +settleClearing(AuthContext, clearingId) void
        +returnClearing(AuthContext, clearingId, reason) void
        +verifyTrialBalanceAndAudit() bool
    }
    class SsiTransactionManager {
        +runSerializable(readAccounts, writeAccounts, fn) Result
    }
    class AccountGuard {
        +validateDebit(Account, amountMinor) void
        +validateCredit(Account) void
    }
    class CryptographicAuditLog {
        -String hmacSecret
        -List~AuditEntry~ chain
        +append(journalId, actor, postings, metadata) AuditEntry
        +verifyChain() bool
    }
    class AccessController {
        +authorize(AuthContext, Permission) void
        +maskPciMetadata(Map) Map
    }
    class HotGlAggregator {
        +registerHotGl(glId, shards) void
        +resolveShard(glId, seed) String
        +rollupToMaster(glId) int
    }

    CoreBankingEngine --> SsiTransactionManager
    CoreBankingEngine --> AccessController
    CoreBankingEngine --> AccountGuard
    CoreBankingEngine --> CryptographicAuditLog
    CoreBankingEngine --> HotGlAggregator
```

### Key LLD Patterns to Highlight
1. **Optimistic SSI Engine (`SsiTransactionManager`):** Implements snapshot reads + **read-set version tracking** + write-set validation, detecting classic **write-skew** (`A` reads `X` & writes `Y`, `B` reads `Y` & writes `X`) and retrying cleanly on `SerializationConflictError`!
2. **Guard / Specification Pattern (`AccountGuard`):** Centralizes `ACTIVE / DEBIT_FROZEN / FROZEN / CLOSED`, `lien_minor`, `overdraft_limit_minor`, and `daily_debit_limit` checks in one auditable place.
3. **Tamper-Evident Chain (`CryptographicAuditLog`):** SHA-256 chaining + HMAC-SHA256 signing + PCI-DSS PAN masking (`mask_pan`), with `verify_chain()` detecting even single-field tampering.
4. **RBAC + mTLS Policy Decorator (`AccessController`):** Enforces both valid mTLS peer certificate identity and role permissions before any ledger mutation executes.
5. **Hot GL Aggregator (`HotGlAggregator`):** Shards hot GL accounts across `K` partitions and rolls them up into `#master` with zero balance drift.

*(See runnable reference implementation in [banking_transaction_system_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/banking_transaction_system_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **End-of-Day (EOD) Cutover & Trial Balance:** At 00:00 UTC (or business-date cutover), reset `daily_debit_used`, roll up hot GL shards, and assert **Global Trial Balance** (`SUM(all postings) == 0`) + **Audit Chain Integrity** (`verify_chain() == True`).
- **Zero-RPO Failover:** Core DB runs synchronous quorum replication (Raft/Paxos across 3 AZs); a posting never returns `201 Created` until committed by a majority quorum.
- **Disaster Recovery & Regulatory Drills:** Daily automated restore + hash-chain verification drills in an isolated compliance environment.

### Top 8 Rapid-Fire Interview Follow-ups
1. **Why use `SERIALIZABLE` (SSI) instead of `SELECT FOR UPDATE` everywhere?**
   - If an invariant spans a *range* or *multiple linked accounts* (e.g., `SUM(checking + savings) >= \$1,000` or daily velocity across accounts), `SELECT FOR UPDATE` only locks rows you explicitly name—new rows or unvisited sibling accounts can cause write skew. SSI automatically protects the entire read set without coarse table locks.
2. **How do you handle high abort rates under SSI on hot GL accounts?**
   - Combine **SSI** for customer accounts with **Hot GL Sharding (`GL_FEE#0..31`)** so transactions touch *disjoint* GL sub-rows and never trigger SSI read-write conflicts on central GLs!
3. **What is the difference between a `Hold` (Digital Wallet) and a `Lien` (Core Banking)?**
   - A payment authorization hold is merchant-initiated and short-lived (minutes/days) for pending checkout capture; a **Lien** is bank/court/tax-initiated (e.g., garnishment or collateral pledge), persists indefinitely until lifted by `COMPLIANCE_OFFICER`, and reduces `spendable` balance without moving money out of the customer's legal balance.
4. **Why does `DEBIT_FROZEN` allow credits while `FROZEN` blocks both?**
   - During KYC refresh or suspected outgoing fraud, banks often freeze **outgoing** debits (`DEBIT_FROZEN`) while still allowing incoming direct deposits (payroll/refunds) so customers aren't harmed by bounced paychecks.
5. **How do you keep PCI-DSS audit scope out of the Core Banking Ledger?**
   - Terminate card inputs inside a small **CDE Tokenization Vault**; pass only opaque `card_token` (`tok_...`) and masked last-4 (`****4242`) downstream. Core Banking never sees raw PANs or CVVs, shrinking PCI audit scope by 90%+.
6. **What happens if an ACH transfer settles and is returned 3 days later (e.g., `R10` unauthorized)?**
   - If still in `CLEARING_PENDING`, reverse from `GL_CLEARING_SUSPENSE`. If already `SETTLED` against `GL_NOSTRO`, create a **new reversal journal** debiting `GL_NOSTRO` / customer (even into unauthorized overdraft if needed, flagging collections) rather than mutating historical settled postings.
7. **How do you prevent a rogue DBA from editing `balance_minor` AND recomputing the hash chain?**
   - Store the HMAC signing key inside an **HSM / KMS** the DBA cannot read, AND ship periodic Merkle roots / log entries asynchronously to immutable **WORM storage** (S3 Object Lock / external notarization) in a separate security AWS/GCP account.
8. **How do you model double-entry accounts so `SUM(all accounts) == 0` globally?**
   - Follow standard accounting sign convention (or `debit = -1, credit = +1` across Asset, Liability, Equity, Revenue, Expense): customer deposits are bank *Liabilities* (`+` credit to customer, `-` debit to Cash/Nostro Asset). Every balanced journal sums to `0`, so the global Trial Balance is **always `0`**!

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: our Core Banking Transaction System is built on an **immutable double-entry ledger** (`SUM == 0`) with **Serializable Snapshot Isolation (SSI)** to prevent write-skew across linked accounts and daily limits. Every mutation passes **mTLS + RBAC** authorization, **PCI-DSS tokenization/masking**, and deterministic **freeze, lien, and overdraft** guards, while writing a **SHA-256 + HMAC hash-chained audit entry** in the same atomic commit. Inter-bank rails settle safely through **Clearing Suspense & Nostro GLs**, and **Hot GL Sub-Account Sharding with periodic rollup** keeps central fee and suspense accounts lock-free at 25K+ TPS."*
