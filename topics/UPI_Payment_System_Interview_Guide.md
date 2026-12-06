# UPI-like Payment System — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **UPI-like Real-Time Interbank Payment System** end-to-end—covering **VPA-to-Bank Resolution**, **Central Switch Async Orchestration (`ReqPay`/`RespPay`)**, **2-Phase Debit/Credit, Auto-Reversal & Deemed-Approved Semantics**, **PSP/Bank Timeouts (`ChkTxn`)**, **Hot Merchant Contention Mitigation**, **Multilateral Net Settlement Cycles**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** P2P/P2M Push (`Pay`), Collect (`ReqPay`), VPA-to-Bank Resolution, MPIN Auth, 2-Phase Debit/Credit, Auto-Reversal & Deemed Approved, Daily Settlement Cycles. **NFR:** `10K–20K` TPS (`~500M` txns/day), `< 2–3 s` end-to-end p95, zero lost/double-debited money, hot merchant isolation, integer `paise` math. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `500M` txns/day (`~5.8K` avg, `20K` peak TPS), VPA directory (`500M` VPAs $\approx$ `100 GB` cached in Redis), switch in-flight correlation state (`60K` concurrent txns $\approx$ `120 MB`), daily ledger/audit (`~800 GB/day`). |
| **09–13 min** | **3. Core Contracts, APIs & Data Model** | Async XML/JSON switch protocol (`ReqValAdd`, `ReqPay`, `ReqAuthDetails`, `ReqChkTxn`, `RespPay`), transaction state machine (`INITIATED -> DEBITED -> CREDITED / REVERSED / DEEMED_APPROVED`), VPA & ledger schemas. |
| **13–17 min** | **4. High-Level Design (HLD)** | Mermaid `flowchart TB`: `Payer App -> Payer PSP -> Central UPI Switch (Router + State + SLA Timers) -> Remitter Bank CBS & Beneficiary Bank CBS -> Payee PSP`, plus `VPA Directory`, `Settlement Engine`, `UDIR/Recon`. |
| **17–24 min** | **5. Deep Dive #1: VPA Resolution & Async Switch Orchestration** | Handle-based VPA routing (`@okaxis`, `@ybl`), 2-tier VPA cache, correlation by `(txn_id, msg_id)`, non-blocking async messaging with strict per-hop SLA timers. |
| **24–31 min** | **6. Deep Dive #2: 2-Phase Debit/Credit, Timeouts, Auto-Reversal & Deemed Approved** | Mermaid `sequenceDiagram` for Debit-OK + Credit-Fail (`AUTO_REVERSAL`) vs Credit-Timeout (`ChkTxn` -> `DEEMED_APPROVED` vs `REVERSAL`), late response races, idempotency by `txn_id`. |
| **31–36 min** | **7. Deep Dive #3: Hot Merchant Contention & Settlement Cycles** | Why 10K TPS to `amazon@icici` locks a single bank row; **Sharded Virtual Sub-Accounts + Micro-Batch Credit Aggregation**; Multilateral **Deferred Net Settlement (DNS)** cycles (6/day) + RTGS clearing. |
| **36–42 min** | **8. LLD (Low-Level Design)** | Mermaid `classDiagram`: `UpiSwitch`, `VpaRegistry`, `BankCbsSimulator`, `HotAccountLedger`, `SettlementEngine`, `CircuitBreaker` + link to `upi_payment_system_lld.py`. |
| **42–45 min** | **9. Ops, Edge Cases & Follow-ups** | Bank CBS maintenance windows, MPIN HSM encryption, duplicate `ReqPay` from flaky 3G mobile, and top 10 rapid-fire interview follow-ups. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **VPA Resolution (`ReqValAdd` / `RespValAdd`):** Resolve human-readable Virtual Payment Addresses (e.g., `alice@okaxis`, `merchant@ybl`) to masked beneficiary name, bank IFSC, and account reference without exposing raw account numbers to the payer.
2. **Real-Time Interbank Push Payment (`ReqPay`):** Support P2P and P2M payments routed from **Payer PSP $\rightarrow$ Central Switch $\rightarrow$ Remitter Bank (Debit) $\rightarrow$ Beneficiary Bank (Credit) $\rightarrow$ Payee PSP**, authenticated via encrypted **MPIN** validated inside the Remitter Bank's HSM.
3. **2-Phase Execution with Failure Recovery:** Handle partial failures cleanly—immediate **Auto-Reversal** if Beneficiary Credit fails after Remitter Debit succeeds, and **Transaction Status Check (`ChkTxn`) / Deemed Approved** if Beneficiary Bank times out.
4. **Hot Merchant Scaling:** Support flash-sale merchants (e.g., IPL tickets, Zomato, Flipkart) receiving **5,000–10,000 TPS** into a single beneficiary account without DB row-lock collapse.
5. **Multilateral Net Settlement Cycles:** Aggregate interbank debits/credits across the switch into periodic **Deferred Net Settlement (DNS)** cycles (e.g., every 4 hours / 6 cycles per day) settled via central bank RTGS.

### Non-Functional Requirements (NFR)
1. **Throughput & Latency:** **20,000+ peak TPS** (`~500M` txns/day), end-to-end payment confirmation in **< 2–3 seconds p95** (hard per-hop SLA timeouts at `5–10s`, total switch SLA `30s`).
2. **Strict Financial Integrity:** Zero silent money creation or loss; **integer minor-unit (`paise`) arithmetic** (`1 INR = 100 paise`); idempotent `txn_id` deduplication at every hop.
3. **High Availability (`99.99%`) & Fault Isolation:** One slow/down Bank CBS must not exhaust Switch threads—isolate via **async event-driven orchestration + per-bank circuit breakers**.
4. **Security & Privacy:** End-to-end encrypted MPIN (HSM-verified only at Remitter Bank), mTLS between PSPs/Banks/Switch, masked account numbers on VPA resolution.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a UPI-style real-time interbank payment system focusing on the Central Switch, VPA-to-bank resolution, async 2-phase debit/credit with auto-reversal and deemed-approved timeout handling, hot merchant credit scaling, and multilateral net settlement cycles—assuming ~20K peak TPS and <3s p95 latency. Should we dive in?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Traffic & Concurrency
- **Daily Transactions:** **500M txns/day** ($\approx 5{,}787$ avg TPS).
- **Peak Traffic (Evening / Flash Sale burst):** **20,000 TPS**.
- **Switch Message Fan-out:** 1 payment = ~6–8 switch messages (`ReqPay`, `ReqDebit`, `RespDebit`, `ReqCredit`, `RespCredit`, `RespPay` $\times 2$) $\rightarrow$ **~140,000 internal messages/sec**.
- **In-Flight State (Little's Law):** With `2s` avg end-to-end time (and up to `30s` tail): $20{,}000 \times 2.5 = \mathbf{50{,}000\text{ concurrent active transactions}}$ ($\approx 2\text{ KB/txn} = \mathbf{100\text{ MB}}$ hot state in Redis/Switch RAM!).

### VPA Registry & Storage
- **VPA Directory:** `500M` active VPAs $\times$ `200 B` (VPA, PSP ID, bank IFSC, hashed/encrypted account ref, primary flag) = **~100 GB** total (fits easily in a sharded Redis Cluster + Sharded SQL backing store).
- **Daily Transaction Log:** `500M` txns/day $\times$ `1.5 KB` (txn record + leg states + audit) = **~750 GB/day** ($\approx \mathbf{275\text{ TB/year}}$).

---

## 3. Core Contracts, APIs & Data Model (09–13 min)

### Async Switch Protocol Messages (Correlation via `txn_id` + `msg_id`)
Unlike synchronous REST, UPI uses **asynchronous request/response pairs** (`Req*` / `Resp*`) so neither the Switch nor PSP holds blocking HTTP threads open across slow Bank CBS calls:
1. **`ReqValAdd` / `RespValAdd`:** Resolve `payee_vpa` $\rightarrow$ `{ payee_name, ifsc, masked_acct_ref, psp_id, merchant_flag }`.
2. **`ReqPay` (Payer PSP $\rightarrow$ Switch):** `{ txn_id, rrn, payer_vpa, payee_vpa, amount_paise, encrypted_mpin_block, idempotency_key, expiry_ts }`.
3. **`ReqDebit` / `RespDebit` (Switch $\leftrightarrow$ Remitter Bank CBS):** Debit payer account using `txn_id` + verify MPIN via HSM.
4. **`ReqCredit` / `RespCredit` (Switch $\leftrightarrow$ Beneficiary Bank CBS):** Credit payee account using `txn_id`.
5. **`ReqChkTxn` / `RespChkTxn`:** Idempotent status query sent on timeout before triggering reversal or declaring `DEEMED_APPROVED`.
6. **`RespPay` (Switch $\rightarrow$ Payer PSP & Payee PSP):** Final status (`SUCCESS`, `FAILED`, `REVERSED`, `DEEMED_APPROVED`).

### Switch Transaction State Machine
```
INITIATED ──► DEBIT_PENDING ──► DEBITED ──► CREDIT_PENDING ──► CREDITED (SUCCESS)
                    │                              │
                    ▼                              ├──(explicit fail)──► REVERSAL_PENDING ──► REVERSED
                  FAILED                           │
                                                   └──(timeout -> ChkTxn unknown)──► DEEMED_APPROVED (T+0/T+1 UDIR)
```

### Core Data Schema
```sql
CREATE TABLE vpa_registry (
    vpa               VARCHAR(100) PRIMARY KEY, -- e.g. 'alice@okaxis'
    psp_id            VARCHAR(32) NOT NULL,
    bank_ifsc         VARCHAR(11) NOT NULL,
    account_token     VARCHAR(64) NOT NULL,     -- Tokenized bank account ref
    holder_name       VARCHAR(100) NOT NULL,
    is_hot_merchant   BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at        TIMESTAMP NOT NULL
);

CREATE TABLE switch_transactions (
    txn_id            VARCHAR(36) PRIMARY KEY,  -- Globally unique idempotency key
    rrn               VARCHAR(12) NOT NULL,     -- 12-digit Retrieval Reference Number
    payer_vpa         VARCHAR(100) NOT NULL,
    payee_vpa         VARCHAR(100) NOT NULL,
    remitter_bank     VARCHAR(11) NOT NULL,
    beneficiary_bank  VARCHAR(11) NOT NULL,
    amount_paise      BIGINT NOT NULL CHECK (amount_paise > 0),
    status            VARCHAR(24) NOT NULL,
    settlement_cycle  VARCHAR(20) NOT NULL,     -- e.g. '2026-12-05-C3'
    created_at        TIMESTAMP NOT NULL
);
```

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    PayerApp["Payer Mobile App"] -->|"HTTPS + Encrypted MPIN"| PayerPSP["Payer PSP\n(GPay / PhonePe)"]
    PayeeApp["Payee App / Merchant"] --> PayeePSP["Payee PSP"]

    PayerPSP <-->|"Async ReqPay / RespPay\n(mTLS + Signed XML/JSON)"| Switch["Central UPI Switch\n(Stateless Orchestrator + Timer Wheel)"]
    PayeePSP <-->|"Notify RespPay"| Switch

    Switch <-->|"Lookup"| VPA[("VPA Directory\nRedis L1 + Sharded DB")]
    Switch <-->|"Durable Txn State"| TxnDB[("Sharded Switch State DB\n+ Kafka Event Log")]

    Switch <-->|"ReqDebit / RespDebit\n(Per-Bank Circuit Breaker)"| RemBank["Remitter Bank CBS\n(HSM MPIN + Account Debit)"]
    Switch <-->|"ReqCredit / RespCredit\n(Hot Merchant Sharded Ledger)"| BenBank["Beneficiary Bank CBS\n(Account Credit)"]

    TxnDB -->|"Cycle Cutoff Events"| Settlement["Multilateral Net Settlement\n(DNS Engine -> RTGS Clearing)"]
    TxnDB -->|"UDIR / T+0 Recon"| UDIR["UDIR & Auto-Reconciliation\n(Deemed / Stuck Txn Resolver)"]
```

### End-to-End Request Lifecycle
1. **VPA Resolution (`< 20 ms`):** Payer enters `bob@ybl` $\rightarrow$ Payer PSP calls Switch `ReqValAdd` $\rightarrow$ Switch extracts handle `@ybl` $\rightarrow$ looks up VPA Directory (or routes to `@ybl` PSP if federated) $\rightarrow$ returns masked account + name `"Bob Sharma"` + `is_hot_merchant`.
2. **MPIN Capture & `ReqPay`:** Payer enters 6-digit MPIN on encrypted NPCI-like library; Payer PSP sends `ReqPay(txn_id, encrypted_mpin, amount_paise)` to Switch.
3. **Switch Orchestration (`INITIATED -> DEBIT_PENDING`):** Switch validates schema, deduplicates `txn_id`, checks per-bank **Circuit Breakers**, persists `DEBIT_PENDING`, starts SLA timer (`10s`), and forwards `ReqDebit` to **Remitter Bank CBS**.
4. **Leg 1 — Remitter Debit:** Remitter Bank verifies MPIN in HSM, checks balance/daily limit (`₹1,00,000`), atomically debits payer account (idempotent on `txn_id`), and returns `RespDebit(SUCCESS)`.
5. **Leg 2 — Beneficiary Credit:** Switch transitions `DEBITED -> CREDIT_PENDING` and sends `ReqCredit` to **Beneficiary Bank CBS**. Beneficiary Bank credits payee account (using **sharded sub-accounts** if hot merchant!) and returns `RespCredit(SUCCESS)`.
6. **Completion & Settlement Tagging:** Switch marks transaction `CREDITED`, tags it to the active `settlement_cycle_id`, and dispatches `RespPay(SUCCESS)` asynchronously to both **Payer PSP** and **Payee PSP**.

---

## 5. Deep Dive #1: VPA Resolution & Async Switch Orchestration (17–24 min)

### 5.1 VPA-to-Bank Resolution & Routing
- **Handle-Based Routing Table:** Every `@handle` maps deterministically to an issuer PSP (`@okaxis` $\rightarrow$ `AXIS_PSP`, `@ybl` $\rightarrow$ `YES_PSP`).
- **Centralized vs. Federated Resolution:**
  - *Option A (Central VPA Directory):* Switch caches `(vpa -> bank_ifsc, account_token, holder_name)` in a sharded Redis cluster (`~100 GB`), delivering `< 5 ms` resolution without hopping to Payee PSP on every payment.
  - *Option B (Federated via Payee PSP):* Switch routes `ReqValAdd` to the handle's owning PSP; Switch caches hot VPAs (especially merchants!) with a short TTL (`5 min`) and invalidates via Kafka event whenever a user switches their primary bank account.
- **Security:** Never return raw account numbers in `RespValAdd` to Payer PSP—return only verified display name + masked last 4 digits + opaque `account_token` (or Switch resolves account inside Bank routing).

### 5.2 Async Switch State & Correlation (Why Async Beats Sync HTTP)
- **Stateless Switch Workers + Shared Correlation Store:**
  - `ReqDebit` goes out from Switch Worker A; `RespDebit` may arrive at Switch Worker B via L4 LB.
  - Worker B looks up `txn_id` in **Redis/Spanner State Store** (with optimistic CAS version), advances state to `CREDIT_PENDING`, and emits `ReqCredit`—zero sticky-session requirement!
- **Per-Hop SLA Timers:**
  - Switch schedules a timeout wheel/delayed timer (`+10s`) when dispatching `ReqDebit` or `ReqCredit`. If the timer fires before `Resp*` arrives, the Switch immediately initiates **Timeout Recovery (`ChkTxn`)**.
  - **Late Response Race:** If `RespCredit(SUCCESS)` arrives *after* the Switch already timed out and reversed, the Switch inspects current state (`REVERSED`), rejects the late credit via `RevCredit` / UDIR exception queue—never blindly overwrites terminal state!

---

## 6. Deep Dive #2: 2-Phase Debit/Credit, Auto-Reversal & Deemed Approved (24–31 min)

```mermaid
sequenceDiagram
    autonumber
    participant PSP as Payer PSP
    participant SW as Central Switch
    participant RB as Remitter Bank CBS
    participant BB as Beneficiary Bank CBS

    PSP->>SW: ReqPay(txn_id=T1, amount=50000 paise)
    SW->>RB: ReqDebit(T1, encrypted_mpin)
    RB-->>SW: RespDebit(SUCCESS)

    SW->>BB: ReqCredit(T1, amount=50000)
    alt Case A: Explicit Beneficiary Failure (e.g. Account Frozen)
        BB-->>SW: RespCredit(FAILED: ACCOUNT_FROZEN)
        SW->>RB: ReqReversal(T1) [Credit back Payer!]
        RB-->>SW: RespReversal(SUCCESS)
        SW-->>PSP: RespPay(REVERSED)
    else Case B: Beneficiary Timeout (Network Partition / CBS Stall)
        Note over SW,BB: 10s SLA Timer Expires!
        SW->>BB: ReqChkTxn(T1) [Idempotent Status Check]
        alt ChkTxn confirms Credit Failed / Not Found
            SW->>RB: ReqReversal(T1)
            RB-->>SW: RespReversal(SUCCESS)
            SW-->>PSP: RespPay(REVERSED)
        else ChkTxn ALSO times out or returns PENDING
            Note over SW: Cannot safely reverse if BB may have credited!
            SW->>SW: Mark DEEMED_APPROVED (T+0/T+1 UDIR Recon)
            SW-->>PSP: RespPay(DEEMED_APPROVED)
        end
    end
```

### Why `DEEMED_APPROVED` Exists (Crucial Fintech Nuance!)
- **The Dilemma:** Payer's account was debited (`RespDebit = SUCCESS`). Then `ReqCredit` to Beneficiary Bank **timed out**, and `ReqChkTxn` **also timed out** (Beneficiary Bank is unreachable).
- **Why NOT Auto-Reverse immediately?** If Beneficiary Bank actually *did* credit the merchant's account before its response dropped, and the Switch immediately reverses the Payer's debit, **both Payer keeps the money AND Merchant got paid** (bank/NPCI loses money!).
- **UPI's Solution (`DEEMED_APPROVED` + UDIR):**
  - If `ReqCredit` fails **explicitly** (or `ChkTxn` confirms `NOT_PROCESSED` / `FAILED`), the Switch triggers **Auto-Reversal** (`ReqReversal` to Remitter Bank) immediately (`< 5s`).
  - If `ChkTxn` is still **uncertain / unreachable** after retries, the Switch marks the transaction **`DEEMED_APPROVED`**:
    - Payer is told *"Payment processed (pending bank confirmation)"*—preventing the user from panicking and paying twice!
    - The **UDIR (Unified Dispute & Issue Resolution)** / T+0 Settlement Recon engine resolves `DEEMED_APPROVED` once Beneficiary Bank recovers: if BB credited $\rightarrow$ confirm `CREDITED`; if BB didn't credit $\rightarrow$ trigger delayed `REVERSAL` automatically within T+1!

---

## 7. Deep Dive #3: Hot Merchant Handling & Settlement Cycles (31–36 min)

### 7.1 Solving Hot Merchant Row-Lock Contention
- **The Problem:** During an IPL ticket drop or Amazon sale, **10,000 TPS** credits hit a **single** SQL row: `UPDATE accounts SET balance = balance + 50000 WHERE account_id = 'MERCH_AMAZON'`. Even at `1 ms` per lock, a single DB row caps at **`1,000 TPS`**, causing lock queues, CBS timeouts, and cascading Switch failures!
- **The Solution (3 Techniques Combined):**
  1. **Sharded Virtual Sub-Accounts (`K = 32 or 64` shards):** Split `MERCH_AMAZON` into `MERCH_AMAZON#00` ... `MERCH_AMAZON#63`. Hash `txn_id % K` on every incoming `ReqCredit` $\rightarrow$ updates 64 independent rows concurrently (**64x throughput, zero single-row lock contention!**). Read balance as `SUM(shard_balances)` or materialize asynchronously.
  2. **Append-Only Credit Buffer + Micro-Batch Flush (for 10K+ TPS):** Record each credit as an **append-only** ledger insert (no row-level `UPDATE` lock at all!), and a background flusher rolls up `100ms` micro-batches (`SUM` of 500 credits) into the merchant master account in **1 single UPDATE**.
  3. **Switch-Side Adaptive Throttling & Payee PSP Batching:** If a merchant bank CBS still saturates, Switch sheds/queues low-priority checks while prioritizing in-flight `ReqCredit` completions.

### 7.2 Multilateral Deferred Net Settlement (DNS) Cycles
- **Why not move real money across RBI/Central Bank RTGS on every ₹10 chai payment?** RTGS cannot handle 20,000 TPS and incurs high clearing overhead.
- **How UPI Settlement Works:**
  1. **Real-Time Authorization & Customer Ledgering:** Customer accounts debit/credit immediately in bank CBS. Each `CREDITED` (and `DEEMED_APPROVED` once confirmed) txn is tagged with `settlement_cycle_id` (e.g., 6 cycles/day every 4 hours).
  2. **Netting Calculation at Cycle Cutoff:** For each pair of banks, compute **Multilateral Net Position** per bank:
     $$\text{NetPosition}(\text{Bank}_i) = \sum \text{Inbound Credits}(\text{Bank}_i) - \sum \text{Outbound Debits}(\text{Bank}_i) + \sum \text{Reversals}$$
     Notice: $\sum_i \text{NetPosition}(\text{Bank}_i) \equiv \mathbf{0}$ (conservation of money across the network!).
  3. **RTGS Settlement:** Instead of 100M individual transfers, **only net-debtor banks** wire their single net deficit to the Central Clearing Account, and the clearing house wires net surpluses to **net-creditor banks** (e.g., 200 banks settle with $\le 200$ RTGS transfers per cycle!).

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class UpiSwitch {
        -VpaRegistry vpaRegistry
        -Map~String, BankCbs~ banks
        -Map~String, SwitchTransaction~ txns
        -Map~String, CircuitBreaker~ bankBreakers
        -SettlementEngine settlement
        +resolveVpa(vpa) VpaResolution
        +processPay(PayRequest) SwitchTransaction
        +checkAndRecoverTimeout(txnId) SwitchTransaction
        +runSettlementCycle(cycleId) SettlementReport
    }
    class VpaRegistry {
        -Map~String, VpaRecord~ directory
        +register(vpa, pspId, bankIfsc, accountId, isHotMerchant) void
        +resolve(vpa) VpaResolution
    }
    class BankCbs {
        -String ifsc
        -HotAccountLedger ledger
        +reqDebit(txnId, accountId, amountPaise, mpin) BankResp
        +reqCredit(txnId, accountId, amountPaise, isHot) BankResp
        +reqReversal(txnId, accountId, amountPaise) BankResp
        +chkTxn(txnId) BankResp
    }
    class HotAccountLedger {
        -int numShards
        -Map~String, int~ accounts
        -Map~Tuple, int~ shardedCredits
        +debit(accountId, amountPaise, txnId) bool
        +credit(accountId, amountPaise, txnId, isHot) void
        +balance(accountId) int
        +flushHotShards(accountId) int
    }
    class SettlementEngine {
        +computeMultilateralNetting(cycleId, txns) SettlementReport
    }

    UpiSwitch --> VpaRegistry
    UpiSwitch --> BankCbs
    UpiSwitch --> SettlementEngine
    BankCbs --> HotAccountLedger
```

### Key LLD Patterns & Why They Impress Interviewers
1. **Idempotent Leg Execution (`txn_id` Deduplication at Every Hop):** Both Switch (`txns[txn_id]`) and every `BankCbs` (`processed_debits[txn_id]`, `processed_credits[txn_id]`, `processed_reversals[txn_id]`) guarantee that duplicate `ReqPay`, `ReqDebit`, `ReqCredit`, or `ReqReversal` calls **never** double-debit or double-credit.
2. **2-Phase Saga with Explicit Compensation & Deemed-Approved State:** `DEBITED` + `CREDIT_FAILED` automatically invokes `reqReversal`; `DEBITED` + `CREDIT_TIMEOUT` invokes `chkTxn` and safely parks in `DEEMED_APPROVED` when Beneficiary Bank remains unreachable—and UDIR reconciliation resolves it cleanly once BB recovers.
3. **Sharded Virtual Sub-Accounts (`HotAccountLedger`):** Hot merchant credits shard across `N` striped buckets (`hash(txn_id) % num_shards`), eliminating single-row lock contention under concurrent threads while preserving exact total balance (`master + sum(shards)`).
4. **Zero-Sum Multilateral Netting (`SettlementEngine`):** Computes per-bank net obligations across all settled transactions in a cycle and asserts `sum(net_positions) == 0` in integer `paise`.

*(See runnable reference implementation in [upi_payment_system_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/upi_payment_system_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **Bank CBS Downtime / Scheduled Maintenance:** Banks often run EOD batch maintenance (`00:00–00:30`). Per-bank **Circuit Breakers** fast-fail `ReqPay` at the Switch (`BANK_CBS_UNAVAILABLE`) so threads don't pile up waiting for 10s timeouts.
- **MPIN Security:** MPIN is encrypted on-device with the Remitter Bank's HSM public key (via NPCI common library). Neither the Payer PSP nor the Central Switch can decrypt the MPIN.
- **Observability:** Track **Technical Decline (TD)** vs **Business Decline (BD)** separately per bank! (Insufficient funds = BD, bank's fault = TD; SLAs penalize banks on TD > 1%!).

### Top 10 Rapid-Fire Interview Follow-ups
1. **Why is UPI a Push-preferred protocol compared to Card Pull payments?**
   - In Push (`Pay`), the payer authenticates first with MPIN and the Remitter Bank debits immediately before notifying the payee—eliminating card-skimming pull fraud and reducing chargeback disputes.
2. **What happens if a user taps "Pay" twice on a flaky 3G network?**
   - The Payer App generates one `txn_id` per payment attempt. Retries carry the same `txn_id`, which the Switch and Bank CBS deduplicate idempotently—returning the original status instead of debiting twice.
3. **Explain the difference between `AUTO_REVERSAL` and `DEEMED_APPROVED`.**
   - `AUTO_REVERSAL` happens when Debit succeeded and Credit **definitely failed** (or `ChkTxn` confirmed not credited)—we immediately credit the payer back. `DEEMED_APPROVED` happens when Debit succeeded and Credit **timed out AND `ChkTxn` is still unreachable**—we cannot risk reversing if the beneficiary already got paid, so UDIR resolves it once the bank responds.
4. **What if `RespCredit(SUCCESS)` arrives 15 seconds late, right after the Switch already reversed the payer?**
   - Every response transition uses optimistic state checks (`expected_status = CREDIT_PENDING`). Since the transaction is already `REVERSED`, the Switch rejects the late response and triggers a `RevCredit` / UDIR reconciliation recovery debit on the beneficiary bank rather than silently corrupting state.
5. **How do you handle a flash sale sending 10,000 TPS to `zomato@hdfc`?**
   - Tag hot merchant VPAs (`is_hot_merchant=True`). On `ReqCredit`, Beneficiary Bank shards credits across `K=64` virtual sub-accounts (`txn_id % 64`) or writes append-only credit logs flushed in `100ms` micro-batches, eliminating single-row lock contention.
6. **How do you prevent a single slow Bank CBS from taking down the entire UPI Switch?**
   - Async non-blocking Switch workers + strict per-hop SLA timeouts (`10s`) + per-bank **Bulkheads** (max in-flight requests per IFSC) and **Circuit Breakers** (trip `OPEN` when TD/timeouts spike).
7. **How does VPA resolution stay fast if users frequently change their linked bank account?**
   - Cache `(vpa -> account_ref)` in Redis (`~5 min` TTL) and publish cache-invalidation events on Kafka whenever a user updates their primary bank account at their PSP.
8. **How is daily interbank money actually moved between 200+ banks?**
   - Via **Multilateral Deferred Net Settlement (DNS)** cycles (e.g., 6 cycles/day). Only the net obligation per bank ($\sum \text{credits} - \sum \text{debits}$) is settled via RBI/Central Bank **RTGS** clearing accounts—reducing 500M txns to ~200 net wires per cycle.
9. **How do you enforce daily per-user transaction limits (e.g., ₹1,00,000/day and 20 txns/day)?**
   - Enforced atomically at the **Remitter Bank CBS** (authoritative for the customer's account across all PSP apps!) using an atomic counter `(account_id, date_ist)` incremented inside the debit transaction.
10. **What if the Switch itself crashes mid-flight between `RespDebit(SUCCESS)` and `ReqCredit`?**
    - Because the Switch persists `DEBITED` durably to the sharded state DB/WAL *before* sending `ReqCredit`, a recovery scanner picks up stale `DEBITED` / `CREDIT_PENDING` rows older than the SLA window, calls `ChkTxn`, and completes or reverses them.

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: our UPI-like system centers on an **asynchronous, stateless Central Switch** backed by a durable state store and **handle-based VPA Directory**. Payments execute as an idempotent **2-Phase Debit-then-Credit Saga** correlated by `txn_id`: Remitter Bank validates HSM-encrypted MPIN and debits first, then Beneficiary Bank credits. Explicit credit failures trigger immediate **Auto-Reversal**, while uncertain network timeouts trigger `ChkTxn` status checks and park in **`DEEMED_APPROVED`** for UDIR reconciliation—never blindly reversing when the credit outcome is unknown. We prevent hot-merchant lock collapse using **sharded virtual sub-accounts**, isolate slow banks with **per-bank circuit breakers**, and settle interbank obligations in zero-sum **Multilateral Net Settlement cycles** over RTGS."*
