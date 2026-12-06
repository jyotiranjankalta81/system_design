# Payment Reconciliation System (3-Way Matching & Break Resolution) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Payment Reconciliation System** (Stripe / Adyen / Uber Money style) end-to-end—covering **3-Way Reconciliation (Internal Ledger $\leftrightarrow$ Payment Gateway/PSP $\leftrightarrow$ Bank Settlement)**, **Streaming Micro-Batch + T+1 Batch Dual Pipeline**, **Ingestion Deduplication**, **Tolerance, Time-Window & Many-to-One Batch Matching**, **Break Classification & Carry-Forward Aging**, **Idempotent Replay**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** 3-way matching (Internal Ledger, PSP Reports, Bank Statements), multi-format ingestion & deduplication, tolerance + `T+N` time-window + batch-net matching, break classification & resolution workflow, idempotent replay. **NFR:** `100%` completeness (zero silently dropped records), `50M–100M tx/day`, `< 5 min` streaming break detection + `< 2 hr` T+1 batch close, full auditability. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | Daily volume (`50M` tx/day $\times$ 3 sources = `150M` normalized records/day), raw + index storage (`~90 GB/day`, `~33 TB/yr`), streaming micro-batch memory (`500K` active open-window keys $\approx 150\text{ MB}$), batch Spark/Flink join sizing. |
| **09–13 min** | **3. Core Contracts, APIs & Data Model** | Canonical `NormalizedTxn`, `ReconciliationRun`, `MatchGroup`, `ReconBreak` schemas; `ingest_file`, `run_reconciliation`, `resolve_break`, `replay_window` APIs. |
| **13–17 min** | **4. High-Level Design (HLD)** | Draw dual-speed Lambda/Kappa pipeline: `Ingestion & Parsers (CDC, SFTP/MT940/CAMT.053, PSP API) -> Dedup & Normalizer -> Canonical Store + Kafka -> Streaming Micro-Batch Matcher + T+1 Batch Engine -> Open-Item Carry-Forward & Break Triage -> Ledger Auto-Adjuster / Ops UI`. |
| **17–24 min** | **5. Deep Dive #1: Ingestion, Normalization & Deduplication** | Heterogeneous formats (ISO 20022 CAMT.053, MT940, CSV, JSON webhooks), file-level SHA-256 + record-level `(source, external_id)` dedup, handling amended/restated bank files. |
| **24–31 min** | **6. Deep Dive #2: 3-Way, Tolerance, Time-Window & Batch Matching** | Multi-pass matching funnel (Exact ID $\rightarrow$ Composite/Fuzzy within amount tolerance + `[T, T+3d]` window $\rightarrow$ **Many-to-One Batch Net Settlement** subset/group match), avoiding $O(N^2)$ scans via partitioned bucket joins. |
| **31–36 min** | **7. Deep Dive #3: Break Classification, Aging & Idempotent Replay** | Break taxonomy (`TIMING_DIFFERENCE`, `AMOUNT_MISMATCH`, `MISSING_IN_LEDGER`, `DUPLICATE_SETTLEMENT`, `STATUS_MISMATCH`), open-item carry-forward across days (`T+1` noise vs `T+3` SLA breach), deterministic idempotent replay without duplicate breaks or adjustments. |
| **36–42 min** | **8. LLD (Low-Level Design)** | Class diagram + clean Python patterns: `CanonicalRecord`, `IngestionDeduplicator`, `MatchingPipeline` (Chain of Responsibility / Multi-pass Strategy), `BreakClassifier`, `ReconEngine` with idempotent run & replay semantics. |
| **42–45 min** | **9. Reliability, Ops & Rapid-Fire Q&A** | Multi-currency FX tolerance, chargebacks/disputes arriving weeks later, completeness checksums (control totals), rapid-fire follow-ups. |

---

## 1. Requirements & Clarification (00–05 min)

### Why Payment Reconciliation Exists
In real-world fintech, money crosses **three independent systems** that fail, delay, batch, and round differently:
1. **Internal Ledger (Our System of Record):** What we *believe* happened (authorizations, captures, refunds, fees).
2. **Payment Gateway / PSP (Stripe, Adyen, Razorpay, Checkout):** What the acquirer *processed* (gross capture, interchange/PSP fee, net payout, chargebacks).
3. **Bank Settlement / Nostro Statement (MT940, ISO 20022 CAMT.053, ACH/SEPA):** What *actually moved* in our bank account (often **one lump-sum net wire** covering 10,000 individual PSP transactions!).

### Functional Requirements (FR)
1. **Multi-Source Ingestion & Normalization:** Ingest Internal Ledger CDC events, PSP transaction/payout reports, and Bank statements into a canonical schema using integer minor units.
2. **Strict Ingestion Deduplication:** PSPs send duplicate webhooks; banks re-send overlapping intraday (`CAMT.052`) and end-of-day (`CAMT.053`) files. Deduplicate cleanly at both file and record granularity.
3. **3-Way Reconciliation (Streaming Micro-Batch + T+1 Batch):**
   - **2-Way Fast Path (Near-Real-Time / Micro-batch every 1–5 min):** Ledger $\leftrightarrow$ PSP to catch ghost captures, failed webhooks, or fee spikes in minutes.
   - **3-Way Authoritative Close (T+1 to T+3 Batch):** Ledger $\leftrightarrow$ PSP $\leftrightarrow$ Bank Settlement (including **Many-to-One** batch net payout matching).
4. **Tolerance & Time-Window Matching:** Support configurable minor-unit tolerances (e.g., $\pm 2\text{ cents}$ for FX rounding) and settlement lag windows (`T+0` to `T+3` business days).
5. **Break Classification, Carry-Forward & Resolution:** Classify unmatched/divergent records into actionable break types, carry forward valid `TIMING_DIFFERENCE` items until settlement SLA expires, and trigger either automated Ledger adjustment entries (e.g., unrecorded bank wire fee) or Ops investigation tickets.
6. **Idempotent Replay:** Re-running reconciliation for a past date or restated bank file must converge deterministically without creating duplicate breaks or double-posting Ledger adjustments.

### Non-Functional Requirements (NFR)
1. **Zero Silent Drops (100% Completeness):** Every ingested record must end in a terminal state (`MATCHED` or an explicit `BREAK` / `OPEN_TIMING` state) — verified by file/batch **Control Totals** ($\sum \text{records}$, $\sum \text{amounts}$).
2. **High Scale:** **50M transactions/day** ($\sim 150\text{M}$ records/day across 3 sources; peak `5K–10K tx/s`).
3. **Timeliness:** Streaming 2-way anomaly detection in **< 5 minutes**; daily 3-way T+1 close completes in **< 2 hours** before market/finance open.
4. **Auditability:** Immutable lineage linking every `MatchGroup` and `ReconBreak` to exact source file/line/offset and resolution action.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a 3-way Payment Reconciliation System across Internal Ledger, PSP, and Bank Settlement files at ~50M transactions/day. I'll cover ingestion deduplication, a dual-speed pipeline (5-minute micro-batch for Ledger-PSP + T+1 batch for Bank many-to-one net settlements), tolerance/time-window matching, break classification with carry-forward aging, and idempotent replay."*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Throughput & Record Volume
- **Daily Transactions:** **50M payments/day** ($\text{avg} \approx 580\text{ tx/s}$, $\text{peak} \approx 3{,}000\text{ tx/s}$).
- **Records Across 3 Sources:**
  - Ledger: `50M` postings/entries
  - PSP: `50M` payment lines + `~100K` payout summary lines
  - Bank: `~50K–500K` batch settlement / wire lines (or up to `50M` for instant-rail item-by-item feeds like UPI/Pix)
  - **Worst-Case Daily Normalized Records:** $\sim \mathbf{150\text{M records/day}}$.

### Storage Sizing
- **Normalized Record Size:** `~250 bytes` (canonical IDs, `source`, `tx_ref`, `batch_id`, `gross`, `fee`, `net`, `currency`, `ts`, `raw_hash`).
- **Daily Raw Data:** $150\text{M} \times 250\text{ B} = \mathbf{37.5\text{ GB/day}}$.
- **With Match Groups, Breaks, Indexes & 2x Overhead:** **~90 GB/day** $\rightarrow$ **~33 TB/year** (cold partitions archived to S3/Iceberg Parquet after 90 days; hot operational DB keeps 14–30 days of open/recent state $\approx \mathbf{2.5\text{ TB}}$).

### Memory & Compute Sizing
- **Streaming Micro-Batch (5-min window, Ledger $\leftrightarrow$ PSP):**
  - Peak `3,000 tx/s` $\times$ `300 s` = `900K` active transactions in-flight.
  - At `~300 B` per lightweight state entry $\rightarrow$ **~270 MB RAM** in Flink/Kafka Streams RocksDB state (easily fits on 4–8 workers!).
- **Open-Item Carry-Forward Pool (T+0 to T+3 unsettled items):**
  - Suppose `3%` of daily volume (`1.5M/day`) takes 2–3 days to settle in Bank $\rightarrow$ **~4.5M open items** ($\sim 1.2\text{ GB}$) carried forward in partitioned storage.
- **T+1 Batch Reconciliation Job:**
  - Joining `50M` Ledger + `50M` PSP + Open Pool (`~30 GB` compressed Parquet) via hash-partitioned sort-merge join on `(currency, settlement_date_bucket, tx_ref)` finishes in **15–30 minutes** on a modest 20-node Spark/Trino cluster.

---

## 3. Core Contracts, APIs & Data Model (09–13 min)

### Core Canonical Data Model
```sql
CREATE TABLE ingested_files (
    file_id           UUID PRIMARY KEY,
    source            VARCHAR(16) NOT NULL,      -- INTERNAL_LEDGER | PSP | BANK
    source_name       VARCHAR(32) NOT NULL,      -- stripe, adyen, jpmorgan_usd
    file_checksum     CHAR(64) NOT NULL,         -- SHA-256 of raw file bytes
    expected_count    BIGINT,
    expected_sum      BIGINT,                    -- Control total in minor units
    status            VARCHAR(16) NOT NULL,      -- PARSED | FAILED_CHECKSUM | DUPLICATE
    ingested_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (source_name, file_checksum)
);

CREATE TABLE normalized_records (
    record_id         UUID PRIMARY KEY,
    source            VARCHAR(16) NOT NULL,      -- LEDGER | PSP | BANK
    external_tx_id    VARCHAR(128) NOT NULL,     -- payment_id / psp_ref / bank_end_to_end_id
    payout_batch_id   VARCHAR(128) NULL,         -- Links N PSP txns to 1 Bank batch line!
    tx_type           VARCHAR(16) NOT NULL,      -- CAPTURE | REFUND | CHARGEBACK | FEE | PAYOUT
    gross_minor       BIGINT NOT NULL,
    fee_minor         BIGINT NOT NULL DEFAULT 0,
    net_minor         BIGINT NOT NULL,           -- net = gross - fee (signed by direction)
    currency          CHAR(3) NOT NULL,
    tx_timestamp      TIMESTAMPTZ NOT NULL,
    value_date        DATE NOT NULL,
    payload_hash      CHAR(64) NOT NULL,
    recon_status      VARCHAR(24) NOT NULL,      -- UNMATCHED | MATCHED | OPEN_TIMING | BREAK
    UNIQUE (source, external_tx_id, tx_type)     -- Record-level dedup!
);

CREATE TABLE recon_runs (
    run_id            VARCHAR(64) PRIMARY KEY,   -- Deterministic: e.g. "3way:USD:2026-12-05:v1"
    window_start      TIMESTAMPTZ NOT NULL,
    window_end        TIMESTAMPTZ NOT NULL,
    mode              VARCHAR(16) NOT NULL,      -- STREAMING_2WAY | BATCH_3WAY | REPLAY
    status            VARCHAR(16) NOT NULL,      -- RUNNING | COMPLETED | FAILED
    stats_json        JSONB NOT NULL
);

CREATE TABLE recon_breaks (
    break_id          VARCHAR(64) PRIMARY KEY,   -- Deterministic hash of (rule, sorted_record_ids)
    run_id            VARCHAR(64) NOT NULL REFERENCES recon_runs(run_id),
    break_type        VARCHAR(32) NOT NULL,      -- TIMING_DIFFERENCE | AMOUNT_MISMATCH | MISSING_IN_LEDGER | ...
    severity          VARCHAR(8) NOT NULL,       -- INFO | P2 | P1 | P0
    currency          CHAR(3) NOT NULL,
    discrepancy_minor BIGINT NOT NULL,
    first_seen_at     TIMESTAMPTZ NOT NULL,
    age_days          INT NOT NULL DEFAULT 0,
    status            VARCHAR(24) NOT NULL,      -- OPEN | AUTO_RESOLVED | ESCALATED | RESOLVED_MANUAL | SUPERSEDED
    record_ids        JSONB NOT NULL
);
```

### Core Service APIs
```text
POST /v1/recon/ingest/batch         -> Upload/register PSP or Bank settlement file + control totals
POST /v1/recon/runs                 -> Trigger deterministic 2-way or 3-way run for (currency, date_window)
POST /v1/recon/runs/{run_id}/replay -> Idempotently replay window after restated file or tolerance change
GET  /v1/recon/breaks?type=...&severity=P0&status=OPEN
POST /v1/recon/breaks/{break_id}/resolve -> Link manual ops note or trigger Ledger adjustment entry
```

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    LedgerCDC["Internal Ledger (Kafka CDC)"] --> Norm["Ingestion, Schema Adapters & Deduplicator"]
    PSP["PSP Reports / Webhooks (Stripe/Adyen)"] --> Norm
    Bank["Bank Files (SFTP: MT940 / CAMT.053 / CSV)"] --> Norm

    Norm -->|"SHA-256 + Dedup Check"| RawVault[("Raw Immutable File Archive (S3 WORM)")]
    Norm -->|"Canonical Events"| CanonDB[("Canonical Store + Open Items Pool")]
    Norm -->|"Real-Time Stream"| KafkaCanon["Kafka: recon.canonical.events"]

    KafkaCanon --> StreamMatcher["Streaming Micro-Batch (2-Way: Ledger <-> PSP)"]
    CanonDB --> BatchMatcher["T+1 Batch Engine (3-Way + Many-to-One Net Payout)"]

    StreamMatcher --> Classifier["Break Classifier & Aging Engine"]
    BatchMatcher --> Classifier

    Classifier -->|"Matched / Settled"| MatchStore[("Match Groups & Audit Lineage")]
    Classifier -->|"T+0..T+3 In-Transit"| OpenPool["Open-Item Carry-Forward Queue"]
    OpenPool -->|"Re-evaluated next run"| BatchMatcher
    Classifier -->|"True Discrepancy"| BreakDB[("Recon Breaks & SLA Router")]

    BreakDB -->|"Auto-Fix (e.g. Bank Fee)"| LedgerAPI["Ledger Adjustment Client (Idempotent)"]
    BreakDB -->|"P0/P1 Investigation"| OpsUI["Finance Ops Workbench"]
```

### Dual-Speed Architecture Rationale
- **Fast Path (Streaming 2-Way, 1–5 min SLA):** Catches critical production bugs *immediately* (e.g., PSP captured card, webhook dropped before Ledger recorded it $\rightarrow$ page on-call in 5 minutes instead of next morning).
- **Authoritative Path (T+1 to T+3 Batch 3-Way):** Banks settle asynchronously in **lump-sum net batches** (often next business day or after weekends/holidays). Batch matching pulls in yesterday's unsettled **Open-Item Carry-Forward Pool** + today's Bank statements to close the 3-way loop.

---

## 5. Deep Dive #1: Ingestion, Normalization & Deduplication (17–24 min)

### 1. Format Heterogeneity & Control Totals
- **Bank Files:** Legacy `MT940` (SWIFT text tags `:61:`, `:86:`), modern `ISO 20022 CAMT.053` (XML), or regional ACH/CSV.
- **Adapter Pattern:** Each provider has a dedicated stateless parser converting raw lines into `NormalizedRecord` with **integer minor units** (explicitly multiplying decimal strings via `Decimal` *only* inside the parser boundary, converting immediately to `int` minor units, never `float`).
- **Completeness Gate (Control Totals):** Compare parsed `COUNT(*)` and `SUM(net_minor)` against the file header/trailer control totals (`:60F:` opening + lines = `:62F:` closing balance in MT940). If a truncated SFTP file fails the control total, **reject the whole file immediately** before matching.

### 2. Three Levels of Deduplication
1. **File-Level Dedup:** Compute `SHA-256(raw_bytes)`. If the same bank file is re-dropped via SFTP cron, skip with `DUPLICATE_FILE`.
2. **Record-Level Dedup (`(source, external_tx_id, tx_type)`):**
   - E.g., PSP sends webhook `ch_123` twice, or an intraday `CAMT.052` line also appears in end-of-day `CAMT.053`.
   - Compare `payload_hash` on conflict:
     - **Identical hash:** Safe idempotent no-op!
     - **Different hash (Amended / Restated Record):** Mark prior record `SUPERSEDED` (never overwrite!), insert new version, and enqueue affected `external_tx_id` for **Idempotent Replay**.
3. **Cross-Reference Alias Resolution:** Ledger knows `order_id`, PSP knows `psp_charge_id` + `metadata.order_id`, Bank knows `payout_batch_id` + `end_to_end_id`. Normalize an explicit `correlation_keys` set during ingestion so downstream matchers don't parse strings.

---

## 6. Deep Dive #2: 3-Way, Tolerance, Time-Window & Batch Matching (24–31 min)

### The 4-Pass Matching Funnel
Instead of an $O(N^2)$ fuzzy scan, run a deterministic **ordered funnel** partitioned by `(currency, correlation_bucket)` where matched records are removed before the next pass:

```mermaid
flowchart LR
    Pool["Unmatched + Carry-Forward Pool"] --> P1["Pass 1: Exact 3-Way Key Match (tx_id & exact amount & T+-0)"]
    P1 -->|Remaining| P2["Pass 2: Many-to-One Batch Match (Sum N PSP nets == 1 Bank Payout)"]
    P2 -->|Remaining| P3["Pass 3: Tolerance + Time-Window Match (+-eps cents, [T, T+3d])"]
    P3 -->|Remaining| P4["Pass 4: 2-Way Partial Match (Ledger <-> PSP matched, Bank pending)"]
    P4 -->|Unmatched| Classifier["Break Classifier & Timing Carry-Forward"]
```

1. **Pass 1 — Exact 1-to-1-to-1 Key Match:**
   - Join `Ledger`, `PSP`, `Bank` on `external_tx_id` where `gross`, `fee`, `net`, `currency`, and `tx_type` match identically within `[T, T+3d]`. Handles ~95% of instant-rail / item-level settlements in $O(N)$.
2. **Pass 2 — Many-to-One Batch Net Settlement Match (Critical in Real Fintech!):**
   - In card acquiring (Stripe/Adyen), PSP settles **10,000 individual captures** into **1 Bank wire** `payout_batch_id = po_8812`.
   - **Algorithm:** Group unmatched PSP records by `payout_batch_id` $\rightarrow$ compute `batch_net = sum(capture_nets) - sum(refund_nets) - sum(chargebacks) - batch_fees`. Match that aggregate against the single `Bank` record referencing `po_8812` (within batch tolerance). Link all $N$ PSP records + matching Ledger records + 1 Bank record into a single `MatchGroup`!
   - *What if the Bank wire differs by \$50 from the batch sum?* Drill down inside `po_8812` to isolate whether a specific transaction was held in reserve, or classify as a batch-level `AMOUNT_MISMATCH`.
3. **Pass 3 — Tolerance & Time-Window Fuzzy Match:**
   - Handles missing/truncated bank references or cross-border FX rounding.
   - Index remaining items by `(currency, bucket_date)` and match on:
     - `|ledger_ts - bank_value_date| <= settlement_window_days` (e.g., 3 business days, accounting for weekends/holidays!)
     - `|amount_a - amount_b| <= max(abs_tolerance_minor, round(amount_a * bps_tolerance / 10_000))` (e.g., $\pm 2\text{ cents}$ or `5 bps` FX slippage).
     - **Safety Guard:** Require secondary evidence (`merchant_id` / `last4` / `auth_code` / unique amount within narrow window) so two identical `\$10.00` coffee purchases never cross-match falsely! If multiple candidates tie (`ambiguity > 1`), escalate as `AMBIGUOUS_MATCH` rather than guessing.
4. **Pass 4 — 2-Way Partial Match (Ledger $\leftrightarrow$ PSP, Bank Pending):**
   - If Ledger and PSP agree (`tx_id` + `net_minor`), but Bank settlement hasn't arrived yet:
     - If `age <= sla_days` (e.g., $\le 3$ days) $\rightarrow$ classify as **`TIMING_DIFFERENCE`** (`INFO`) and push to **Open-Item Carry-Forward Pool**.
     - If `age > sla_days` $\rightarrow$ escalate to **`MISSING_IN_BANK`** (`P1`/`P0`!).

---

## 7. Deep Dive #3: Break Classification, Aging & Idempotent Replay (31–36 min)

### Canonical Break Taxonomy & Automated Action Matrix

| Break Type | Condition | Default Severity | Automated Action / Workflow |
| :--- | :--- | :--- | :--- |
| **`TIMING_DIFFERENCE`** | Ledger $\leftrightarrow$ PSP match; Bank missing within `[0, SLA]` days | `INFO` | Carry forward to next day's open pool; zero alert noise! |
| **`MISSING_IN_LEDGER`** | PSP or Bank settled money, zero Ledger record | **`P0`** | Immediate alert! Possible dropped webhook or unauthorized payout. Can auto-post to `Suspense_Unreconciled` account pending investigation. |
| **`MISSING_IN_BANK`** | Ledger + PSP matched, Bank still missing past `T+3` SLA | **`P1`** | Escalate to PSP/Bank ops (stuck payout or failed wire). |
| **`MISSING_IN_PSP`** | Ledger recorded capture, PSP has no record past window | **`P1`** | Possible orphaned/zombie Ledger commit without gateway execution. |
| **`AMOUNT_MISMATCH`** | All IDs match, but `|diff| > tolerance` | `P1` / `P2` | If `diff` equals known wire fee, auto-post balanced Ledger fee entry; else route to Finance Ops. |
| **`STATUS_MISMATCH`** | E.g., Ledger says `REFUNDED`, Bank/PSP settled `CAPTURE` | **`P0`** | High risk of double-credit/loss; freeze merchant payout & page Ops. |
| **`DUPLICATE_SETTLEMENT`** | Bank or PSP settled same `external_tx_id` twice | **`P0`** | Flag duplicate inflow/outflow for immediate bank recall / reversal. |

### Idempotent Replay (Crucial for Operations!)
Why do we replay? A bank sends a corrected `CAMT.053` file 2 days later, a tolerance rule had a bug, or a worker crashed mid-run.
- **How to Make Replay 100% Idempotent:**
  1. **Deterministic `break_id`:** Compute `break_id = sha256(break_type + "|" + sorted(record_ids))`. Re-detecting the exact same break upserts the existing break (incrementing `age_days`) instead of inserting a duplicate row!
  2. **Deterministic `run_id` & Superseding Old Outcomes:** Before committing a replay for `(currency, window)`, mark prior `OPEN` breaks on records that **now match** in the replay as `SUPERSEDED` / `AUTO_RESOLVED` (never `DELETE` historical run records!).
  3. **Idempotent Ledger Adjustments:** Any automated Ledger adjustment generated by a break uses `idempotency_key = f"recon_adj:{break_id}"` when calling the Financial Ledger API—so replaying 10 times never posts the adjustment twice!

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class SourceType {
        <<enumeration>>
        LEDGER
        PSP
        BANK
    }
    class BreakType {
        <<enumeration>>
        TIMING_DIFFERENCE
        AMOUNT_MISMATCH
        MISSING_IN_LEDGER
        MISSING_IN_PSP
        MISSING_IN_BANK
        STATUS_MISMATCH
        DUPLICATE_SETTLEMENT
        AMBIGUOUS_MATCH
    }
    class NormalizedRecord {
        +str record_id
        +SourceType source
        +str external_tx_id
        +str payout_batch_id
        +TxType tx_type
        +int gross_minor
        +int fee_minor
        +int net_minor
        +str currency
        +int timestamp_s
    }
    class ReconConfig {
        +int abs_tolerance_minor
        +int bps_tolerance
        +int settlement_sla_days
    }
    class IngestionDeduplicator {
        -Set seen_file_checksums
        -Dict records_by_key
        +ingest_batch(file_bytes, records) IngestResult
    }
    class MatchingStrategy {
        <<interface>>
        +match(pool, config) MatchPassResult
    }
    class ReconciliationEngine {
        -IngestionDeduplicator deduplicator
        -List~MatchingStrategy~ passes
        -Dict open_carry_forward
        -Dict breaks_by_id
        +run_reconciliation(run_id, now_s, mode) ReconReport
        +replay_window(window_start_s, window_end_s, now_s) ReconReport
        +resolve_break(break_id, resolution_note) ReconBreak
    }

    ReconciliationEngine --> IngestionDeduplicator
    ReconciliationEngine --> MatchingStrategy : Multi-Pass Pipeline
    MatchingStrategy <|-- ExactThreeWayPass
    MatchingStrategy <|-- BatchNetSettlementPass
    MatchingStrategy <|-- ToleranceWindowPass
    MatchingStrategy <|-- TwoWayPendingPass
```

### Key LLD Patterns & Why They Impress Interviewers
1. **Chain of Responsibility / Multi-Pass `MatchingStrategy` Pipeline:** Cleanly separates `ExactThreeWayPass -> BatchNetSettlementPass -> ToleranceWindowPass -> TwoWayPendingPass`, each consuming matched items and passing only the shrinking residual pool forward.
2. **File-Level & Record-Level Idempotent Deduplication (`IngestionDeduplicator`):** Rejects duplicate files by SHA-256, deduplicates identical records by `(source, external_tx_id, tx_type)`, and handles amended records by superseding the old record cleanly.
3. **Many-to-One Batch Net Settlement Aggregation (`BatchNetSettlementPass`):** Matches $N$ individual PSP captures/refunds (plus their Ledger counterparts) against 1 lump-sum Bank wire via `payout_batch_id` and net sum equality within tolerance.
4. **Deterministic `break_id` + Carry-Forward State Machine:** Preserves `first_seen_at` across daily runs, upgrades `TIMING_DIFFERENCE` to `MISSING_IN_BANK` once `age_days > sla_days`, and marks resolved breaks `AUTO_RESOLVED` on replay without ever duplicating breaks or Ledger adjustments.

*(See runnable reference implementation in [payment_reconciliation_system_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/payment_reconciliation_system_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **Completeness Control Totals:** Every SFTP/PSP batch ingestion asserts `parsed_count == header_count` and `parsed_net_sum == header_net_sum` before entering the matching pool.
- **Recon Metrics (Golden Signals):** Track `auto_match_rate_pct` (target `> 99.5%`), `open_timing_pool_value_minor`, `p0_break_count`, `oldest_unresolved_break_days`, and `batch_close_duration_sec`.
- **Dual-Control on Manual Resolutions:** Any manual write-off or Ledger adjustment above `$X` requires two-person approval (maker-checker) with an immutable audit event.

### Top 9 Rapid-Fire Interview Follow-ups
1. **How do you reconcile 1 Bank wire of `$97,000` against 1,000 PSP transactions?**
   - **Many-to-One Batch Matching:** PSP settlement reports include a `payout_batch_id` (or `transfer_group`) linking each individual capture/refund/fee to a specific payout. Group PSP records by `payout_batch_id`, sum their net amounts, match that sum to the Bank line's `end_to_end_id` / batch reference, and link all `1,000` Ledger + `1,000` PSP + `1` Bank record into one `MatchGroup`.
2. **What if the Bank wire doesn't include `payout_batch_id` in the memo?**
   - Use **constrained subset/date+amount matching** within the PSP's unsettled payout candidates for that currency/bank-account on `[T-1, T+1]` (since payout totals like `$97,142.83` have high entropy). If two payouts happen to have the exact same penny total on the same day, mark `AMBIGUOUS_MATCH` for ops confirmation rather than guessing.
3. **How do you handle a chargeback arriving 45 days after the original payment?**
   - A chargeback is ingested as a **new independent transaction** (`tx_type = CHARGEBACK`) referencing `original_tx_id`, not a mutation of the 45-day-old `MatchGroup`. It reconciles across Ledger $\leftrightarrow$ PSP $\leftrightarrow$ Bank in the current window!
4. **How do you avoid alerting Ops every morning about normal `T+1`/`T+2` bank settlement delays?**
   - Classify unmatched Ledger+PSP pairs within the `[0, SLA]` business-day window as `TIMING_DIFFERENCE` (`INFO`), store them in the **Open-Item Carry-Forward Pool**, and only promote to `MISSING_IN_BANK` (`P1`) once `age > SLA` (accounting for bank holidays/weekends).
5. **What if we run reconciliation at 2 AM and a late Bank file arrives at 6 AM?**
   - Trigger an **incremental/window replay** for that bank account and date window. Deterministic `break_id`s + `AUTO_RESOLVED` state transitions resolve the `TIMING_DIFFERENCE` / `MISSING_IN_BANK` breaks automatically.
6. **How do you handle multi-currency FX differences (e.g., user paid JPY, settled in USD)?**
   - Reconcile **first in original settlement currency** if reported, or use a **bps-based FX tolerance** (`abs(a - b) <= max(abs_tol, amount * bps / 10000)`) alongside the exact FX rate quote ID, and auto-book residual FX rounding pennies to an `FX_Rounding_Gain_Loss` Ledger account.
7. **How do you prevent duplicate Ledger adjustments during a replay?**
   - Every auto-adjustment call passes a deterministic `idempotency_key = "recon_adj:" + break_id` to the Financial Ledger, and the recon engine records `adjustment_posted = True` on the break.
8. **Streaming vs. Batch: why not pure streaming for everything?**
   - Bank settlement files (MT940/CAMT.053) are inherently batch/file-based at `T+1` and contain many-to-one aggregates. Pure streaming works great for `Ledger <-> PSP` anomaly detection, while `T+1` micro-batch/batch excels at heavy 3-way set joins and carries forward open items cleanly.
9. **What happens if a PSP has an outage and sends duplicate records with slightly different timestamps?**
   - Deduplicate on `(source, external_tx_id, tx_type)` rather than timestamp. If financial fields (`gross`, `fee`, `net`, `currency`) match, ignore the duplicate; if financial fields changed, treat as an amended restatement (`SUPERSEDED` + replay).

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: we built a **dual-speed 3-way Payment Reconciliation System** across **Internal Ledger, PSP, and Bank Settlement** sources. Ingestion validates file **control totals**, enforces **file SHA-256 + record-key deduplication**, and normalizes amounts to **integer minor units**. Near-real-time **streaming 2-way matching** flags Ledger-PSP anomalies in under 5 minutes, while an authoritative **T+1 batch funnel** executes **Exact 1:1:1**, **Many-to-One Batch Net Settlement**, and **Tolerance + Business-Day Window** passes. Unsettled in-transit items sit quietly in a **Carry-Forward Pool** as `TIMING_DIFFERENCE` until SLA expiry, while true discrepancies produce deterministic `break_id`s that support **100% idempotent replay** and idempotent Ledger adjustments."*
