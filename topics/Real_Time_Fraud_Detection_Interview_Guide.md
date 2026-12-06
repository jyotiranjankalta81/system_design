# Real-Time Fraud Detection System — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Real-Time Fraud Detection System** end-to-end—covering **Sub-50 ms Hot-Path Scoring**, **Stream Processing with Sliding/Tumbling Velocity Windows**, **Low-Latency Rules Engine + ML Risk Score Fusion**, **Shadow Rule Testing**, **Block / Challenge / Allow Actions & Feedback Loop**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Real-time transaction scoring (`ALLOW`, `CHALLENGE`, `BLOCK`), Velocity & Behavioral Features, Deterministic Rules + ML Score Fusion, Shadow Rule Testing, Analyst/Chargeback Feedback Loop. **NFR:** `< 50 ms` `p99` hot-path SLA, `99.99%` availability, `50K–100K TPS`, idempotency, zero training-serving skew. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | Peak TPS (`50K`), Hot-path latency budget breakdown (`< 50 ms` p99), Redis/Aerospike velocity state RAM (`~15–30 GB`), Kafka/Flink stream throughput (`~100 MB/s`), immutable feature-log storage. |
| **09–13 min** | **3. Core Contracts, APIs & Data Model** | Scoring API (`POST /v1/fraud/evaluate`), integer `amount_cents` (no `float`!), Decision Action semantics (`ALLOW` / `CHALLENGE` / `BLOCK`), Rule DSL & Feedback Label schema. |
| **13–17 min** | **4. High-Level Design (HLD)** | Draw dual-path architecture: **Hot Path** (`Gateway -> Fraud Scorer -> Online Feature Store + Rules + ML Model`) + **Near-Real-Time Stream Path** (`Kafka -> Flink Velocity Windows -> Feature Store`) + **Feedback/Training Path**. |
| **17–24 min** | **5. Deep Dive #1: Velocity Feature Windows & Stream Processing** | Tumbling vs Sliding Windows (bucketed ring buffers in Redis/Flink for `O(1)` updates vs exact deques), distinct counters (HyperLogLog), impossible-travel geo-velocity, event-time watermarks & late arrivals. |
| **24–31 min** | **6. Deep Dive #2: Rules Engine + ML Fusion (Sub-50 ms SLA)** | Latency-budgeted parallel execution, short-circuiting `BLOCK`/`ALLOW` lists, declarative Rules Engine, ML GBDT inference + **strict timeout circuit-breaker fallback**, score calibration & action thresholds. |
| **31–36 min** | **7. Deep Dive #3: Shadow Testing, Feedback Loop & Drift** | **Shadow / Dark-Launch Rules** (counterfactual logging with zero blast radius), delayed chargeback labels (`T+1` to `T+90d`), **Immutable Feature Snapshot Logging** to eliminate training-serving skew. |
| **36–42 min** | **8. LLD (Low-Level Design)** | `FraudDetectionEngine`, `SlidingWindowAggregator`, `OnlineFeatureStore`, `RuleEngine` (`ACTIVE` vs `SHADOW`), `MLScorer` (with timeout fallback), `ScoreFusionPolicy`, `FeedbackLoopService` + clickable `_lld.py`. |
| **42–45 min** | **9. Ops, Edge Cases & Follow-ups** | Fail-open vs fail-closed by merchant tier, adversarial attacks, hot-key card/merchant spikes, rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Synchronous Transaction Scoring:** Evaluate every payment/checkout/transfer event in real time and return an actionable decision: **`ALLOW`**, **`CHALLENGE`** (trigger 3DS / OTP / biometric step-up), or **`BLOCK`** (hard decline), along with human-readable reason codes.
2. **Real-Time Velocity & Behavioral Features:** Maintain sliding and tumbling window aggregations per `user_id`, `card_hash`, `device_id`, and `ip_address` (e.g., `tx_count_5m`, `spend_sum_1h`, `distinct_merchants_24h`, `geo_velocity_km_h`).
3. **Hybrid Rules Engine + ML Score Fusion:** Combine deterministic compliance/fraud rules (blocklists, velocity caps, impossible travel) with a real-time ML fraud probability model.
4. **Shadow Rule & Challenger Model Testing:** Deploy candidate rules/models in **`SHADOW`** mode to measure precision, recall, and false-positive rate on live traffic without affecting customer decisions.
5. **Feedback Loop & Case Management:** Ingest step-up outcomes, human analyst review verdicts, and delayed bank chargebacks (`T+1` to `T+90` days) to retrain models and measure rule efficacy.

### Non-Functional Requirements (NFR)
1. **Strict Hot-Path Latency (`p99 < 50 ms`):** Payment gateways impose ~`100–200 ms` total auth budgets; fraud scoring must finish in **`< 50 ms` p99** (`< 20 ms` median).
2. **High Availability (`99.99%`) & Graceful Degradation:** If the ML inference service or Online Feature Store degrades, fall back seamlessly to local/cached rules within the latency budget rather than timing out checkout.
3. **Idempotent Evaluation:** Payment retries carrying the same `idempotency_key` / `transaction_id` must return the cached decision without double-counting velocity windows!
4. **Zero Training-Serving Skew:** Log the exact feature vector computed at decision time (`FeatureSnapshot`) so offline model training uses identical inputs to live inference.
5. **Exact Monetary Arithmetic:** Represent all transaction amounts and cumulative spend limits in **integer minor units (`amount_cents`)**—never `float`.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a real-time payment fraud detection platform with a sub-50 ms synchronous scoring hot path combining sliding-window velocity features, deterministic rules, and ML score fusion, plus shadow rule testing and an asynchronous chargeback feedback loop. Let's assume ~50K peak TPS and strict idempotency. Does that align with your priorities?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Throughput & Latency Budget (`< 50 ms` p99)
- **Peak Traffic:** **50,000 TPS** (average ~12K TPS; 4x Black Friday / flash-sale spike).
- **Sub-50 ms Hot-Path Latency Budget:**
  - Network + Auth + Serialization: **5 ms**
  - Parallel Online Feature Store Fetch (Redis/Aerospike): **8–12 ms**
  - Rules Engine Evaluation (in-memory AST/DAG): **< 2 ms**
  - ML Inference (XGBoost/LightGBM/ONNX in-process or gRPC): **10–15 ms** (hard timeout at **20 ms**!)
  - Async Kafka Emit (Decision + FeatureSnapshot + Shadow Logs): **< 1 ms** (non-blocking ring buffer)
  - **Total p99:** **~30–40 ms** (comfortably inside `50 ms`!).

### Velocity State & Feature Store Sizing
- **Active Entities (30-day rolling):** `100M` active cards/users, `50M` devices.
- **Bucketed Velocity Counters per Entity:** Suppose each entity tracks `12` five-minute buckets (1 hour) + `24` one-hour buckets (24 hours) + last geo `(lat, lon, ts)` $\approx$ **256 bytes/entity**.
  - Total hot RAM: $150\text{M} \times 256\text{ B} \approx \mathbf{38.4\text{ GB}}$ (easily fits across a 6–8 node Redis/Aerospike cluster with replication!).

### Event Stream & Audit Log Storage
- **Event Payload + FeatureSnapshot:** `~2 KB` per transaction.
- **Kafka Ingress/Egress:** $50{,}000 \times 2\text{ KB/s} = \mathbf{100\text{ MB/s}}$.
- **Daily Audit & Training Archive (Parquet on S3):** $1\text{B tx/day} \times 2\text{ KB} \approx 2\text{ TB/day}$ raw ($\approx$ **400 GB/day** compressed).

---

## 3. Core Contracts, APIs & Data Model (09–13 min)

### Synchronous Scoring API (`POST /v1/fraud/evaluate`)
```json
// Request
{
  "idempotency_key": "tx-9918273-attempt1",
  "transaction_id": "tx-9918273",
  "user_id": "usr_8821",
  "card_hash": "sha256:9f82a1...",
  "device_id": "dev_4419",
  "merchant_id": "mrc_electronics_01",
  "amount_cents": 249900,
  "currency": "USD",
  "lat": 37.7749,
  "lon": -122.4194,
  "timestamp_ms": 1733410000123
}

// Response (returned in < 50ms)
{
  "transaction_id": "tx-9918273",
  "action": "CHALLENGE",              // ALLOW | CHALLENGE | BLOCK
  "risk_score": 0.742,
  "reason_codes": ["RULE_IMPOSSIBLE_TRAVEL", "ML_HIGH_RISK_AMOUNT"],
  "challenge_type": "3DS_OTP",
  "model_version": "gbdt-v2026-12",
  "degraded_mode": false,
  "latency_ms": 18
}
```

### Decision Matrix & Actions
| Risk Tier | Action | Payment Flow Impact |
| :--- | :--- | :--- |
| **Hard Rule Hit / Score $\ge 0.85$** | **`BLOCK`** | Decline transaction immediately; log reason code. |
| **Medium Risk ($0.55 \le \text{Score} < 0.85$)** | **`CHALLENGE`** | Require 3DS2 / OTP / biometric step-up; if passed, feed positive signal back! |
| **Low Risk ($\text{Score} < 0.55$)** | **`ALLOW`** | Approve transaction; optionally enqueue `0.35–0.55` borderline cases for async post-auth review. |

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    PayGW["Payment / Checkout Gateway"] -->|"Sync gRPC/HTTP (<50ms SLA)"| Scorer["Fraud Scoring Service\n(Stateless Fleet)"]

    subgraph HotPath ["Synchronous Hot Path (<50ms)"]
        Scorer -->|"1. Fetch Features & Update Micro-Window"| FS[("Online Feature Store\nRedis Cluster / Aerospike")]
        Scorer -->|"2. Eval Active + Shadow Rules"| Rules["In-Memory Rules Engine\n(Snapshot Hot-Reload)"]
        Scorer -->|"3. Parallel ML Inference (20ms Cap)"| ML["ML Model Server\n(ONNX / LightGBM)"]
    end

    Scorer -->|"4. Async Emit (Non-Blocking)"| Kafka["Kafka Event Bus\n(tx_events, decisions, shadow_logs)"]

    subgraph StreamPath ["Near-Real-Time Stream Processing"]
        Kafka --> Flink["Apache Flink\n(Sliding/Tumbling Windows + Graph Features)"]
        Flink -->|"Write Updated Aggregates"| FS
    end

    subgraph FeedbackPath ["Feedback Loop & Training"]
        Kafka --> Lake[("Feature Snapshot Archive\nIceberg / Parquet")]
        Disputes["Chargebacks (T+1..90d) &\nAnalyst Labels"] --> LabelJoin["Label-Feature Joiner"]
        Lake --> LabelJoin
        LabelJoin --> Trainer["Offline Training & Shadow Calibration"]
        Trainer -.->|"Push Rules / Model Artifacts"| Scorer
    end
```

### Dual-Path Architecture Rationale (Why Both Hot Path + Flink?)
- **Why not wait for Flink on the hot path?** Kafka + Flink checkpointing adds `50–300 ms` lag—too slow for synchronous `50 ms` checkout, and Flink cannot answer a synchronous RPC directly.
- **How they work together:**
  1. **Hot Path (Sub-50 ms):** Reads pre-computed long-horizon features from Redis/Aerospike (`30d_chargeback_rate`, `24h_distinct_merchants`) AND performs **atomic sub-second updates** on short-horizon buckets (`5m_tx_count`, `1h_spend_cents`, `last_geo`) directly in Redis/local cache so burst attacks (`10 tx in 3 seconds`) are caught **immediately on tx #2**!
  2. **Stream Path (Flink):** Consumes `tx_events` from Kafka for heavy stateful aggregations (`7d/30d` rolling windows, cross-entity graph/ring features, merchant baseline drift) and writes enriched features back to the Online Feature Store.

---

## 5. Deep Dive #1: Velocity Feature Windows & Stream Processing (17–24 min)

### 5.1 Tumbling vs. Sliding Windows Without Memory Explosion
Suppose we need `tx_count_5m`, `tx_amount_sum_1h`, and `distinct_merchants_24h` across `100M` cards:
- **Naive Sliding Window (Exact Event List):** Storing every raw transaction in a `SortedSet`/`Deque` per user explodes RAM during card-testing attacks (`10,000` events/user) and makes reads `$O(N)$`.
- **Production Solution — Sub-Bucketed Ring Buffer (Fixed-Memory Sliding Window):**
  - Divide a `1-hour` window into **$B = 12$ tumbling 5-minute buckets** (or `60` one-minute buckets).
  - Each bucket stores only fixed integers: `(bucket_epoch_id, count, sum_cents)`.
  - **Write:** Compute `idx = bucket_id % B`. If `slot.bucket_id != bucket_id`, reset slot first, then increment `count += 1`, `sum_cents += amount_cents`. **$O(1)$ time, $O(B)$ bounded memory!**
  - **Read:** Sum slots whose `bucket_id > current_bucket_id - B`. Exact to within one sub-bucket granularity!
- **Distinct Cardinality (`distinct_merchants_24h`):** Use **HyperLogLog (`PFADD` / `PFCOUNT` in Redis)** — `12 KB` fixed max memory (even smaller with sparse encoding) for ~`0.8%` standard error across arbitrary cardinality!

### 5.2 Impossible Travel (Geo-Velocity) & Event-Time Handling
- Store `(last_lat, last_lon, last_ts_ms)` per `user_id` / `card_hash`.
- Compute great-circle **Haversine distance** $d$ (km) and $\Delta t = (t_{\text{now}} - t_{\text{last}})$ hours.
- If $d > 50\text{ km}$ and speed $v = d / \Delta t > 900\text{ km/h}$ (faster than commercial jet!), flag `IMPOSSIBLE_TRAVEL = true` (ignoring known VPN/datacenter edge flags if handled separately).
- **Watermarks & Out-of-Order Events (Flink):** Mobile/offline POS retries can arrive minutes late. Flink uses **event-time timestamps (`timestamp_ms`)** with bounded-out-of-orderness watermarks (e.g., `allowed_lateness = 2 min`), emitting late corrections to the Feature Store without corrupting tumbling boundaries.

---

## 6. Deep Dive #2: Rules Engine + ML Score Fusion under 50 ms (24–31 min)

```mermaid
sequenceDiagram
    autonumber
    participant GW as Payment Gateway
    participant Eng as Fraud Engine
    participant FS as Online Feature Store
    participant RE as Rules Engine (Active+Shadow)
    participant ML as ML Scorer (20ms Timeout)

    GW->>Eng: Evaluate(tx, idempotency_key)
    Eng->>Eng: Check Idempotency Cache
    Eng->>FS: Fetch & Increment Velocity Windows (8ms)
    par Parallel Evaluation
        Eng->>RE: Eval Active Rules (priority-ordered, <2ms)
        Eng->>ML: Score FeatureVector (hard 20ms timeout)
    end
    alt ML Timeout / Circuit Open
        ML-->>Eng: Fallback (None -> degraded_mode=true)
        Eng->>Eng: Policy uses Rules-Only + Conservative Threshold
    else ML Responds in Time
        ML-->>Eng: calibrated_prob (0.0 .. 1.0)
        Eng->>Eng: Fuse Active Rules + ML Score -> ALLOW/CHALLENGE/BLOCK
    end
    Eng-->>GW: Decision (< 50ms)
    Eng-)RE: Async Eval SHADOW Rules -> Log Counterfactual Diff
```

### 6.1 Declarative Rules Engine Architecture
- **Why keep Rules alongside ML?**
  1. **Zero-Day Attack Response:** Fraud ops can deploy a new rule (`block BIN 411111 + amount > $500 + device_age < 1h`) in **30 seconds** without waiting days to collect labels and retrain ML!
  2. **Regulatory / Compliance:** Sanctions/OFAC blocklists and mandatory thresholds *must* be 100% deterministic.
- **Execution Optimization:**
  - Compile rules from Control Plane JSON/DSL into an in-memory **priority-ordered AST/DAG**, swapped atomically (lock-free config reload).
  - **Short-Circuiting:** Evaluate `ALLOWLIST` / deterministic `BLOCK` rules first. If an active `BLOCK` rule fires, we can still optionally run ML/shadow async for telemetry, or return `BLOCK` immediately if latency is tight!

### 6.2 ML Risk Score Fusion & Graceful Degradation
- **Score Calibration:** Raw tree margins must be calibrated (Platt scaling / Isotonic regression) so `0.75` genuinely means ~75% fraud odds across models.
- **Fusion Policy:**
  - Any `ACTIVE` rule returning `BLOCK` $\rightarrow$ **`BLOCK`** (highest precedence).
  - Else combine ML score + `ACTIVE` `CHALLENGE` rule signals (e.g., `fused_score = max(ml_prob, rule_floor)` or weighted blend):
    - `fused_score >= block_threshold (0.85)` $\rightarrow$ `BLOCK`
    - `fused_score >= challenge_threshold (0.55)` $\rightarrow$ `CHALLENGE`
    - Else $\rightarrow$ `ALLOW`
- **Circuit Breaker on ML:** If `ml_service` exceeds its **20 ms** deadline or error rate spikes, trip a Circuit Breaker and set `degraded_mode = True`: score using **Rules + velocity heuristics** (`CHALLENGE` borderline high-value transactions rather than blindly `ALLOW`ing or `BLOCK`ing!).

---

## 7. Deep Dive #3: Shadow Rule Testing, Feedback Loop & Label Drift (31–36 min)

### 7.1 Shadow Rule Testing (Dark Launch / Champion-Challenger)
Before promoting a new rule (e.g., `tx_count_5m >= 4 -> BLOCK`), bad rules can silently decline millions in legitimate revenue!
- **Mechanism:** Rules carry `mode = ACTIVE | SHADOW`.
  - Both modes run on the exact same `FeatureVector`.
  - `ACTIVE` rules participate in the live `FraudDecision`.
  - `SHADOW` rules **never alter the live response**—their trigger outcomes (`would_action`, `rule_id`) are emitted to a `shadow_eval_log` topic.
- **Promotion Gate:** After 24–72h, join `shadow_eval_log` with actual chargeback/3DS outcomes to verify:
  - *Incremental Fraud Catch Rate* (fraud caught that production missed)
  - *False-Positive Impact* (good customers who would have been blocked).

### 7.2 The Delayed Feedback Loop & Training-Serving Skew
- **Label Delay Problem:** Unlike ad-clicks (known in 1 second), fraud labels arrive **1 to 90 days later** via bank chargebacks (`DISPUTE_FRAUD`) or 3DS/analyst verdicts (`CONFIRMED_LEGIT` / `CONFIRMED_FRAUD`).
- **Golden Rule — Never Recompute Features Retroactively for Training:**
  - If you recompute `tx_count_5m` 30 days later from a batch DB, late settlements, refunds, and timezone shifts cause **training-serving skew**, ruining model accuracy in prod!
  - **Fix:** Log the exact **`FeatureSnapshot`** (frozen feature dictionary + `transaction_id` + `timestamp_ms`) at scoring time to an immutable Iceberg/Parquet table, and left-join delayed chargeback labels by `transaction_id`!
- **Selection Bias Correction:** Transactions we `BLOCK`ed never complete, so we never observe if they would have charged back! Mitigate via controlled **exploration traffic** (send a tiny fraction of borderline blocks to `CHALLENGE` instead) and semi-supervised labeling from analyst reviews.

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class FraudDetectionEngine {
        -OnlineFeatureStore featureStore
        -RuleEngine ruleEngine
        -MLScorer mlScorer
        -ScoreFusionPolicy fusionPolicy
        -FeedbackLoopService feedbackService
        -Map~String, FraudDecision~ idempotencyCache
        +evaluate(TransactionEvent) FraudDecision
    }
    class OnlineFeatureStore {
        -Map~String, SlidingWindowCounter~ userTxWindows
        -Map~String, SlidingWindowCounter~ cardSpendWindows
        -Map~String, GeoPoint~ lastGeo
        +extractAndUpdate(TransactionEvent) FeatureSnapshot
    }
    class SlidingWindowCounter {
        -int numBuckets
        -int bucketMs
        -Bucket[] ring
        +recordAndQuery(int timestampMs, int amountCents) WindowStats
    }
    class RuleEngine {
        -List~FraudRule~ activeRules
        -List~FraudRule~ shadowRules
        +evaluateActive(TransactionEvent, FeatureSnapshot) List~RuleHit~
        +evaluateShadow(TransactionEvent, FeatureSnapshot) List~RuleHit~
    }
    class MLScorer {
        -int timeoutMs
        -CircuitBreaker breaker
        +score(FeatureSnapshot) Optional~float~
    }
    class ScoreFusionPolicy {
        +decide(activeHits, mlScore, degraded) FraudDecision
    }
    class FeedbackLoopService {
        -Map~String, EvaluationAudit~ auditLog
        +recordDecision(FeatureSnapshot, FraudDecision, shadowHits) void
        +ingestLabel(String txId, LabelType label) void
        +computeRuleMetrics(String ruleId) RuleMetrics
    }

    FraudDetectionEngine --> OnlineFeatureStore
    FraudDetectionEngine --> RuleEngine
    FraudDetectionEngine --> MLScorer
    FraudDetectionEngine --> ScoreFusionPolicy
    FraudDetectionEngine --> FeedbackLoopService
    OnlineFeatureStore --> SlidingWindowCounter
```

### Key LLD Patterns & Why They Impress Interviewers
1. **O(1) Bucketed Sliding Window (`SlidingWindowCounter`):** Fixed-size ring buffer (`num_buckets` $\times$ `bucket_ms`) computes rolling counts and integer `sum_cents` in constant time and constant memory—immune to event-list memory explosions.
2. **Idempotent Evaluation + Non-Double-Counting:** Checks `idempotency_key` *before* mutating velocity windows so payment retries never inflate `tx_count_5m` and falsely block a valid retry!
3. **Strategy + Shadow Mode Isolation (`RuleEngine`):** Clean separation between `ACTIVE` and `SHADOW` rules; shadow counterfactuals are recorded in `FeedbackLoopService` without touching production action logic.
4. **Circuit-Breaker / Timeout Fallback (`MLScorer`):** Wraps ML inference in a strict latency deadline (`timeout_ms`); on timeout or failure, degrades gracefully to rules-only fusion (`degraded_mode=True`) rather than violating the 50 ms SLA.
5. **Immutable Feature Snapshot Audit (`FeedbackLoopService`):** Binds exact scoring-time features to each `transaction_id` for skew-free delayed chargeback attribution and rule precision/recall calculation.

*(See runnable reference implementation in [real_time_fraud_detection_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/real_time_fraud_detection_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **Fail-Open vs. Fail-Closed Policy:** If the entire Fraud Engine is unreachable, **retail/low-risk merchants** typically fail-open (with post-auth async review) to protect checkout conversion, whereas **high-risk crypto/wire transfers** fail-closed or force `3DS CHALLENGE`.
- **Golden Signals & Alerting:** Track `p99_latency_ms`, `ml_timeout_rate`, `block_rate_pct` (sudden spike from 1% to 10% usually means a broken rule or bad feature deploy—auto-rollback!), `challenge_pass_rate`, and feature store cache hit/miss ratio.
- **Hot-Key Mitigation:** A massive merchant (`Amazon`) or shared corporate card can hit 10K TPS on one key. Keep **merchant-level aggregates** in Flink/local L1 micro-batches (sync to Redis every 500 ms) rather than single-key synchronous Redis `INCR` on every transaction!

### Top 10 Rapid-Fire Interview Follow-ups
1. **Why not query Postgres/Snowflake on the hot path for velocity features?**
   - OLTP/OLAP queries scanning 24h of transactions take `50–500 ms` and collapse under 50K TPS. Pre-aggregated Redis/Aerospike bucket counters + Flink streaming keep feature reads under `10 ms`.
2. **How do you prevent payment retries from triggering your own velocity rules?**
   - Deduplicate by `idempotency_key` (or `(transaction_id, attempt)`) *before* incrementing velocity counters, returning the cached `FraudDecision`.
3. **How do you handle a sudden burst of 50 transactions in 2 seconds from one stolen card?**
   - Don't wait for async Flink! Perform atomic sub-second increments on short-horizon buckets (`5m` / `1h`) synchronously in Redis (`Lua` script / pipeline) during the hot path so tx #2 sees tx #1 immediately.
4. **What happens if the ML model server spikes to 100 ms latency?**
   - Hard `20 ms` RPC deadline + Circuit Breaker. When tripped, `ScoreFusionPolicy` sets `degraded_mode=True` and relies on active rules + conservative `CHALLENGE` thresholds for high-value orders.
5. **How do you test a new aggressive rule without losing good customers?**
   - Launch it in **`SHADOW`** mode first (`RuleMode.SHADOW`), log counterfactual triggers alongside live outcomes, join with 7-day chargebacks/3DS passes, and promote to `ACTIVE` only when precision/FPR meets target.
6. **How do you prevent training-serving skew?**
   - Log the exact `FeatureSnapshot` produced during live scoring to Kafka $\rightarrow$ Iceberg/Parquet, and join delayed chargeback labels onto those immutable snapshots instead of backfilling features with batch SQL.
7. **How do you detect fraud rings (multiple fake accounts sharing one device or IP)?**
   - Compute entity-link cardinality features in Flink/Redis (`distinct_users_per_device_24h`, `distinct_cards_per_ip_1h`) using HyperLogLog or bounded sets; feed into both rules and GBDT/Graph ML features.
8. **How do you handle concept drift (fraudsters adapting)?**
   - Monitor Population Stability Index (PSI) on input features + rolling 7-day precision/recall from 3DS step-up outcomes (fast labels!) while waiting for 30–90 day chargeback labels; automate weekly/daily shadow retraining.
9. **What if a legitimate user travels internationally and triggers `IMPOSSIBLE_TRAVEL`?**
   - Avoid hard-blocking solely on IP geo-velocity (corporate VPNs/Apple Private Relay cause false positives!). Map `IMPOSSIBLE_TRAVEL` without device change to **`CHALLENGE` (3DS/OTP)** rather than `BLOCK`.
10. **How do you handle multi-currency limits in rules?**
    - Convert `amount_cents` to a canonical base currency (`usd_equiv_cents`) using a cached FX rate table (refreshed every minute) using integer fixed-point rates before updating global velocity sums or evaluating monetary thresholds.

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: our Real-Time Fraud Detection system meets a **sub-50 ms p99 SLA** using a dual-path architecture. On the synchronous hot path, incoming transactions are deduplicated by `idempotency_key`, atomically update **O(1) bucketed sliding-window velocity counters** in an Online Feature Store, and evaluate a priority-ordered **Rules Engine** in parallel with a **20 ms timeout-protected ML scorer**. Active rules and calibrated ML probabilities fuse into **`ALLOW`**, **`CHALLENGE`**, or **`BLOCK`** actions, while **`SHADOW` rules** log counterfactuals safely. Asynchronously, **Kafka + Flink** compute long-horizon and graph features, and every decision persists an **immutable FeatureSnapshot** for skew-free delayed chargeback attribution and continuous retraining."*
