# Recurring Payment System — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Recurring Payment & Subscription Billing System** (Stripe Billing / Chargebee / Spotify-scale) end-to-end—covering **Scheduling at 100M+ Scale**, **Hierarchical & Sharded Timers**, **Subscription & Invoice State Machines**, **Idempotent Billing**, **Smart Dunning Retries (Soft vs. Hard Declines)**, **Grace Periods & Webhooks**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Plans/Trials/Proration, Automated Cycle Billing, Smart Dunning Retries, Grace Periods, Signed Webhooks, Pause/Cancel. **NFR:** `100M+` active subscriptions, zero double-billing, midnight/1st-of-month spike smoothing, `99.99%` reliability, integer minor-unit math. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `100M` active subs (`~3.3M` renewals/day avg, **`20M+` on 1st of month**!), peak renewal TPS (`~2,000–5,000` TPS with jitter vs `50K+` without), DB storage (`~300 GB/yr` invoices), sharded timer memory (`~4 GB`). |
| **09–13 min** | **3. Core Contracts, APIs & Data Model** | APIs (`POST /v1/subscriptions`, `/cancel`, `/pause`, `/plans`), dual state machines (**Subscription** & **Invoice**), SQL schema with `UNIQUE (subscription_id, period_start)` + `scheduled_tasks` sharded bucket table. |
| **13–17 min** | **4. High-Level Design (HLD)** | Mermaid `flowchart TB`: `Subscription API -> Sharded Billing DB + Timer Buckets -> Lease-Based Scheduler Workers -> Billing Engine (Idempotent) -> Payment Gateway -> Outbox -> Webhook & Dunning Workers`. |
| **17–24 min** | **5. Deep Dive #1: Scheduling at Scale & Hierarchical/Sharded Timers** | Why `SELECT * WHERE next_bill_at <= NOW()` melts at 100M rows; **Sharded Time-Bucket Index** + **Hierarchical Timing Wheel**; **Lease + Fencing Token** claiming (`SKIP LOCKED`); smoothing 1st-of-month spikes with deterministic jitter & token-bucket PSP pacing. |
| **24–31 min** | **6. Deep Dive #2: Idempotent Billing & State Machines** | Dual state machines (`Subscription` vs `Invoice`), **Invoice-per-period unique constraint** + deterministic charge `idempotency_key`, handling PSP timeouts without double-charging, exact integer proration math. |
| **31–36 min** | **7. Deep Dive #3: Smart Dunning, Grace Periods & Webhooks** | Mermaid `sequenceDiagram` for Soft vs. Hard declines; Smart Retry heuristics (payday / morning issuer hours + backoff + jitter); Account Updater / Network Tokens; Grace Period entitlement checks; Outbox webhooks. |
| **36–42 min** | **8. LLD (Low-Level Design)** | Mermaid `classDiagram`: `RecurringBillingEngine`, `ShardedTimerWheel`, `Subscription`, `Invoice`, `DunningPolicy`, `BillingIdempotencyGuard`, `WebhookOutbox` + link to `recurring_payment_system_lld.py`. |
| **42–45 min** | **9. Ops, Edge Cases & Follow-ups** | Jan 31 -> Feb 28 calendar-anchor math, DST/UTC normalization, split-brain timer workers, and top 10 rapid-fire interview follow-ups. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Subscription Lifecycle & Proration:** Create, upgrade/downgrade (with integer minor-unit proration), pause/resume, trial periods, and cancel (immediate vs. `cancel_at_period_end`).
2. **Automated Periodic Billing:** Renew monthly/annual subscriptions automatically at scale (`100M+` active subscribers) with strict **at-most-once charge** guarantees.
3. **Smart Dunning & Decline Handling:** Differentiate **Hard Declines** (stolen card, closed account $\rightarrow$ stop immediately) from **Soft Declines** (insufficient funds, issuer timeout $\rightarrow$ schedule intelligent retries tuned by failure code & payday timing).
4. **Grace Periods & Entitlement Control:** Allow configurable grace periods during `PAST_DUE` retries before transitioning to `UNPAID`/`CANCELED` and revoking product access.
5. **Reliable Webhooks:** Emit HMAC-SHA256 signed lifecycle webhooks (`invoice.created`, `invoice.paid`, `invoice.payment_failed`, `subscription.past_due`, `subscription.unpaid`) via Transactional Outbox.

### Non-Functional Requirements (NFR)
1. **Zero Double-Billing:** Duplicate cron triggers, worker crashes, or network timeouts must **never** charge a subscriber twice for the same billing period.
2. **Spike Resilience:** Smooth massive temporal skew (e.g., **1st of the month at 00:00 UTC**, where 5–10x normal renewals fall due simultaneously) without overwhelming Payment Gateways or card-issuer rate limits.
3. **Exact Integer Math:** Store all prices, prorations, taxes, and discounts as integer minor units (`cents`/`paise`) with deterministic remainder handling—**never `float`**.
4. **High Availability (`99.99%`) & Horizontal Scalability:** Sharded timers and stateless billing workers scale linearly with subscriber growth.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a Recurring Payment System supporting 100M+ subscriptions, focusing on sharded/hierarchical scheduling at scale, idempotent invoice-driven billing, subscription/invoice state machines, smart dunning retries with grace periods, and signed webhooks—assuming we delegate raw card charging to a Payment Gateway. Does that match your priorities?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Volume & Spike Math
- **Active Subscriptions:** **100M** monthly/annual subscriptions.
- **Average Daily Renewals:** $100\text{M} / 30 \approx \mathbf{3.3\text{M\ renewals/day}}$ ($\approx 38$ avg TPS).
- **1st-of-Month Skew (Real-World Trap!):** Many B2B/SaaS & rent subscriptions anchor to the 1st of the month $\rightarrow$ up to **15–20M renewals on the 1st**, and without jitter, most fire at `00:00 UTC`!
  - **Without smoothing** (5-minute burst): $20\text{M} / 300\text{s} \approx \mathbf{66{,}666\text{ TPS}}$ (melts downstream PSPs!).
  - **With deterministic jitter** spread across a 4-hour billing window (`00:00–04:00 UTC`): $20\text{M} / 14{,}400\text{s} \approx \mathbf{1{,}388\text{ TPS}}$ (plus ~15% dunning retries $\approx \mathbf{1{,}600\text{–}2{,}000\text{ peak TPS}}$)—completely manageable!

### Storage & Timer Memory
- **Subscription Row (`~400 B`):** `100M` $\times$ `400 B` = **~40 GB** (easily sharded across 8–16 PostgreSQL shards by `customer_id` or `subscription_id`).
- **Invoices & Attempts (`~600 B/cycle`):** `100M/mo` $\times$ `12` $\times$ `600 B` $\approx \mathbf{720\text{ GB/year}}$.
- **Sharded Timer Index (Next 24h Window):** `~5M–20M` upcoming triggers $\times$ `128 B` = **~0.6–2.5 GB RAM** in a sharded Timing Wheel / Redis ZSET / partitioned DB table.

---

## 3. Core Contracts, APIs & Data Model (09–13 min)

### Core APIs
- `POST /v1/subscriptions` (`Idempotency-Key`): `{ "customer_id": "cus_1", "plan_id": "pro_monthly", "amount_minor": 1999, "currency": "USD", "trial_days": 14, "grace_period_days": 7 }`
- `POST /v1/subscriptions/{sub_id}/change_plan`: Upgrade/downgrade with immediate integer proration.
- `POST /v1/subscriptions/{sub_id}/cancel`: `{ "at_period_end": true }`
- `POST /v1/subscriptions/{sub_id}/pause` / `resume`

### Dual State Machines (Keep Subscription State Separate from Invoice State!)
**1. Subscription State Machine:**
```
TRIALING ──(trial ends, paid)──► ACTIVE ──(cycle due, soft fail)──► PAST_DUE (Grace Period)
   │                                │                                    │          │
   └──(trial ends, fail)────────────┼────────────────────────────────────┘          │
                                    ▼                                               ▼
                                 PAUSED / CANCELED                          UNPAID / CANCELED
```
**2. Invoice State Machine:**
```
DRAFT ──(finalize)──► OPEN ──(charge attempt)──► PAYMENT_PENDING ──(success)──► PAID
                       │                                │
                       ▼                                ├──(soft decline)──► OPEN (await dunning retry)
                     VOID                               └──(hard decline / retries exhausted)──► UNCOLLECTIBLE
```

### Core SQL Schema (Idempotency by Schema!)
```sql
CREATE TABLE subscriptions (
    sub_id              VARCHAR(36) PRIMARY KEY,
    customer_id         VARCHAR(36) NOT NULL,
    plan_id             VARCHAR(36) NOT NULL,
    unit_amount_minor   BIGINT NOT NULL,
    currency            CHAR(3) NOT NULL,
    anchor_day          SMALLINT NOT NULL,      -- Original billing day (e.g. 31)
    status              VARCHAR(20) NOT NULL,   -- TRIALING | ACTIVE | PAST_DUE | UNPAID | PAUSED | CANCELED
    current_period_start BIGINT NOT NULL,       -- UTC epoch seconds
    current_period_end   BIGINT NOT NULL,
    grace_until_ts      BIGINT,
    cancel_at_period_end BOOLEAN NOT NULL DEFAULT FALSE,
    version             INT NOT NULL DEFAULT 1
);

CREATE TABLE invoices (
    invoice_id          VARCHAR(36) PRIMARY KEY,
    sub_id              VARCHAR(36) NOT NULL,
    period_start        BIGINT NOT NULL,
    period_end          BIGINT NOT NULL,
    amount_due_minor    BIGINT NOT NULL,
    status              VARCHAR(20) NOT NULL,   -- DRAFT | OPEN | PAYMENT_PENDING | PAID | UNCOLLECTIBLE | VOID
    attempt_count       INT NOT NULL DEFAULT 0,
    next_retry_at       BIGINT,
    UNIQUE (sub_id, period_start)               -- HARD DB GUARD against duplicate cycle invoices!
);

CREATE TABLE scheduled_billing_timers (
    shard_id            SMALLINT NOT NULL,      -- hash(sub_id) % NUM_SHARDS
    bucket_minute       BIGINT NOT NULL,        -- floor(fire_at_ts / 60)
    fire_at_ts          BIGINT NOT NULL,
    sub_id              VARCHAR(36) NOT NULL,
    task_type           VARCHAR(20) NOT NULL,   -- RENEWAL | DUNNING_RETRY | GRACE_EXPIRY
    lease_owner         VARCHAR(64),
    lease_until_ts      BIGINT,
    fencing_token       BIGINT NOT NULL DEFAULT 0,
    status              VARCHAR(16) NOT NULL,   -- PENDING | LEASED | DONE
    PRIMARY KEY (shard_id, bucket_minute, sub_id, task_type)
);
```

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    Client["Merchant / Customer Portal"] -->|"REST + Idempotency-Key"| SubAPI["Subscription API Service"]
    SubAPI --> SubDB[("Sharded Subscription & Invoice DB\n(UNIQUE sub_id + period_start)")]

    subgraph SchedulerTier ["Sharded Hierarchical Timer Tier"]
        TimerBuckets[("Sharded Timer Store\n(shard_id, bucket_minute)")]
        TimerWheel["Hierarchical Timing Wheel\n(In-Memory Worker Dispatch)"]
        TimerBuckets -->|"Range Scan Current Bucket\n+ Lease / Fencing Token"| TimerWheel
    end

    SubDB <-->|"Enqueue Next Renewal /\nDunning Timer"| TimerBuckets
    TimerWheel -->|"Sharded Topic / Worker Pool\n(Rate-Smoothed)"| BillingWorker["Idempotent Billing Worker"]

    BillingWorker <-->|"Acquire Invoice + Charge\n(sub_id:period_start:attempt)"| SubDB
    BillingWorker -->|"Charge w/ Idempotency-Key"| Gateway["Payment Gateway\n(Auth/Capture + Network Tokens)"]
    Gateway -->|"Result (Paid / Soft / Hard)"| BillingWorker

    BillingWorker -->|"Soft Decline"| Dunning["Smart Dunning Engine\n(Payday/Backoff + Account Updater)"]
    Dunning -->|"Schedule Retry Timer"| TimerBuckets

    SubDB -->|"Transactional Outbox"| Relay["Outbox Relay -> Kafka"]
    Relay --> WebhookSvc["Webhook Dispatcher\n(HMAC-SHA256 + Retries)"]
    WebhookSvc -->|"Signed Events"| Client
```

### End-to-End Renewal Lifecycle
1. **Timer Scheduling:** When a subscription activates (`current_period_end = T`), the system adds a deterministic jitter (`hash(sub_id) % 14400s` inside off-peak window) and writes a timer into `(shard_id, bucket_minute)` in the **Sharded Timer Store**.
2. **Hierarchical Dispatch:** Worker nodes own disjoint shards (`shard 0..63`). Every minute, each worker scans only its shard's current `bucket_minute`, loads timers into an in-memory **Hierarchical Timing Wheel** (second-level ticks), and claims tasks via **Lease + Fencing Token**.
3. **Idempotent Invoice Creation:** Billing Worker opens a DB transaction and executes `INSERT INTO invoices ... ON CONFLICT (sub_id, period_start) DO NOTHING`—guaranteeing **at most one invoice** per billing cycle even if two workers wake up!
4. **Idempotent Payment Execution:** Worker transitions Invoice `OPEN -> PAYMENT_PENDING`, derives deterministic charge key `inv_{invoice_id}:attempt_{n}`, and calls the **Payment Gateway** (with DB lock released!).
5. **Outcome Branching:**
   - **Paid:** Invoice $\rightarrow$ `PAID`; Subscription advances `(period_start, period_end)` and schedules next month's timer; Outbox emits `invoice.paid`.
   - **Soft Decline:** Invoice returns to `OPEN`; Subscription enters `PAST_DUE` (setting `grace_until_ts` on first failure); **Smart Dunning Engine** schedules next retry timer.
   - **Hard Decline / Exhausted Retries / Grace Expired:** Invoice $\rightarrow$ `UNCOLLECTIBLE`; Subscription $\rightarrow$ `UNPAID` (or `CANCELED`), revoking entitlement and emitting `subscription.unpaid`.

---

## 5. Deep Dive #1: Scheduling at Scale & Hierarchical/Sharded Timers (17–24 min)

### 5.1 Why Naive DB Cron Fails at 100M Subscriptions
- A naive query `SELECT * FROM subscriptions WHERE next_bill_at <= NOW() LIMIT 1000` causes **B-tree index range-scan contention**, massive deadlocks among polling workers, and stalls when `20M` rows become due at `00:00 UTC` on the 1st of the month.

### 5.2 Sharded Time-Bucket Store + Hierarchical Timing Wheel
1. **Two-Level Storage Partitioning (`shard_id`, `bucket_minute`):**
   - Partition timers by `shard_id = hash(sub_id) % 64` (distributes writes & reads evenly across DB shards / Redis partitions).
   - Within each shard, cluster rows by `bucket_minute = fire_at_ts // 60`. Polling only reads **one tiny 1-minute bucket** (`O(due_in_this_minute)`), never scanning the 100M subscription table!
2. **In-Memory Hierarchical Timing Wheel (Kafka/Netty Style):**
   - Each shard worker prefetches the next `5–15` minutes into a **Hierarchical Timing Wheel** (`Wheel 0`: 60 buckets $\times$ 1s; `Wheel 1`: 60 buckets $\times$ 1m; `Wheel 2`: 24 buckets $\times$ 1h).
   - **Why Timing Wheel over Priority Queue (`heapq`)?** `heapq` is $O(\log N)$ per insert/pop (`20M` items $\rightarrow$ slow pointer-chasing); a **Timing Wheel** is **$O(1)$** insert, **$O(1)$** cancel, and **$O(1)$** tick advance!
3. **Leasing + Fencing Tokens (Preventing Zombie Worker Double-Execution):**
   - When Worker A claims a due timer, it atomically increments `fencing_token += 1` and sets `lease_until_ts = now + 60s`.
   - If Worker A pauses (GC/network hang) and Worker B reclaims the expired lease (`fencing_token = 2`), any late write from Worker A carrying `fencing_token = 1` is **rejected** by the DB (`WHERE fencing_token = 1`)!
4. **Spike Smoothing (1st-of-Month Herd Control):**
   - Add deterministic per-subscriber jitter `offset = hash(sub_id) % 14400` (spreads `00:00 UTC` across 4 hours) AND wrap worker dispatch in a **Token Bucket rate limiter** matching downstream PSP capacity.

---

## 6. Deep Dive #2: Idempotent Billing & State Machines (24–31 min)

### 6.1 Three Guarantees Preventing Double-Billing
1. **Cycle Uniqueness at DB Level:** `UNIQUE (sub_id, period_start)` on `invoices` guarantees two workers cannot create two invoices for Alice's December cycle.
2. **Attempt Monotonicity (`attempt_count` + `PAYMENT_PENDING` Lock):** Before calling the Payment Gateway, the worker atomically sets `status = 'PAYMENT_PENDING'` and increments `attempt_count` (`WHERE status = 'OPEN'`). A concurrent worker sees `PAYMENT_PENDING` and exits!
3. **Deterministic Payment Gateway Idempotency Key:** Pass `idempotency_key = f"inv_{invoice_id}:att_{attempt_count}"` to the Payment Gateway. If the billing worker crashes right after the gateway charges the card, recovery replays the exact same `idempotency_key`—receiving the cached charge result instead of charging again!

### 6.2 Exact Integer Proration Math (Upgrade / Downgrade Mid-Cycle)
- **Never use floats** (`19.99 * 13 / 30 = 8.662333...`)!
- Formula in minor units (`int` cents) using **round-half-up / deterministic floor**:
  - Unused credit on old plan: $\text{unused} = (\text{old\_amount} \times \text{remaining\_sec}) \mathbin{//} \text{total\_period\_sec}$
  - Cost of new plan for remaining time: $\text{new\_cost} = (\text{new\_amount} \times \text{remaining\_sec}) \mathbin{//} \text{total\_period\_sec}$
  - Net proration delta: $\Delta = \text{new\_cost} - \text{unused}$ (if $\Delta > 0$, bill immediately or add to next invoice; if $\Delta < 0$, record as `customer_credit_balance_minor` applied automatically to future invoices!).

---

## 7. Deep Dive #3: Smart Dunning, Grace Periods & Webhooks (31–36 min)

```mermaid
sequenceDiagram
    autonumber
    participant TW as Sharded Timer Wheel
    participant BW as Billing Worker
    participant GW as Payment Gateway
    participant DUN as Smart Dunning Engine
    participant OUT as Outbox -> Webhook

    TW->>BW: Fire RENEWAL(sub_1, period_dec)
    BW->>BW: Create/Lock Invoice(OPEN -> PAYMENT_PENDING)
    BW->>GW: Charge(idem_key="inv_1:att_1", 1999 cents)
    alt Soft Decline (INSUFFICIENT_FUNDS)
        GW-->>BW: DECLINED (soft=true, code=INSUFFICIENT_FUNDS)
        BW->>BW: Invoice->OPEN, Sub->PAST_DUE (grace_until = now + 7d)
        BW->>DUN: Compute next retry (e.g., +2d @ 09:00 local payday)
        DUN->>TW: Schedule DUNNING_RETRY timer
        BW->>OUT: Emit invoice.payment_failed + subscription.past_due
    else Hard Decline (STOLEN_CARD / INVALID_ACCOUNT)
        GW-->>BW: DECLINED (soft=false, code=STOLEN_CARD)
        BW->>BW: Stop retries! Invoice->UNCOLLECTIBLE, Sub->UNPAID
        BW->>OUT: Emit invoice.payment_failed (action_required)
    end
```

### Smart Dunning Heuristics (What Separates Staff-Level Answers!)
- **Hard Declines (Stop Immediately — Retrying Hurts Auth Rates & Triggers Card-Network Fines!):**
  - `STOLEN_CARD`, `LOST_CARD`, `FRAUDULENT`, `INVALID_ACCOUNT`, `CURRENCY_NOT_SUPPORTED`, `PICKUP_CARD`.
  - Action: Mark invoice `UNCOLLECTIBLE`, transition subscription immediately (or trigger **Account Updater** email to customer to update card), emit `customer.payment_method_required`.
- **Soft Declines (Smart Retry Schedule):**
  - `INSUFFICIENT_FUNDS`, `ISSUER_TIMEOUT`, `PROCESSING_ERROR`, `EXCEEDS_WITHDRAWAL_LIMIT`.
  - **Naive Retry:** Fixed every 24h (`+1d, +2d, +3d`) $\rightarrow$ fails repeatedly on the same empty balance!
  - **Smart Dunning:**
    1. *Failure-specific timing:* For `ISSUER_TIMEOUT`, retry quickly (`+15 min` with jitter). For `INSUFFICIENT_FUNDS`, shift retries toward **payday dates (1st / 15th / Friday)** and **08:00–10:00 AM customer local time** (higher bank balances, higher issuer approval!).
    2. *Card Network Retry Caps:* Visa/Mastercard penalize merchants retrying the same declined card $> 15$ times in 30 days $\rightarrow$ hard-cap retries (e.g., max 4 retries over 7 days).
    3. *Network Tokenization & Account Updater:* Before retrying `EXPIRED_CARD`, query Visa/Mastercard **Account Updater** to silently fetch the customer's newly reissued card expiry/PAN token!

### Grace Periods & Entitlement Consistency
- While `status == PAST_DUE` and `now < grace_until_ts`, the customer **retains product access** (`has_entitlement == True`) while Smart Dunning recovers ~40–60% of soft-declined revenue invisibly.
- Schedule a dedicated **`GRACE_EXPIRY` timer** at `grace_until_ts`. When it fires—if the invoice is still unpaid—transition `PAST_DUE -> UNPAID` (or `CANCELED`), emit `subscription.unpaid` webhook, and revoke access.

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class RecurringBillingEngine {
        -ShardedTimerWheel scheduler
        -DunningPolicy dunningPolicy
        -PaymentClient paymentClient
        -OutboxStore outbox
        +createSubscription(CreateSubReq) Subscription
        +changePlanWithProration(subId, newPlanId, newAmountMinor, now) Invoice
        +tick(nowTs) int
        +processDueTask(TimerTask) void
    }
    class ShardedTimerWheel {
        -int numShards
        -Map~int, List~TimerTask~~ buckets
        +schedule(task) void
        +cancelSubTimers(subId) void
        +claimDueTasks(nowTs, workerId, leaseSec) List~TimerTask~
    }
    class Subscription {
        +String subId
        +SubscriptionStatus status
        +int unitAmountMinor
        +int creditBalanceMinor
        +int anchorDay
        +int currentPeriodStart
        +int currentPeriodEnd
        +int graceUntilTs
        +hasEntitlement(nowTs) bool
    }
    class Invoice {
        +String invoiceId
        +String subId
        +int periodStart
        +int amountDueMinor
        +InvoiceStatus status
        +int attemptCount
    }
    class DunningPolicy {
        +classifyDecline(code) DeclineType
        +nextRetryTs(attemptCount, code, nowTs) Optional~int~
    }

    RecurringBillingEngine --> ShardedTimerWheel
    RecurringBillingEngine --> DunningPolicy
    RecurringBillingEngine --> Subscription
    RecurringBillingEngine --> Invoice
```

### Key LLD Patterns & Why They Impress Interviewers
1. **Sharded Hierarchical Timer (`ShardedTimerWheel`):** Buckets future tasks by `(shard_id, bucket_minute)` and claims due tasks with **leases + fencing tokens**, preventing concurrent timer workers from double-firing.
2. **Idempotent Invoice-First Billing (`UNIQUE (sub_id, period_start)`):** Invoices are created/locked *before* calling the gateway, using deterministic `idempotency_key = f"inv_{invoice_id}:att_{attempt_count}"`.
3. **Strategy Pattern (`DunningPolicy`):** Cleanly separates Hard vs. Soft decline classification, failure-code-aware retry delays (`ISSUER_TIMEOUT` vs `INSUFFICIENT_FUNDS`), jitter, and max-attempt caps.
4. **Calendar-Anchor Date Arithmetic (`add_billing_months`):** Preserves `anchor_day = 31` across short months (`Jan 31 -> Feb 28 -> Mar 31`, not `Mar 28`!).
5. **Integer Proration + Credit Balance + Outbox Webhooks:** Exact integer minor-unit proration with automatic credit carryover and HMAC-SHA256 signed webhooks.

*(See runnable reference implementation in [recurring_payment_system_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/recurring_payment_system_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **Calendar Anchor Drift Bug (Classic Edge Case!):** If Alice subscribes on **Jan 31**, February bills on **Feb 28** (or 29). March **must** bill on **Mar 31**, not Mar 28! Always store `anchor_day = 31` on the subscription and compute `min(anchor_day, days_in_month)` each cycle.
- **Timezone & DST:** Store all timestamps as **UTC epoch seconds** (`BIGINT`), and apply customer local-time rules (e.g., `09:00 AM` smart retry) only when computing the next `fire_at_ts`.
- **Golden Signals:** Monitor **Schedule Lag** (`now - fire_at_ts` p99), **Involuntary Churn Rate** (unrecovered `PAST_DUE -> UNPAID`), **Dunning Recovery Rate**, and **Zero Duplicate Invoices/Period**.

### Top 10 Rapid-Fire Interview Follow-ups
1. **What happens if 10M subscriptions all renew at midnight on the 1st of the month?**
   - Apply deterministic per-subscription jitter (`hash(sub_id) % 14400s`) across a 4-hour billing window and enforce a Token Bucket rate limiter at the Billing Worker tier so downstream PSPs/issuers are never flooded.
2. **How do you prevent two scheduler workers from charging the same subscription twice?**
   - Three layers: (a) Sharded timer ownership + atomic **lease with fencing token**; (b) `UNIQUE (sub_id, period_start)` on `invoices` + `PAYMENT_PENDING` state lock; (c) deterministic `idempotency_key` sent to the Payment Gateway.
3. **Why separate `Subscription` state from `Invoice` state?**
   - One subscription generates *many* invoices over its lifetime, plus one-off proration invoices. Keeping `Invoice` (`DRAFT/OPEN/PAID/UNCOLLECTIBLE`) separate from `Subscription` (`TRIALING/ACTIVE/PAST_DUE/UNPAID`) keeps retry counts, credits, and accounting cleanly isolated per cycle.
4. **How do you decide when to retry a failed payment vs. give up immediately?**
   - Classify PSP response codes into **Hard Declines** (`STOLEN_CARD`, `INVALID_ACCOUNT` $\rightarrow$ stop immediately, avoid Visa/MC excessive-retry penalties!) vs. **Soft Declines** (`INSUFFICIENT_FUNDS` $\rightarrow$ smart dunning schedule aligned to morning/payday windows; `ISSUER_TIMEOUT` $\rightarrow$ quick 15m retry).
5. **What if a customer cancels their subscription *while* it is in `PAST_DUE` grace period?**
   - Immediately cancel any pending `DUNNING_RETRY` / `GRACE_EXPIRY` timers (`cancelSubTimers`), mark subscription `CANCELED` (or `cancel_at_period_end`), and void any uncollected `OPEN` retry invoice if merchant policy forgives grace-period debt.
6. **What if the Payment Gateway times out during a renewal charge?**
   - Never immediately schedule a fresh charge with a new idempotency key! Leave the invoice in `PAYMENT_PENDING`, and let a recovery task query/replay with the **exact same `idempotency_key`** (`inv_123:att_1`) so the gateway resolves whether the charge succeeded.
7. **How do you handle a user changing plans mid-cycle (e.g., \$10/mo $\rightarrow$ \$30/mo on day 15)?**
   - Compute exact integer minor-unit proration for remaining seconds (`unused_old` vs `cost_new`). Charge the positive delta immediately (or add as an invoice line item on next cycle); store negative downgrade deltas in `customer_credit_balance_minor`.
8. **How do you handle expired credit cards without losing subscribers?**
   - Integrate **Network Tokenization** (Visa VTS / Mastercard MDES) and **Account Updater** batch/real-time APIs so card networks push refreshed PAN/expiry tokens automatically before `EXPIRED_CARD` failures occur.
9. **How do you avoid a `cron` job scanning a 100M-row subscriptions table every minute?**
   - Never scan `subscriptions` by `next_bill_at`! Write explicit timer events into a **sharded time-bucket table** `(shard_id, bucket_minute)` and prefetch upcoming buckets into an in-memory **Hierarchical Timing Wheel** ($O(1)$ per tick).
10. **What if a webhook consumer is down for 6 hours?**
    - Outbox Relay publishes to Kafka cleanly; the Webhook Dispatcher retries per-merchant with exponential backoff + jitter (up to 72h) and isolates slow endpoints via per-merchant queues/circuit breakers so other merchants' webhooks arrive in `< 1s`.

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: to bill **100M+ subscriptions** without midnight stampedes or double-charges, we replace full-table scans with a **Sharded Time-Bucket Store + in-memory Hierarchical Timing Wheel**, claiming tasks via **leases and fencing tokens** and smoothing 1st-of-month spikes with deterministic jitter. Billing is strictly **idempotent** at three layers: `UNIQUE (sub_id, period_start)` on `invoices`, an atomic `PAYMENT_PENDING` lock, and a deterministic `inv_{id}:att_{n}` idempotency key to the Payment Gateway. Failed charges enter a **Smart Dunning** state machine—stopping immediately on **Hard Declines**, scheduling intelligent payday-aware retries during a configurable **Grace Period** on **Soft Declines**, and emitting **HMAC-SHA256 signed webhooks** via a **Transactional Outbox**."*
