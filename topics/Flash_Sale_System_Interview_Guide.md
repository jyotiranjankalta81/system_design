# Flash Sale System (Traffic Spikes & Zero Overselling) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can lead a 45-minute System Design interview for a **Flash Sale System (e.g., 10M users competing for 10,000 iPhones at 12:00:00 sharp)** from scratch—covering **HLD**, **Traffic Funneling & Edge Shedding**, **Waiting Room / Token Gate**, **Redis Atomic Lua Stock Decrement vs DB Bottlenecks**, **Bot Mitigation**, **Async Order Hydration**, and **clean LLD**—without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Framing** | Functional (`browse countdown`, `join sale`, `claim/purchase 1 unit`, `checkout`, `unpaid expiry recycle`), Non-functional (**100x-1000x instantaneous spike** at `t=0`, **zero overselling**, **isolated blast radius** so normal e-commerce stays up, fairness/anti-bot), **Why normal DB checkout melts**. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `10M` waiting users, `10,000` units, `1M–3M` peak QPS hitting edge at `t=0`, `99.9%` shed before checkout, `~10,000` winning claims -> async queue (`~1k` DB writes/sec), Redis & CDN sizing. |
| **09–13 min** | **3. API Design & Data Model** | APIs (`GET /sale/meta`, `POST /sale/token`, `POST /sale/claim`, `GET /sale/status/{claim_id}`), Redis keys (`stock`, `claimed_users`, `sale_tokens`, `claim_ttl_zset`), SQL `flash_orders` table. |
| **13–19 min** | **4. High-Level Architecture** | 5-Layer Funnel: CDN Static Sale Page -> Edge Rate Limit + Bot Check -> Virtual Waiting Room / Sale Token -> Redis Cluster (Atomic Lua Stock Gate) -> Kafka -> Async Order/Payment Workers. |
| **19–27 min** | **5. Deep Dive #1: Surviving the `t=0` Tsunami (Traffic Shedding Funnel)** | Why static countdown pages go to CDN (`0` origin hits), **URL Tokenization / Dynamic Buy Link** (blocks pre-sale scripts), **Virtual Waiting Room / Probabilistic Admission** (`token_bucket`), **Fast-Fail Sold-Out Flag in App RAM**. |
| **27–35 min** | **6. Deep Dive #2: Zero Overselling at 1M QPS (Redis Lua vs DB)** | Why `SQL UPDATE` collapses at `500 TPS` (row-lock queue), **Atomic Redis Lua Script** (checks `sold_out`, `per_user_limit`, `stock >= qty`, decrements + records `user_id` in 1 atomic operation), **Sharded Redis Buckets** (`sale:123:shard_0..15`), **Redis Crash / Reconciliation Safety**. |
| **35–38 min** | **7. Deep Dive #3: Unpaid Claim Expiry, Fairness & Blast Radius Isolation** | Returning unpaid `10-min` holds back to Redis stock pool via Delay Queue/ZSET, **Bulkhead Isolation** (separate DB/Redis/pods from main store), Bot defense (CAPTCHA/PoW + device fingerprint + per-user `SADD`). |
| **38–43 min** | **8. LLD (Low-Level Design)** | Class diagram, `FlashSaleFunnel`, `AdmissionController` (rate limit + waiting room + sold-out circuit breaker), `AtomicStockGate` (sharded buckets + per-user idempotency), `ClaimExpiryReaper`, `AsyncOrderWorker`. |
| **43–45 min** | **9. Edge Cases & Rapid-Fire Q&A** | Redis primary crashes right after decrement, user claims then never pays, clock skew on `t=0` countdown, Redis bucket fragmentation on last 5 units, duplicate click on "Buy Now". |

---

## 1. Requirements & Core Framing (00–05 min)

### Functional Requirements (FR)
1. **Sale Page & Countdown:** Millions of users view the flash sale page before `t = 0` (`start_time`) without overloading backend databases.
2. **Dynamic Sale Activation & Anti-Sniping:** The "Buy Now" endpoint cannot be guessed or pre-scripted before `t = 0`.
3. **Atomic Claim (`Buy Now`):** At `t >= start_time`, eligible users claim at most `max_per_user` (typically `1` unit). Winning users get a `claim_token` (`10 min` TTL) to complete payment.
4. **Async Order & Payment Processing:** Winners smoothly complete payment without crashing the Order/Payment DBs; unpaid claims expire and **re-enter the available pool**.
5. **Graceful Sold-Out Handling:** The instant stock hits `0`, millions of losing requests fail fast (`410 Gone / SOLD_OUT`) at the edge in `< 5 ms`.

### Non-Functional Requirements (NFR)
1. **Extreme Burst Tolerance:** Survive `100x–1,000x` traffic spikes (`1M+ QPS` at `t=0`) when `99.9%` of users will NOT win an item.
2. **Zero Overselling (Hard Invariant):** If `stock = 10,000`, at most `10,000` active claims + paid orders can ever exist simultaneously.
3. **Blast Radius Isolation (Bulkhead):** Even if the Flash Sale system experiences extreme load, the rest of the e-commerce platform (search, normal cart, checkout) MUST remain 100% unaffected!
4. **Fairness & Anti-Bot Protection:** Enforce 1 unit per verified user/account, rate-limit scrapers, and block pre-`t=0` checkout calls.

> **Interview Tip — Open With the Funnel Principle:**
> *"A Flash Sale is fundamentally a **funnel problem**: 10,000,000 requests enter at the top, only 10,000 items exist, and a relational DB row lock can only process ~500 writes/sec. So our architecture must shed 99.9% of traffic in static CDNs, Edge Gates, and in-memory Redis Lua scripts before a single row ever touches the Order SQL Database!"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

1. **Supply vs. Demand:**
   - Supply: `10,000` iPhones. Demand: `10,000,000` concurrent users hitting "Buy" at `12:00:00`.
2. **Traffic Funnel Math:**
   - **Layer 1 (CDN / Static Page):** `10M` page loads + countdown polling $\to$ **100% served by CloudFront/Cloudflare** (`0` origin QPS!).
   - **Layer 2 (API Edge + Waiting Room):** At `t=0`, assume `2M` requests/sec hit `/sale/claim`. Edge rate limiting + bot filter + virtual waiting room queues/sheds `90%` $\to$ **`200k QPS`** reach Flash Sale Gate.
   - **Layer 3 (In-Memory Sold-Out Flag + Redis Lua):**
     - First `10,000` valid requests succeed in Redis (`~100k ops/sec` across a 16-shard Redis Cluster = trivial).
     - The millisecond stock hits `0`, servers flip an in-process boolean `is_sold_out = True` (`500ms` cache) $\to$ remaining `190k QPS` rejected in **application RAM** (`0` Redis calls, `0` DB calls!).
   - **Layer 4 (Kafka -> Order/Payment Workers):** Only **`10,000` winning claims** enter Kafka $\to$ drained smoothly at **`1,000 orders/sec`** over 10 seconds to SQL/Payment!
3. **Redis Memory:**
   - `10,000` claimed `user_id`s in Redis Set/Hash + claim records $\approx \mathbf{5\text{ MB}}$! Memory is tiny; **CPU/network concurrency** is the only bottleneck.

---

## 3. API Design & Data Model (09–13 min)

### Core APIs

```http
# 1. Static Sale Metadata (CDN cached, Cache-Control: max-age=5, + dynamic start_token at t=0)
GET /v1/flash-sales/{sale_id}/meta
  -> 200 { sale_id, title, start_time_ms, server_time_ms, status: "UPCOMING|LIVE|SOLD_OUT", dynamic_path_token? }

# 2. Request Sale Entry / Claim (Requires signed dynamic_path_token + user auth + Idempotency-Key)
POST /v1/flash-sales/{sale_id}/claim/{dynamic_path_token}
  Headers: Authorization: Bearer <jwt>, Idempotency-Key: <uuid>
  -> 202 Accepted { claim_id, status: "CLAIMED_PENDING_PAYMENT", payment_url, expires_at_ms }
  # OR 429 QUEUED / RETRY_AFTER (Waiting Room)
  # OR 410 GONE { status: "SOLD_OUT" }
  # OR 409 CONFLICT { status: "ALREADY_CLAIMED" }

# 3. Poll Async Order Hydration Status (Client polls or uses SSE/WebSocket)
GET /v1/flash-sales/claims/{claim_id}
  -> 200 { claim_id, status: "PENDING_ORDER | AWAITING_PAYMENT | PAID | EXPIRED", order_id? }
```

### Redis Keys & SQL Schema

```text
# Redis (Sharded across K buckets: shard = 0..15 for hot sales)
sale:{sale_id}:shard:{k}:stock     -> INTEGER (e.g., 625)
sale:{sale_id}:users              -> SET / HASH of user_id (enforces max 1 per user; partitioned by sale_id or Bloom+Hash)
sale:{sale_id}:claims:expiry_zset -> ZSET (member=claim_id:shard_k, score=expires_at_ms)

# Dedicated Isolated Flash-Sale SQL DB (Bulkhead from main store!)
flash_orders (
    claim_id      VARCHAR(64) PRIMARY KEY,
    sale_id       VARCHAR(64) NOT NULL,
    user_id       VARCHAR(64) NOT NULL,
    shard_id      INT NOT NULL,
    status        VARCHAR(24) NOT NULL, -- AWAITING_PAYMENT | PAID | EXPIRED | CANCELLED
    expires_at_ms BIGINT NOT NULL,
    UNIQUE (sale_id, user_id)           -- Hard DB-level backstop against duplicate user orders!
);
```

---

## 4. High-Level Architecture (13–19 min)

```mermaid
flowchart TB
    Users["10M Users"] --> CDN["CDN (Static HTML/JS + Countdown)<br/>Absorbs 95% Pre-Sale Load"]
    Users -->|"At t=0 (dynamic_path_token)"| Edge["Edge WAF / Bot Filter +<br/>Virtual Waiting Room (Rate Gate)"]

    Edge -->|"Admitted Requests"| API["Flash Sale Gate Pods<br/>(Local RAM SoldOut Circuit Breaker)"]

    subgraph FlashGate["Isolated Flash-Sale Core (Bulkhead)"]
        API -->|"Atomic Lua Script"| Redis[("Sharded Redis Cluster<br/>(Stock Buckets + User Set + TTL ZSET)")]
        API -->|"Winning Claim Event"| Kafka[("Kafka: flash.claims")]
        Kafka --> Workers["Async Order & Payment Workers<br/>(Controlled 1k TPS Drain)"]
        Workers --> FlashDB[("Isolated Flash Order SQL DB")]
        Reaper["Claim Expiry Worker<br/>(ZSET Poller)"] -->|"Restore Unpaid Stock"| Redis
    end
```

### End-to-End Claim & Expiry Recycle Sequence

```mermaid
sequenceDiagram
    participant U as User Client
    participant Edge as Waiting Room / Edge
    participant Gate as Flash Gate Pod
    participant R as Redis Shard (Lua)
    participant K as Kafka
    participant W as Order Worker + DB

    Note over U,Edge: Before t=0: User loads static page from CDN.<br/>At t=0: Client fetches dynamic_path_token.
    U->>Edge: POST /claim/{dynamic_token} (user_id=U1)
    Edge->>Gate: Passed bot/rate check
    Gate->>Gate: Check local `is_sold_out` RAM flag -> False
    Gate->>R: EVAL claim_lua(sale_id, shard=k, user_id=U1)
    alt Stock > 0 AND U1 not claimed
        R-->>Gate: OK (claim_id, remaining=412)
        Gate->>K: Produce ClaimWon(claim_id, U1, shard=k, ttl=10m)
        Gate-->>U: 202 Accepted (claim_id, poll /claims/{id})
        K->>W: Consume ClaimWon at steady 1k TPS
        W->>W: Insert flash_orders(AWAITING_PAYMENT)
    else Stock == 0
        R-->>Gate: ERR_SOLD_OUT
        Gate->>Gate: Set local `is_sold_out = True` (TTL=1s)!
        Gate-->>U: 410 GONE (SOLD_OUT)
    end
```

---

## 5. Deep Dive #1: Surviving the `t=0` Tsunami (19–27 min)

### 5.1 Pre-Sale Load & Anti-Sniping ("Dynamic Buy URL")
- **Problem:** Bot scripts reverse-engineer `/api/flash-sale/buy?sku=iphone` 2 hours early and hammer it with `500k QPS` at `11:59:59`.
- **Solution:**
  1. Static Countdown Page lives on **CDN** (`Cache-Control: public, max-age=300`). Users' browsers compute remaining time using `server_time_ms` returned in initial metadata (never trust user laptop clock!).
  2. At `t = 0`, the sale manager publishes a cryptographically signed **`dynamic_path_token`** (e.g., HMAC of `sale_id + epoch_secret`) to CDN/Meta endpoint. Without this valid token, the Edge WAF drops `/claim` requests immediately with `403` without touching origin servers!

### 5.2 Virtual Waiting Room & Probabilistic Admission
- Even with valid users, `2M` humans clicking at `12:00:00` overwhelms downstream payment gateways.
- **Virtual Waiting Room:**
  - Users enter a lightweight queue token (`position` / `admit_after_ms`) or **Leaky Bucket / Token Bucket** admission gate.
  - Only `N` requests/sec (e.g., `50,000/sec`) are admitted into the Redis Stock Gate; excess requests receive `202 QUEUED` with `retry_after_ms` + jitter (`1s–3s`), smoothing the spike into a flat plateau.

### 5.3 Local RAM "Sold-Out" Circuit Breaker
- Once all `K` Redis shards hit `0`, why waste network RTTs asking Redis `1,000,000` more times?
- The first pod that sees `SOLD_OUT` across shards sets an **in-process atomic boolean** `sold_out_until = now + 1000ms` (using a short `1s` TTL—not permanent! Why? Because unpaid reservations might expire at `t=10m` and release `500` units back!).
- This drops origin-to-Redis traffic by **99%+** the instant inventory hits zero!

---

## 6. Deep Dive #2: Zero Overselling at 1M QPS (27–35 min)

### 6.1 Why SQL Fails & How Redis Lua Solves It
- **SQL Row Lock:** `1` row lock $\times$ `2 ms` = max `500 QPS` $\to$ connection pool exhaustion & cascading timeout.
- **Redis Atomic Lua Script:** Redis executes Lua scripts **single-threaded and atomically**—zero race conditions, `< 0.5 ms` execution:
  ```lua
  -- KEYS[1] = sale:{id}:shard:{k}:stock
  -- KEYS[2] = sale:{id}:users
  -- ARGV[1] = user_id, ARGV[2] = qty (1)
  if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then
      return -1 -- ALREADY_CLAIMED
  end
  local stock = tonumber(redis.call('GET', KEYS[1]) or "0")
  if stock < tonumber(ARGV[2]) then
      return -2 -- SOLD_OUT
  end
  redis.call('DECRBY', KEYS[1], ARGV[2])
  redis.call('SADD', KEYS[2], ARGV[1])
  return stock - tonumber(ARGV[2])
  ```

### 6.2 Sharded Stock Buckets + Cross-Cluster User Deduplication
-Wait: Look closely at `KEYS[2] = sale:{id}:users` above! In Redis Cluster, a Lua script **cannot** access `KEYS[1]` and `KEYS[2]` if they hash to different slots!
- **Production Fix (Interview Gold!):**
  1. Either use **Hash Tags**: `{sale:123}:stock` and `{sale:123}:users` (keeps all keys for 1 sale on 1 Redis shard—good up to `~100k QPS`).
  2. **OR** for `500k+ QPS`, **split into 2 steps across sharded buckets**:
     - Step A: `SETNX sale:{id}:user:{user_id} 1 EX 86400` (distributed across ALL Redis Cluster shards by `user_id`!). If `0`, user already claimed $\to$ reject immediately! (If Step B fails due to `SOLD_OUT`, delete the user lock or only keep on win.)
     - Step B: `DECRBY` on `sale:{id}:shard:{rand(0..15)}:stock` (distributed across 16 shards!).
     - Step C: If `shard_k` returns `< 0`, `INCRBY` back (`rollback`) and **probe next shard**!

### 6.3 What If Redis Crashes? (Durability & Zero-Oversell Recovery)
- **Question every senior interviewer asks:** *"Redis is in-memory! If a Redis shard crashes with `AOF everysec` before Kafka receives `ClaimWon`, do we oversell or lose stock?"*
- **Answer:**
  1. **Zero Oversell Guarantee:** Never promote a stale replica automatically with un-replicated stock! Instead, use **Redis `WAIT` (sync replication to 1 replica)** OR **DB as final `UNIQUE(sale_id, user_id)` + `CHECK (sold <= total_cap)` backstop**.
  2. **Loss of stock count on cold restart:** If a Redis shard restarts empty, **reconcile** from `flash_orders` DB: `remaining = total_cap - COUNT(paid + active_awaiting_payment)` before reopening the shard! (Under-selling briefly during failover is acceptable; overselling is NEVER acceptable.)

---

## 7. Deep Dive #3: Unpaid Expiry Recycling & Blast Radius Isolation (35–38 min)

1. **Unpaid Claim Recycling ("Second-Wave Drops"):**
   - Suppose `10,000` users claim an item, `800` never complete payment within `10 minutes`.
   - `ClaimExpiryReaper` (backed by Redis ZSET `expires_at_ms` or Kafka Delay Queue) transitions DB `flash_orders` `AWAITING_PAYMENT -> EXPIRED` (using conditional `WHERE status='AWAITING_PAYMENT'`) and **only if that DB update affected 1 row**, runs `INCRBY` on the Redis stock bucket and clears the `sold_out` flag!
   - *Why check DB row affected first?* Prevents double-restoring stock if user paid at `t = 9m59s` right as expiry ran!
2. **Bulkhead Isolation:**
   - Dedicated API gateway route `/v1/flash-sales/*`, separate Kubernetes node pool, separate Redis cluster, separate Kafka topic, separate Payment rate-limiter so a viral flash sale **never** degrades normal checkout!

---

## 8. Low-Level Design (LLD) (38–43 min)

### Class Diagram

```mermaid
classDiagram
    class ClockSource {
        <<interface>>
        +now_ms() int
    }

    class FlashSaleConfig {
        +str sale_id
        +str sku_id
        +int total_stock
        +int start_time_ms
        +int max_per_user
        +int claim_ttl_ms
        +int num_shards
        +str dynamic_token
    }

    class AdmissionController {
        -int _max_rps
        -int _window_count
        +check_admission(user_id, token, now_ms) bool
    }

    class ShardedStockGate {
        -List~int~ _shard_stock
        -Set~str~ _claimed_users
        -int _sold_out_until_ms
        +try_claim(user_id, now_ms) Tuple~bool, int~
        +restore_to_shard(shard_id, user_id)
        +is_sold_out_cached(now_ms) bool
    }

    class FlashOrderWorker {
        -Dict~str, FlashClaim~ _claims_db
        -Set~Tuple~str, str~~ _unique_sale_user
        +hydrate_claim(claim_event)
        +pay_claim(claim_id, now_ms) FlashClaim
        +expire_unpaid(now_ms, gate) int
    }

    class FlashSaleService {
        -FlashSaleConfig _config
        -AdmissionController _admission
        -ShardedStockGate _gate
        -FlashOrderWorker _worker
        -ClockSource _clock
        +claim(user_id, token, idempotency_key) ClaimResponse
        +complete_payment(claim_id) FlashClaim
        +reap_expired() int
    }

    FlashSaleService --> ClockSource
    FlashSaleService --> FlashSaleConfig
    FlashSaleService --> AdmissionController
    FlashSaleService --> ShardedStockGate
    FlashSaleService --> FlashOrderWorker
```

### Key LLD Highlights
1. **Multi-Layer Gate Pipeline:** `FlashSaleService.claim()` checks: `(1) Sale Active & Dynamic Token valid -> (2) Local RAM Sold-Out Circuit Breaker -> (3) Admission / Rate Gate -> (4) Idempotency Cache -> (5) Sharded Atomic Stock Gate (with cross-shard fallback)`.
2. **Safe Shard Fallback:** If a hashed shard has `0` units while another shard still has `2` units, `ShardedStockGate` probes remaining shards sequentially under shard-level locks before concluding `SOLD_OUT` and arming the short-TTL `_sold_out_until_ms` circuit breaker!
3. **Conditional DB Transition Before Stock Restore:** `FlashOrderWorker.expire_unpaid()` only restores stock to `ShardedStockGate` when a claim transitions cleanly from `AWAITING_PAYMENT -> EXPIRED`, preventing double-restores or racing with concurrent `pay_claim()`.

> **Reference Implementation:** See [flash_sale_system_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/flash_sale_system_lld.py) for a complete, runnable Python implementation with dynamic start-token gating, virtual waiting room rate limiter, sharded atomic stock gate + sold-out circuit breaker, async order hydration, unpaid claim expiry recycling, and a 50-thread thundering-herd stress test.

---

## 9. Edge Cases & Rapid-Fire Tricky Follow-ups (43–45 min)

1. **Q: "What if all 16 Redis shards have uneven stock and Shard 3 hits `0` while Shard 7 still has `50` units?"**
   - *A:* In our Lua/gate logic, if `shard_k` returns `0`, probe `(k + 1) % 16` (up to e.g. 3 hops or all shards when total stock is low) before returning `SOLD_OUT`. Better yet, periodically rebalance or merge shards into shard `0` once remaining total stock drops below `5%`.
2. **Q: "What if 100,000 bots bypass the UI and replay valid user JWTs?"**
   - *A:* Layer multiple defenses: **(a)** Require CAPTCHA / Proof-of-Work challenge inside the Waiting Room *before* issuing the short-lived `claim_ticket`, **(b)** per-IP + per-device-fingerprint rate limits, **(c)** account-age/trust-score checks, and **(d)** strict `1 unit per user_id` + shipping-address/credit-card velocity limits at Order Hydration!
3. **Q: "What if a user's clock on their phone is 5 minutes fast?"**
   - *A:* **Never trust client clocks!** The server embeds `server_time_ms` in `/meta` to sync the UI countdown, and the backend strictly enforces `server_now_ms >= sale.start_time_ms` + keeps `dynamic_path_token` secret until `t = 0`.
4. **Q: "User wins a claim, `ClaimWon` is in Kafka, user clicks 'Pay' 200ms later before the worker hydrated `flash_orders` in SQL—what happens?"**
   - *A:* Either **(a)** `/claims/{claim_id}` returns `202 HYDRATING` for ~`200–500 ms` until the worker commits `flash_orders` (client shows brief "Securing your spot..." spinner), OR **(b)** the payment page reads initial claim status directly from Redis/cache and creates the SQL row lazily on first payment submit!
5. **Q: "How do you prevent `sold_out` RAM cache from hiding recycled stock when unpaid claims expire?"**
   - *A:* Keep the in-process `sold_out` cache TTL very short (`1–2 seconds`), AND have the `ClaimExpiryReaper` publish a lightweight `StockRestored` pub/sub event (Redis Pub/Sub) so pods immediately clear `sold_out = False`.
