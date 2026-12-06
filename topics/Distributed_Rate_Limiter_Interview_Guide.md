# Distributed Rate Limiter — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Distributed Rate Limiter** end-to-end—from requirements and math to **Token Bucket vs. Sliding Window**, **Redis + Lua atomicity**, **distributed edge cases**, and **clean LLD**—without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | Functional (rules by user/IP/API, headers, HTTP `429`), Non-functional (ultra-low latency `< 5 ms`, high availability, fail-open vs fail-closed, eventual/approximate accuracy). |
| **05–09 min** | **2. Back-of-the-Envelope Math** | QPS (100k–1M req/s), Redis memory per key (Token Bucket vs Sliding Window Log), network bandwidth, Redis shard count. |
| **09–13 min** | **3. Placement, API & Rule Model** | Client vs Middleware vs **API Gateway** vs Sidecar; `Allow(key, rule)` internal RPC; YAML/JSON rule schema; standard `X-RateLimit-*` headers. |
| **13–22 min** | **4. HLD + Deep Dive #1: Algorithms** | Draw Gateway + Redis + Config Service flow; compare **Token Bucket**, **Leaky Bucket**, **Fixed Window**, **Sliding Window Log**, **Sliding Window Counter**. |
| **22–31 min** | **5. Deep Dive #2: Distributed Redis & Scale** | Why `GET` + `SET` fails (race condition); **Redis Lua Script** for atomicity; single Redis clock (`TIME`); sharding & hot-key mitigation; local token batching; multi-DC sync. |
| **31–40 min** | **6. LLD (Low-Level Design)** | Class diagram, **Strategy** (`RateLimiterAlgorithm`), **Decorator** (Resilient/Fail-open wrapper), **Factory** (Rule-to-Limiter), thread safety (`ReentrantLock`/per-key stripes). |
| **40–45 min** | **7. Reliability, Ops & Follow-ups** | Fail-open + circuit breaker, rule hot-reload (Pub/Sub or etcd watch), shadow/dry-run mode, observability, and rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Throttle Requests:** Decide in real time (`ALLOW` or `DENY`) whether an incoming request exceeds configured limits.
2. **Multi-Dimensional Keys:** Support rate limiting by `user_id`, `ip_address`, `api_key`, `endpoint`, or composite keys (e.g., `ip + POST /login` or `tenant_id + endpoint`).
3. **Flexible Algorithms & Rules:** Support bursty traffic (**Token Bucket**) and smooth/accurate window limits (**Sliding Window Counter / Log**), configurable dynamically without redeploying services.
4. **Informative Responses:** Reject excess traffic with **HTTP `429 Too Many Requests`** and return standard rate-limit headers (`X-RateLimit-Limit`, `X-RateLimit-Remaining`, `Retry-After`).
5. **Graceful Modes:** Support **hard enforcement** (block) and **shadow/dry-run mode** (log only, useful when rolling out new rules).

### Non-Functional Requirements (NFR)
1. **Ultra-Low Latency:** Rate-limit check sits on the critical path of *every* API request $\rightarrow$ overhead must be **p99 < 2–5 ms**.
2. **High Availability & Fault Tolerance:** Rate limiter outage must **not** take down the core product. Default to **fail-open** for general APIs (or **fail-closed** for billing/auth brute-force endpoints).
3. **High Throughput & Horizontal Scale:** Handle **100K–1M+ QPS** across distributed API gateways.
4. **Minimal Memory Footprint:** Millions of active keys should fit cheaply in RAM.
5. **Accuracy vs. Speed Trade-off:** Slight over-admission (e.g., 1–2% during network partitions or multi-region sync) is acceptable in exchange for sub-5ms latency.

> **Interview Tip — Ask 3 crisp clarifying questions, then lock defaults:**
> *"Is this an API-Gateway rate limiter protecting backend services? Should we fail-open or fail-closed if Redis is unreachable? Do we need strict global accuracy across regions, or is slight eventual over-admission acceptable for < 5ms latency?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

State assumptions clearly so the interviewer can adjust numbers if desired.

### Traffic (QPS)
- Assume **100M Daily Active Users (DAU)**, average **20 requests/user/day** (or **50,000 avg QPS**).
  $$\text{Avg QPS} = \frac{100 \times 10^6 \times 20}{86{,}400} \approx 23{,}150\text{ QPS}$$
  - Round to **25,000 avg QPS**, **Peak QPS ($\times 4$) $\approx$ 100,000 QPS** (mention design scales linearly to **1M QPS** by adding Redis shards).

### Memory Estimation (Why Algorithm Choice Matters!)
Suppose we track **10M active keys/minute** (user IDs / IPs):
1. **Token Bucket / Sliding Window Counter:**
   - Needs only **2 numbers** per key: e.g., `(tokens, last_refill_ts)` or `(prev_count, curr_count)`.
   - Key string (`rl:u:123456:login` $\approx 24\text{ B}$) + 2 floats/ints ($16\text{ B}$) + Redis Hash/Entry overhead ($\approx 60\text{ B}$) $\approx \mathbf{100\text{ B/key}}$.
   - $10^7 \times 100\text{ B} \approx \mathbf{1\text{ GB RAM}}$! Fits easily on **1–2 small Redis instances**.
2. **Sliding Window Log (Worst Case):**
   - Stores every request timestamp in a Redis Sorted Set (`ZSET`).
   - At 100 req/min limit, each key stores up to 100 timestamps ($\approx 8\text{ B} + \text{ZSET node overhead } \approx 64\text{ B}$ each $\rightarrow \sim 6.4\text{ KB/key}$).
   - $10^7 \times 6.4\text{ KB} \approx \mathbf{64\text{ GB RAM}}$ (64x heavier!).

### Redis Throughput & Shard Sizing
- A single Redis primary handles **~80k–100k simple commands/sec** (or ~50k Lua scripts/sec).
- For **100k Peak QPS** (with headroom for 2x spikes $\rightarrow$ 200k QPS): **4–6 Redis Cluster shards** easily handle both CPU and ~1 GB RAM.

---

## 3. Architecture Placement, API & Rule Schema (09–13 min)

### Where Should the Rate Limiter Live?
| Placement | Pros | Cons | Verdict |
| :--- | :--- | :--- | :--- |
| **Client-side** | Zero server cost | Untrusted; trivially bypassed | Never rely on alone |
| **Inside App Servers** | Access to deep business context (plan tier) | Couples infra logic to app; hard to enforce across polyglot services | Use only for app-specific quotas |
| **API Gateway / Reverse Proxy (Envoy, Kong, NGINX)** | Centralized, language-agnostic, blocks bad traffic *before* hitting backend | Slight extra hop if standalone | **Recommended Primary Layer** |
| **Sidecar / Service Mesh** | Zero central hop, per-service isolation | Operational complexity | Great for internal microservice-to-microservice limits |

### Internal Service / Middleware Contract
```text
checkLimit(key: string, ruleId: string, cost: int = 1) -> RateLimitDecision
```
**Response Object (`RateLimitDecision`):**
- `allowed`: `boolean`
- `limit`: `int` (total quota)
- `remaining`: `int` (tokens/requests left)
- `resetAfterMs`: `long` (ms until window/bucket refills)
- `retryAfterMs`: `long` (only when `allowed == false`)

### Standard HTTP Response Headers
When returning **`200 OK`** or **`429 Too Many Requests`**:
```http
HTTP/1.1 429 Too Many Requests
X-RateLimit-Limit: 100
X-RateLimit-Remaining: 0
X-RateLimit-Reset: 1733410200
Retry-After: 12
```
*(Bonus: Mention IETF draft `RateLimit` / `RateLimit-Policy` headers if the interviewer loves standards.)*

### Rule Configuration Schema (Stored in Git / DB / etcd)
```yaml
rules:
  - id: "auth_login_ip"
    key_pattern: "ip:{client_ip}:POST:/v1/login"
    algorithm: "SLIDING_WINDOW_COUNTER"
    limit: 10
    window_seconds: 60
    failure_mode: "FAIL_CLOSED"   # Security-sensitive!
    mode: "ENFORCE"

  - id: "api_read_user"
    key_pattern: "user:{user_id}:GET:/v1/feed"
    algorithm: "TOKEN_BUCKET"
    capacity: 100                 # Max burst
    refill_rate_per_sec: 10       # Sustained rate
    failure_mode: "FAIL_OPEN"     # Protect availability!
    mode: "ENFORCE"
```

---

## 4. High-Level Design & Deep Dive #1: Algorithms (13–22 min)

### High-Level Architecture Diagram

```mermaid
flowchart LR
    Client(["Client"]) --> Edge["CDN / L4 Load Balancer"]
    Edge --> GW["API Gateway Fleet\n(Envoy / Go / Java + Local L1 Cache)"]
    GW -->|"Allow (200)"| Backend["Backend Microservices"]
    GW -->|"Deny (429 + Retry-After)"| Client

    subgraph RateLimitPlane ["Rate Limit Control & State"]
        GW <-->|"1. Atomic Lua Check (< 2 ms)"| Redis[("Redis Cluster\nSharded by key hash")]
        RulesDB[("Config Store\netcd / ZooKeeper / DB")] -->|"2. Push / Watch Rules"| ConfigSvc["Rule Config Service"]
        ConfigSvc -.->|"Pub/Sub Rule Updates"| GW
    end

    GW -.->|"3. Async Metrics / Shadow Logs"| Kafka["Kafka"] --> Obs["Prometheus / Grafana / Alerts"]
```

### Request Flow (Step-by-Step)
1. Request arrives at **API Gateway**. Gateway extracts identity (`user_id` from JWT, `api_key`, or `X-Forwarded-For` IP) and matches the highest-priority **Rule** from its **in-memory rule cache** (zero DB call!).
2. Gateway executes a **single round-trip atomic Redis Lua script** for `key` (or checks a **local L1 micro-bucket** first—explained in Deep Dive #2).
3. If **Allowed:** decrement quota, attach `X-RateLimit-Remaining`, forward to backend.
4. If **Denied:** short-circuit immediately with **`429 Too Many Requests`** + `Retry-After`—backend services spend zero CPU on rejected traffic.

---

### Deep Dive #1: The 5 Rate Limiting Algorithms

Be ready to draw each one on the whiteboard and explain **exact math + boundary flaw + memory**:

| Algorithm | How It Works | Memory / Key | Burst Handling | Boundary Accuracy | Best Use Case |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **1. Token Bucket** | Bucket holds `capacity` tokens, refills at `rate/sec`. Request consumes `cost` tokens. | **O(1)** (2 numbers) | **Allows controlled bursts** up to `capacity` | Exact | **General APIs (Stripe, AWS API GW)** |
| **2. Leaky Bucket** | Requests enter FIFO queue of size `C`, drain at fixed rate `R`. Overflow drops. | **O(1)** (or queue) | **Smooths** bursts into constant outflow | Exact | Downstream DB/partner protection |
| **3. Fixed Window Counter** | Increment counter for `floor(now / W)`. Reset each window. | **O(1)** (1 int) | **2x spike bug** at window edge | Poor at edges | Simple coarse quotas |
| **4. Sliding Window Log** | Keep sorted timestamps of requests in `[now - W, now]`. Count & trim old. | **O(Limit)** | Strict; no edge burst | **100% Exact** | Low-volume strict limits (OTP, payments) |
| **5. Sliding Window Counter** | Weighted blend of previous window count + current window count. | **O(1)** (2 ints) | Smooths 2x edge spike | **~99.97% accurate** (Cloudflare) | **High-scale smooth limiting** |

#### 1. Token Bucket (Most Common Default)
- **State per key:** `(tokens, last_refill_ms)`
- **Lazy Refill Math (No background timer threads!):**
  $$\text{elapsed} = \max(0, \text{now} - \text{last\_refill\_ms})$$
  $$\text{tokens} = \min(\text{capacity}, \text{tokens} + \text{elapsed} \times \text{refill\_rate})$$
  If $\text{tokens} \ge \text{cost}$: subtract `cost`, update `last_refill_ms = now`, **ALLOW**. Else **DENY** with `retry_after = (cost - tokens) / refill_rate`.
- **Why lazy refill?** Storing a background timer for 10M users is impossible; calculating delta on the fly is $O(1)$.

#### 2. Fixed Window Edge-Burst Bug (Explain Why You Don't Pick It!)
- Limit = `100 req/min`.
- User sends **100 requests at `00:59`** (Window 1) and **100 requests at `01:01`** (Window 2).
- Total in a **2-second span = 200 requests (2x the allowed rate!)**.

#### 3. Sliding Window Counter (Fixes Edge Bug in O(1) Memory)
- Maintain two counters per key: `prev_count` (previous minute) and `curr_count` (current minute).
- Suppose `limit = 100/min`. Current time is `15s` into the current minute ($25\%$ elapsed, so $75\%$ of the rolling 60s window overlaps the previous minute).
  $$\text{estimated\_count} = \text{prev\_count} \times \left(1 - \frac{\text{elapsed\_in\_curr\_window}}{W}\right) + \text{curr\_count}$$
- Example: `prev_count = 80`, `curr_count = 30`, $25\%$ into new window:
  $$\text{estimated} = 80 \times 0.75 + 30 = 60 + 30 = 90 < 100 \implies \text{ALLOW}$$
- **Cloudflare benchmark:** Empirically differs from exact Sliding Window Log by **< 0.003%** while using **$O(1)$ memory**!

> **Interview Catchphrase:** *"I default to **Token Bucket** when controlled bursts are desirable (like user-facing REST APIs), and **Sliding Window Counter** when we need smooth per-minute enforcement without the 2x window-boundary spike or the O(N) memory cost of a Sliding Window Log."*

---

## 5. Deep Dive #2: Distributed State, Redis & Edge Cases (22–31 min)

### 1. Race Condition in Distributed Check-Then-Update
If two API Gateways read Redis simultaneously:
- Both read `tokens = 1` $\rightarrow$ both think `1 >= 1` $\rightarrow$ both write `tokens = 0` $\rightarrow$ **2 requests pass when only 1 token existed!**
- **Solution: Execute the entire read-compute-write inside a single Redis Lua Script.**
  - Redis executes Lua scripts **single-threaded and atomically**—no other command interleaves between reading and writing.
  - Also takes **1 network RTT** instead of 2–3 (`GET` + `SET` + `EXPIRE`).

#### Production-Ready Token Bucket Redis Lua Script
```lua
-- KEYS[1] = rate limit key (e.g., "rl:tb:user:42")
-- ARGV[1] = capacity
-- ARGV[2] = refill_rate_per_ms
-- ARGV[3] = requested_cost (usually 1)
-- ARGV[4] = ttl_ms (auto-expire idle buckets)

local time_res = redis.call("TIME")
local now_ms = tonumber(time_res[1]) * 1000 + math.floor(tonumber(time_res[2]) / 1000)

local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local ttl_ms = tonumber(ARGV[4])

local data = redis.call("HMGET", KEYS[1], "tokens", "last_refill")
local tokens = tonumber(data[1])
local last_refill = tonumber(data[2])

if tokens == nil then
    tokens = capacity
    last_refill = now_ms
else
    local elapsed = math.max(0, now_ms - last_refill)
    tokens = math.min(capacity, tokens + elapsed * refill_rate)
    last_refill = now_ms
end

local allowed = 0
local retry_after_ms = 0

if tokens >= cost then
    tokens = tokens - cost
    allowed = 1
else
    retry_after_ms = math.ceil((cost - tokens) / refill_rate)
end

redis.call("HSET", KEYS[1], "tokens", tokens, "last_refill", last_refill)
redis.call("PEXPIRE", KEYS[1], ttl_ms)

return {allowed, math.floor(tokens), retry_after_ms}
```

### 2. Why `redis.call("TIME")` Instead of App Server Clock?
- **Clock Skew Problem:** If Gateway A's NTP clock is `500 ms` ahead of Gateway B's clock, `now_ms - last_refill` can become negative or refill tokens prematurely!
- **Fix:** Use **Redis server's `TIME`** inside the Lua script so *all* gateways share the exact same monotonic-per-shard clock reference.
- *(Note on Redis replication: In older Redis < 5.0, non-deterministic `TIME` before writes required `redis.replicate_commands()`. Modern Redis 7+ uses effect-based replication automatically, so `TIME` + writes in Lua is completely safe.)*

### 3. Sharding & Hot-Key Mitigation
- **Sharding:** Redis Cluster partitions keys across 16,384 hash slots via `CRC16(key) % 16384`. Since each user/IP key is independent, throughput scales linearly with shards.
- **Hot-Key Problem:** What if a DDoS attack or viral event hammers **one key** (e.g., `tenant:acme_corp`) at 200k QPS, saturating a **single** Redis shard?
  1. **Local L1 Micro-Batching (Quota Leasing):** Each Gateway maintains a tiny local bucket and fetches tokens from Redis in **batches** (e.g., grab 50 tokens in 1 Redis call, serve 50 local requests in nanoseconds, or flush counters every `100 ms`).
     - *Trade-off:* Slight inaccuracy ($\pm N$ burst across $G$ gateways) in exchange for **10x–50x reduction in Redis QPS** and sub-millisecond latency!
  2. **Key Splitting (Sharded Buckets):** Split `tenant:acme` into `tenant:acme#0` .. `tenant:acme#7` across 8 shards, each with `limit / 8`, and pick a shard randomly per request.
  3. **Local Deny Cache:** Once a key hits `0` tokens until `retry_after_ms`, cache `"DENIED until T"` in Gateway L1 RAM for `min(retry_after_ms, 1000 ms)` so abusive floods never even touch Redis!

### 4. Multi-Region (Active-Active) Rate Limiting
- **Challenge:** Cross-region synchronous Redis calls add `50–150 ms` RTT (violates `< 5 ms` NFR).
- **Solutions:**
  1. **Sticky / Geo-Routed Users:** Route a user to their nearest home DC; Redis stays local to that DC (`< 2 ms`).
  2. **Async Gossip / Quota Partitioning:** Split global limit across $R$ regions (or use CRDT PN-Counters synced asynchronously every `500 ms–1s`), accepting small temporary drift during failover.

---

## 6. Low-Level Design (LLD) (31–40 min)

### Core Class Diagram

```mermaid
classDiagram
    class RateLimiterMiddleware {
        -RuleRegistry ruleRegistry
        -RateLimiterFactory factory
        -MetricsPublisher metrics
        +handleRequest(ctx RequestContext) HttpResponse
    }

    class RateLimitRule {
        +String ruleId
        +AlgorithmType algorithm
        +int limit
        +double refillRatePerSec
        +int windowSeconds
        +FailureMode failureMode
        +boolean shadowMode
    }

    class RateLimitDecision {
        +boolean allowed
        +int limit
        +int remaining
        +long resetAfterMs
        +long retryAfterMs
        +toHeaders() Map~String,String~
    }

    class RateLimiter {
        <<interface>>
        +allow(key String, cost int) RateLimitDecision
    }

    class TokenBucketLimiter {
        -StateStore store
        -RateLimitRule rule
        +allow(key String, cost int) RateLimitDecision
    }

    class SlidingWindowCounterLimiter {
        -StateStore store
        -RateLimitRule rule
        +allow(key String, cost int) RateLimitDecision
    }

    class SlidingWindowLogLimiter {
        -StateStore store
        -RateLimitRule rule
        +allow(key String, cost int) RateLimitDecision
    }

    class ResilientRateLimiter {
        -RateLimiter delegate
        -CircuitBreaker breaker
        -FailureMode failureMode
        +allow(key String, cost int) RateLimitDecision
    }

    class StateStore {
        <<interface>>
        +evalTokenBucket(key, cap, rate, cost, nowMs, ttlMs) DecisionTuple
        +evalSlidingWindowCounter(key, limit, winMs, cost, nowMs) DecisionTuple
        +evalSlidingWindowLog(key, limit, winMs, cost, nowMs) DecisionTuple
    }

    RateLimiterMiddleware --> RateLimiter
    RateLimiterMiddleware --> RateLimitRule
    TokenBucketLimiter ..|> RateLimiter
    SlidingWindowCounterLimiter ..|> RateLimiter
    SlidingWindowLogLimiter ..|> RateLimiter
    ResilientRateLimiter ..|> RateLimiter
    ResilientRateLimiter --> RateLimiter : decorates
    TokenBucketLimiter --> StateStore
    SlidingWindowCounterLimiter --> StateStore
    SlidingWindowLogLimiter --> StateStore
```

### Design Patterns to Highlight
1. **Strategy Pattern (`RateLimiter`):** Swap between `TokenBucketLimiter`, `SlidingWindowCounterLimiter`, and `SlidingWindowLogLimiter` per rule without changing middleware code.
2. **Decorator Pattern (`ResilientRateLimiter`):** Wraps any `RateLimiter` with a **Circuit Breaker** + `FAIL_OPEN` / `FAIL_CLOSED` fallback and **Shadow Mode** logging—keeps business logic cleanly separated from fault tolerance.
3. **Factory Pattern (`RateLimiterFactory`):** Instantiates and caches limiter instances from hot-reloaded `RateLimitRule` configs.
4. **Adapter / Repository (`StateStore`):** Abstracts `RedisLuaStateStore` vs `InMemoryThreadSafeStateStore` (makes unit testing deterministic without needing a live Redis cluster).

### Concurrency & Thread-Safety Details
1. **Distributed Concurrency:** Handled atomically by **Redis Lua scripts** (single-threaded execution per shard).
2. **In-Memory / Local Fallback Store Concurrency:**
   - Do **not** use one global mutex (serializes all users!).
   - Use **Striped Locking** (`locks[hash(key) % 1024]`) or per-key `ReentrantLock` / `ConcurrentHashMap.compute(key, ...)` so unrelated keys never block each other.
3. **Rule Hot-Reloading:** Use **Copy-on-Write / AtomicReference** for the `RuleRegistry` map so reader threads on the hot path lock-free read the active snapshot while background config updates swap the reference atomically.
4. **Time Source:** Always use a **monotonic clock** (`time.monotonic()` / `System.nanoTime()`) for in-process elapsed time calculations so NTP backward jumps never break token math.

> **Reference Implementation:** See [distributed_rate_limiter_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/distributed_rate_limiter_lld.py) for a runnable Python implementation of all 3 algorithms, atomic store simulation, striped locking, circuit-breaker decorator, and concurrency tests.

---

## 7. Reliability, Security & Wrap-up (40–45 min)

### 1. Failure Handling: Fail-Open vs. Fail-Closed + Circuit Breaker
- **Redis Down / Timeout (`> 5 ms`):**
  - **Fail-Open (Default for Read/Product APIs):** Allow requests through (optionally fall back to a coarse local in-memory limiter so a single gateway still caps extreme floods) + open Circuit Breaker for 5s so gateways don't pile up waiting on dead sockets.
  - **Fail-Closed (Auth/Login/Payment/Password Reset):** Reject or step-up challenge (`429`/`503`) to prevent credential stuffing or financial abuse while Redis is blind.

### 2. Dynamic Rule Deployment & Shadow Mode
- Deploy new limits in **`SHADOW` mode** first: evaluate Redis, emit `would_have_blocked` metrics, verify false-positive rate is near zero, then flip `mode: ENFORCE` via Pub/Sub in `< 1 second`.

### 3. Security & Bypass Prevention
- **IP Spoofing:** Never blindly trust client-supplied `X-Forwarded-For`; extract the rightmost untrusted hop added by your own Load Balancer.
- **Composite Keys:** Don't rate-limit NAT/corporate IPs solely by IP if authenticated `user_id` is available; combine `user_id` for auth routes and `ip + subnet` for unauthenticated routes.

### 4. Key Observability Metrics & Alerts
- **Latency:** Gateway rate-limit check `p99 < 3 ms`.
- **Redis Health:** Command latency, memory utilization, connection pool saturation, eviction rate (should be `0`—evicting active buckets causes false allows!).
- **Business Signals:** `rate_limit.allowed` vs `rate_limit.rejected` tagged by `rule_id`, plus sudden spikes in `429` (indicates either a DDoS attack or a misconfigured rule!).

---

## 8. Rapid-Fire Tricky Follow-ups (Interview Knockouts!)

1. **Q: "What if a Redis key expires or gets evicted under memory pressure?"**
   - *A:* Set `maxmemory-policy noeviction` (or `volatile-ttl`) on rate-limiter Redis clusters—never `allkeys-lru` if you can size RAM properly, because evicting an abusive user's key resets their quota! Only expire idle keys via explicit `PEXPIRE` after the window/full-refill period passes.
2. **Q: "How do you handle a request that costs more than 1 token (e.g., batch APIs or GraphQL query complexity)?"**
   - *A:* Pass `cost` dynamically (`allow(key, cost=query_complexity)`). Token Bucket handles weighted costs natively! Note: if `cost > capacity`, reject immediately as unfulfillable.
3. **Q: "Why not use Redis `INCR` + `EXPIRE` in two separate commands?"**
   - *A:* If the client crashes between `INCR` and `EXPIRE`, the key lives forever with no TTL, permanently locking out that user! Always set TTL atomically (`SET EX` or inside a Lua script).
4. **Q: "How do you prevent an attacker from flooding `429` checks and still overloading Redis?"**
   - *A:* Maintain a **local L1 deny-list** in the API Gateway's RAM: if Redis says `DENY` with `retry_after = 10s`, cache the block locally for `min(retry_after, 1s)` so repeated retries drop at the gateway in microseconds with zero Redis calls.
5. **Q: "Sliding Window Log vs. Sliding Window Counter—when would you actually pay for Log?"**
   - *A:* When regulatory/security guarantees require **zero** boundary approximation and the limit $N$ is small (e.g., max 5 SMS OTPs per 10 minutes per phone number, or 3 wire transfers/day). For 10,000 req/min APIs, Sliding Window Counter wins hands down.
