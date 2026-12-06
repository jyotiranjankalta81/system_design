# Rate Limiter System — Low-Level Design (LLD #83) Interview Guide

---

## 1. Clarifying Questions & Requirements

### Clarifying Questions to Ask in an Interview
1. **Granularity of Rate Limiting:** Do we limit per user/API key, per IP, per route, or a composite `(clientId, route)` with VIP tier overrides? *(Support composite keys with fallback rule hierarchy: `client+route` -> `route` -> `default`.)*
2. **Algorithms Required:** Which traffic-shaping behaviors are needed? *(Bursty APIs -> Token Bucket; strict rolling accuracy -> Sliding Window Log; ultra-low memory -> Fixed Window Counter; smooth outflow -> Leaky Bucket.)*
3. **Weighted Requests:** Can a single request consume `permits > 1` (e.g., batch endpoints)? *(Yes, `tryAcquire(key, permits)`.)*
4. **Response Metadata:** Do callers need HTTP-style headers like remaining quota and `Retry-After`? *(Yes, `RateLimitDecision` returns `allowed`, `limit`, `remaining`, `retryAfterNanos`.)*
5. **Time Source & Testability:** How do we avoid flaky wall-clock jumps and `Thread.sleep` in tests? *(Inject a monotonic `NanoClock` interface with `SystemNanoClock` in production and `FakeNanoClock` in tests.)*

### Functional Requirements (FR)
- **FR1:** Implement four interchangeable rate-limiting algorithms behind one `RateLimiter` interface:
  - `TokenBucketRateLimiter`
  - `SlidingWindowLogRateLimiter`
  - `FixedWindowCounterRateLimiter`
  - `LeakyBucketRateLimiter`
- **FR2:** Support `RateLimiterFactory` to instantiate limiters from validated `RateLimitConfig`.
- **FR3:** Support multi-permit acquisition (`tryAcquire(key, permits)`) and exact `retryAfterNanos` computation.
- **FR4:** Support `RateLimitService` with per-client-route overrides, per-route rules, and global fallback.

### Non-Functional Requirements & Core Invariants (NFR)
- **NFR1 — Exact Concurrency Safety:** Under heavy multi-threaded contention on a hot key, admitted requests must never exceed the configured quota.
- **NFR2 — Key Isolation:** Contention or throttling on `keyA` must never lock or affect `keyB`.
- **NFR3 — Monotonic Time:** All rate calculations use monotonic elapsed nanoseconds (`System.nanoTime()`), immune to NTP wall-clock skew.
- **Core Invariant 1:** `permits <= 0` throws `InvalidPermitsException`; invalid configs throw `InvalidRateLimitConfigException`.
- **Core Invariant 2:** `remaining` is always clamped to `[0, limit]`.

---

## 2. Core Entities & Mermaid Diagrams

### Class Diagram

```mermaid
classDiagram
    class NanoClock {
        <<interface>>
        +nanoTime() long
    }

    class SystemNanoClock
    class FakeNanoClock {
        -AtomicLong currentNanos
        +advance(long, TimeUnit) long
    }

    class RateLimitAlgorithm {
        <<enumeration>>
        TOKEN_BUCKET
        SLIDING_WINDOW_LOG
        FIXED_WINDOW_COUNTER
        LEAKY_BUCKET
    }

    class RateLimitConfig {
        -RateLimitAlgorithm algorithm
        -long capacity
        -double ratePerSecond
        -long windowNanos
        +tokenBucket(long, double) RateLimitConfig
        +slidingWindowLog(long, long, TimeUnit) RateLimitConfig
        +fixedWindowCounter(long, long, TimeUnit) RateLimitConfig
        +leakyBucket(long, double) RateLimitConfig
    }

    class RateLimitDecision {
        -boolean allowed
        -long limit
        -long remaining
        -long retryAfterNanos
        -RateLimitAlgorithm algorithm
        -String key
    }

    class RateLimiter {
        <<interface>>
        +algorithm() RateLimitAlgorithm
        +tryAcquire(String key, int permits) RateLimitDecision
        +tryAcquire(String key) RateLimitDecision
    }

    class TokenBucketRateLimiter
    class SlidingWindowLogRateLimiter
    class FixedWindowCounterRateLimiter
    class LeakyBucketRateLimiter

    class RateLimiterFactory {
        +create(RateLimitConfig, NanoClock) RateLimiter
    }

    class RateLimitService {
        -ConcurrentHashMap~String,RateLimiter~ ruleLimiters
        +configureRoute(String, RateLimitConfig) void
        +configureClientRoute(String, String, RateLimitConfig) void
        +allowRequest(String, String, int) RateLimitDecision
    }

    NanoClock <|.. SystemNanoClock
    NanoClock <|.. FakeNanoClock
    RateLimiter <|.. TokenBucketRateLimiter
    RateLimiter <|.. SlidingWindowLogRateLimiter
    RateLimiter <|.. FixedWindowCounterRateLimiter
    RateLimiter <|.. LeakyBucketRateLimiter
    RateLimiterFactory ..> RateLimiter : "creates"
    RateLimiterFactory ..> RateLimitConfig : "reads"
    RateLimitService o-- RateLimiter : "routes to"
    RateLimiter ..> RateLimitDecision : "returns"
    RateLimiter --> NanoClock : "reads time from"
```

---

## 3. Algorithm Comparison & Trade-offs

| Algorithm | Burst Handling | Boundary Spike? | Memory / Key | Time / Call | Best Use Case |
|---|---|---|---|---|---|
| **Token Bucket** | Allows burst up to `capacity` | No | $O(1)$ (`double tokens`, `long lastRefillNanos`) | $O(1)$ | General REST APIs allowing short bursts with steady average rate |
| **Sliding Window Log** | Up to `maxRequests` per rolling window | **No** (exact) | $O(N)$ timestamps in active window | $O(k)$ amortized eviction | Security/auth endpoints (`/api/login`), strict SLA quotas |
| **Fixed Window Counter** | Up to `maxRequests` per bucket | Yes (up to $2\times$ across boundary) | $O(1)$ (`long windowIndex`, `long count`) | $O(1)$ | High-cardinality keys where minimal memory matters most |
| **Leaky Bucket** | Smooths bursts up to `capacity` queue | No | $O(1)$ (`double waterLevel`, `long lastLeakNanos`) | $O(1)$ | Protecting downstream databases/payment gateways from spikes |

---

## 4. SOLID Principles & Design Patterns Applied

| Principle / Pattern | Where Applied | Why It Matters |
|---|---|---|
| **Single Responsibility (SRP)** | `NanoClock` (time), `RateLimitConfig` (validation), `RateLimiter` impls (quota math), `RateLimitService` (rule routing) | Each algorithm focuses purely on admission math without rule-resolution boilerplate. |
| **Open/Closed (OCP)** | `RateLimiter` + `RateLimitAlgorithm` + `RateLimiterFactory` | Adding a Sliding Window Counter (weighted hybrid) requires zero changes to callers or `RateLimitService`. |
| **Liskov Substitution (LSP)** | All 4 `RateLimiter` implementations honor the same contract (`RateLimitDecision`) | `RateLimitService` can swap algorithms per route transparently. |
| **Dependency Inversion (DIP)** | Limiters depend on `NanoClock` abstraction, not `System.nanoTime()` directly | Enables deterministic sub-millisecond testing without `Thread.sleep`. |
| **Strategy** | `TokenBucketRateLimiter`, `SlidingWindowLogRateLimiter`, `FixedWindowCounterRateLimiter`, `LeakyBucketRateLimiter` | Runtime selection of rate-limiting policy per route or client tier. |
| **Factory** | `RateLimiterFactory.create(config, clock)` | Encapsulates algorithm instantiation and constructor parameter mapping. |

---

## 5. Thread Safety, Concurrency & Deadlock Prevention

1. **Two-Level Concurrency Architecture:**
   - **Key Lookup Level:** `ConcurrentHashMap<String, BucketState>` uses lock-free reads (`get` / `computeIfAbsent`) so distinct clients/routes scale across CPU cores with zero cross-key contention.
   - **Per-Key State Level:** Each `BucketState` owns a dedicated `ReentrantLock` protecting its multi-field invariants (`tokens` + `lastRefillNanos`, `ArrayDeque<Long>`, `windowIndex` + `count`, `waterLevel` + `lastLeakNanos`).
2. **Why Per-Key `ReentrantLock` Over `AtomicReference` CAS?**
   - Under 32+ threads hammering the same hot key, optimistic CAS loops suffer spin-retry storms and heap allocations (creating new immutable state objects on every retry). A single unnested per-key `ReentrantLock` executes a ~20ns critical section in place with zero garbage allocation and zero deadlock risk (never acquires a second lock).
3. **No `FakeNanoClock` vs. Lock Ordering Issues:**
   - `FakeNanoClock.nanoTime()` uses a single `AtomicLong` read (`lock-free`), so calling `clock.nanoTime()` inside `state.lock` can never deadlock.
4. **Preventing Memory Leaks in Production:**
   - In long-running services with millions of ephemeral IPs, back the per-key map with an LRU/TTL eviction policy (e.g., evict buckets idle longer than `2 * windowDuration` or full refill time).

---

## 6. Time & Space Complexity + Interview Rapid-Fire Q&A

### Complexity Analysis
- **Token Bucket / Fixed Window / Leaky Bucket:** $O(1)$ time per `tryAcquire`, $O(1)$ space per active key.
- **Sliding Window Log:** $O(1)$ amortized time per `tryAcquire` (each timestamp is pushed once and evicted at most once), $O(R)$ space per active key where $R = \text{maxRequests}$.
- **Multi-Permit Sliding Window `retryAfterNanos`:** Computes the `(size + permits - maxRequests)`-th oldest timestamp in $O(\min(N, \text{permits}))$ to report the exact earliest nanosecond when `permits` will fit.

### Rapid-Fire Q&A
1. **Q: Why use `System.nanoTime()` instead of `System.currentTimeMillis()`?**
   *A:* `currentTimeMillis()` tracks wall-clock UTC and can jump backward or forward during NTP sync or leap seconds, corrupting elapsed refill/leak math. `nanoTime()` is strictly monotonic within a JVM.
2. **Q: How do you handle `permits > capacity`?**
   *A:* Short-circuit before acquiring/mutating bucket state and return `allowed=false` with `retryAfterNanos = Long.MAX_VALUE` so impossible requests never drain or corrupt a client's bucket.
3. **Q: How would this evolve to a Distributed Rate Limiter?**
   *A:* Replace the per-key in-memory `ReentrantLock` + `BucketState` with an atomic Redis Lua script (`EVALSHA`) executing the same state transition on Redis hashes/sorted sets, optionally layered with a local L1 token-batch cache for ultra-high QPS.

---

## 7. Compile & Run Instructions

```bash
mkdir -p /tmp/lld_classes/83_rate_limiter
javac -d /tmp/lld_classes/83_rate_limiter /Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/83_rate_limiter/RateLimiterSystem.java
java -cp /tmp/lld_classes/83_rate_limiter RateLimiterSystem
```
