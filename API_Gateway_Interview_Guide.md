# API Gateway (Routing, Authentication & Throttling) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for an **API Gateway** end-to-end—covering **Control Plane vs. Data Plane**, **Radix/Trie Dynamic Routing**, **Stateless JWT/JWKS & API Key Auth**, **Distributed Throttling & Load Shedding**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Dynamic Routing, AuthN/coarse AuthZ, Throttling/Rate Limiting, Protocol/Header Transform, Circuit Breaking. **NFR:** `< 5–10 ms` p99 gateway overhead, `99.99%` availability, `100K–1M+ QPS`, zero-downtime hot reload. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | QPS (`100K` peak), gateway node sizing (non-blocking I/O like Envoy/Netty/Go), memory for route trie + JWKS cache (`< 50 MB`), Redis shards for rate-limit state (`~1–2 GB`). |
| **09–13 min** | **3. Control vs. Data Plane & Contracts** | Separate **Control Plane** (Config DB + Validation + Push/xDS) from **Data Plane** (stateless proxy workers). Route/Auth/Throttle YAML schema & HTTP error semantics (`401`, `403`, `429`, `503`, `504`). |
| **13–17 min** | **4. High-Level Design (HLD)** | Draw full request path: `Client -> L4 LB -> Gateway Fleet (Filter Pipeline) -> Upstreams`, plus side paths (`Redis`, `JWKS/IdP`, `Control Plane`, `Kafka/Telemetry`). |
| **17–24 min** | **5. Deep Dive #1: Dynamic Routing & Resilience** | **Radix/Trie** route matching (`O(segments)` vs `O(R)` regex), weighted canary splitting, connection pooling (`HTTP/2`), upstream **Circuit Breaker** & **Bulkhead** (load shedding). |
| **24–31 min** | **6. Deep Dive #2: Authentication & Security** | **JWT + local JWKS cache** (zero-hop verification!), `kid` rotation with SingleFlight, **API Key hashing**, revocation trade-offs, stripping spoofed headers (`X-User-Id`), downstream mTLS. |
| **31–36 min** | **7. Deep Dive #3: Throttling & Backpressure** | Multi-tier limits (IP/User/Route), **Token Bucket** + atomic **Redis Lua**, local L1 micro-batching for hot keys, `FAIL_OPEN` vs `FAIL_CLOSED`, adaptive concurrency limits. |
| **36–42 min** | **8. LLD (Low-Level Design)** | **Chain of Responsibility** (`FilterChain`), **Radix/Trie** (`RouteTrie`), **Strategy** (`Authenticator`, `RateLimiter`, `LoadBalancer`), **Atomic Snapshot Swap** for lock-free config reload. |
| **42–45 min** | **9. Ops, Edge Cases & Follow-ups** | Control plane outage survival (LKG snapshot), thundering herd on JWKS expiry, non-blocking event-loop I/O vs thread-per-request, rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Dynamic Request Routing:** Route incoming HTTP/gRPC requests based on `host`, `method`, `path` (exact, parameterized `/users/{id}`, prefix/wildcard), and headers/query params to backend service clusters, supporting **weighted canary / blue-green splits**.
2. **Authentication & Coarse Authorization:** Verify caller identity via **JWT (OAuth2/OIDC)**, **API Keys**, or **mTLS**; enforce route-level scopes/roles; inject trusted identity context (`X-Auth-User-Id`, signed internal JWT) and **strip untrusted client headers**.
3. **Throttling & Rate Limiting:** Enforce per-user, per-tenant, per-IP, and per-route rate limits (returning `429 Too Many Requests` + `Retry-After`) plus **concurrent in-flight request limits** to prevent cascading upstream failures.
4. **Cross-Cutting Edge Concerns:** TLS termination, request/response header mutation, request ID injection (`X-Request-Id`), timeouts, retries (idempotent methods only), circuit breaking, and async access logging/metrics.

### Non-Functional Requirements (NFR)
1. **Ultra-Low Latency Overhead:** The gateway sits on the hot path of **100% of external traffic** $\rightarrow$ added gateway latency must be **p99 < 5–10 ms** (excluding upstream time).
2. **Extreme Availability (99.99%+):** Single gateway node or Control Plane failure must **never** drop traffic. Data plane operates independently using a **Last-Known-Good (LKG)** in-memory config snapshot.
3. **High Throughput & Horizontal Scalability:** Handle **100K–1M+ QPS** and **millions of concurrent keep-alive connections** using non-blocking event-driven I/O (`epoll`/`kqueue`, Envoy/NGINX/Netty/Go).
4. **Zero-Downtime Hot Reload:** Route, auth, and rate-limit updates propagate globally in **< 1–5 seconds** without dropping in-flight connections or restarting processes.
5. **Security & Isolation:** Zero trust on incoming headers; fail-closed on auth errors (`401`/`403`); configurable fail-open vs fail-closed on Redis rate-limiter outage.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll focus on an L7 Edge API Gateway handling dynamic routing, JWT/API-key authentication, and distributed throttling—assuming ~100K peak QPS, <10ms p99 gateway overhead, and independent Control vs. Data Planes. Does that match what you want to prioritize?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

State simple, clean numbers:

### Traffic & Connections
- **Peak Traffic:** **100,000 QPS** (avg ~25K QPS, 4x peak).
- **Avg Payload:** 2 KB request + 8 KB response = **10 KB/req**.
  - Bandwidth: $100{,}000 \times 10\text{ KB/s} = \mathbf{1\text{ GB/s}} \approx \mathbf{8\text{ Gbps}}$ egress.
- **Concurrent Connections:** Suppose average end-to-end latency is `100 ms` with persistent HTTP/2 keep-alive clients:
  - Active requests in flight (Little's Law): $L = \lambda \times W = 100{,}000 \times 0.1 = \mathbf{10{,}000\text{ active requests}}$.
  - Idle keep-alive TCP/TLS connections: e.g. **500K–1M open sockets** across the fleet.

### Gateway Fleet Sizing (Data Plane)
- An event-driven proxy (Envoy / Go / Netty) on an 8-vCPU / 16 GB RAM VM handles **~10,000–20,000 RPS** (with TLS termination + JWT crypto verify + routing).
- For **100K QPS** with 2x safety headroom ($\rightarrow$ 200K QPS): **~15–20 gateway instances** spread across 3 Availability Zones behind an L4 Network Load Balancer (NLB).

### Memory Footprint
1. **Per Gateway Node (In-Memory):**
   - `10,000` routes in a Radix/Trie + compiled metadata: **< 10 MB**.
   - JWKS public keys + L1 API key LRU cache (100K hot keys $\times$ 256 B): **~25 MB**.
   - Total config + auth memory per gateway: **< 50 MB** (easily fits in RAM!).
2. **Distributed Rate Limiter (Redis Cluster):**
   - `10M` active rate-limit keys/min $\times$ `~100 B/key` (Token Bucket / Sliding Window Counter) = **~1 GB RAM** across **4–6 Redis shards**.

---

## 3. Control Plane vs. Data Plane & Contracts (09–13 min)

The **single most important architectural principle** of an API Gateway is separating the **Data Plane** from the **Control Plane**:

| Plane | Responsibility | Availability Requirement | Latency Budget |
| :--- | :--- | :--- | :--- |
| **Data Plane** | Terminates TLS, matches routes, validates auth, checks rate limits, proxies to upstreams. **Zero DB calls on hot path.** | **99.999%** (Must survive Control Plane outage!) | **< 5–10 ms p99** |
| **Control Plane** | Admin API/UI, validates route/rule configs, persists to DB/etcd, compiles & pushes immutable snapshots (xDS/gRPC stream) to Data Plane. | **99.9%** | Seconds (async propagation) |

### Declarative Route + Policy Configuration Schema
```yaml
routes:
  - id: "orders-create-v1"
    hosts: ["api.example.com"]
    methods: ["POST"]
    path: "/v1/orders/{order_id}"
    auth:
      mode: "JWT"                  # NONE | API_KEY | JWT | MTLS
      required_scopes: ["orders:write"]
    rate_limit:
      key: "user:{sub}:orders_write"
      algorithm: "TOKEN_BUCKET"
      capacity: 20
      refill_per_sec: 5
      failure_mode: "FAIL_OPEN"
    upstreams:
      - cluster: "orders-v1"
        weight: 90
      - cluster: "orders-v2-canary"
        weight: 10
    timeout_ms: 2000
    max_concurrent: 500            # Bulkhead / load shedding
    retries: 0                     # Never auto-retry non-idempotent POST!
```

### Standard Gateway Error Codes (Know These Cold!)
- **`401 Unauthorized`**: Missing, expired, or invalid signature on JWT / API Key.
- **`403 Forbidden`**: Valid identity, but missing required scope/role (or IP blocklisted).
- **`404 Not Found`**: No route matched host + method + path.
- **`429 Too Many Requests`**: Rate limit exceeded (`X-RateLimit-Limit`, `X-RateLimit-Remaining`, `Retry-After`).
- **`503 Service Unavailable`**: Upstream circuit breaker OPEN, no healthy endpoints, or gateway **load shedding** triggered.
- **`504 Gateway Timeout`**: Upstream did not respond within route `timeout_ms`.

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    Client(["Clients (Mobile / Web / B2B)"]) --> Edge["Anycast DNS / CDN / WAF"]
    Edge --> L4["L4 Network Load Balancer\n(ECMP / Maglev)"]

    subgraph DataPlane ["Data Plane — Stateless API Gateway Fleet (Multi-AZ)"]
        L4 --> GW["API Gateway Nodes\n(Event Loop + Filter Pipeline:\nTrie Router -> Auth -> RateLimit -> Proxy)"]
    end

    subgraph ControlPlane ["Control Plane (Out-of-Band)"]
        Admin["Admin API / GitOps CI"] --> ConfigDB[("Config Store\netcd / Postgres")]
        ConfigDB --> ConfigPush["Config Distributor\n(gRPC / xDS Stream + Versioning)"]
        ConfigPush -.->|"Atomic Snapshot Push\n(LKG cached on disk/RAM)"| GW
    end

    subgraph SharedInfra ["Auth, Rate Limit & Discovery"]
        IdP["Identity Provider (OIDC / JWKS)"] -.->|"Async JWKS Poll / SingleFlight"| GW
        GW <-->|"Atomic Lua Check (<2ms)"| Redis[("Redis Cluster\nRate Limits + API Key L2")]
        SD["Service Discovery\n(Consul / K8s Endpoints)"] -.->|"Healthy Endpoint List"| GW
    end

    GW -->|"mTLS + X-Auth-User-Id"| SvcA["Orders Service\n(v1: 90%, v2: 10%)"]
    GW -->|"mTLS + X-Auth-User-Id"| SvcB["Users Service"]
    GW -.->|"Async Buffered Logs / Metrics"| Kafka["Kafka / OTel Collector"]
```

### End-to-End Request Lifecycle (100% In-Memory Except 1 Optional Redis Hop)
1. **TLS Termination & Connection Reuse:** Client hits L4 LB $\rightarrow$ Gateway node terminates TLS using session tickets/resumption.
2. **Filter 1 — Request Context & Sanitization:** Generate `X-Request-Id`, record start timestamp, **strip any client-supplied internal headers** (`X-Auth-User-Id`, `X-Auth-Scopes`) to prevent header-spoofing attacks.
3. **Filter 2 — Route Matching (`< 0.1 ms`):** Look up `(host, method, path)` in the **in-memory Radix/Trie**. Extract path params (`order_id`) and attach route policy. If no match $\rightarrow$ `404`.
4. **Filter 3 — Authentication (`< 0.5 ms`):**
   - If `JWT`: verify signature locally using cached JWKS public key + check `exp`, `iss`, `aud`, and `required_scopes`. **Zero external network call!**
   - If `API_KEY`: hash key (`HMAC-SHA256`), check **L1 local LRU cache** $\rightarrow$ fallback to **Redis** on miss.
   - Inject trusted `X-Auth-User-Id`, `X-Auth-Tenant`, `X-Auth-Scopes`.
5. **Filter 4 — Throttling (`< 1–2 ms`):** Check **L1 micro-bucket** (if enabled) or run single-RTT **Redis Lua** Token Bucket check. If denied $\rightarrow$ short-circuit `429` + `Retry-After`.
6. **Filter 5 — Upstream Proxy & Resilience:** Check **Bulkhead** (max concurrent) and **Circuit Breaker**, pick healthy upstream via **Weighted/Consistent LB**, forward over **pooled HTTP/2 connection** with strict `timeout_ms`.
7. **Response & Async Telemetry:** Attach `X-RateLimit-*` + `X-Request-Id` headers, stream response back, emit access log/metric asynchronously (non-blocking ring buffer $\rightarrow$ Kafka/OTel).

---

## 5. Deep Dive #1: Dynamic Routing & Upstream Resilience (17–24 min)

### 5.1 Why Regex Lists Fail at Scale (Radix / Segment Trie)
- **Naive approach:** Iterate over `R = 5,000` regex routes linearly $\rightarrow$ `O(R)` per request, vulnerable to **ReDoS** (catastrophic backtracking) and ambiguous ordering.
- **Production approach:** Compile routes into a **Segment Trie / Radix Tree** per `(host, method)`:
  - Time complexity: **$O(k)$** where $k$ is the number of URL path segments (typically `3–8`), **independent of total route count** (`10` or `50,000` routes take the same ~50 microseconds!).
  - **Deterministic Precedence Rule** at each tree node:
    1. **Exact static match** (`/users/me`) — highest priority
    2. **Parameterized segment** (`/users/{id}`) — captures `id`
    3. **Prefix / Wildcard** (`/users/*` or `/static/**`) — lowest priority (fallback)
  - **Backtracking note:** If `/users/{id}/settings` fails to match deeper, backtrack to `/users/*` wildcard if present.

### 5.2 Upstream Load Balancing & Canary Traffic Splitting
- **Service Discovery Integration:** Gateway subscribes to K8s Endpoints / Consul / Eureka and maintains a healthy endpoint pool per cluster using **passive health checks** (e.g., 5 consecutive `5xx`s eject an instance for 30s) + **active health probes** (`/healthz`).
- **Weighted Traffic Splitting (Canary / Blue-Green):**
  - Pick target cluster first using cumulative weights (`v1: 90%`, `v2: 10%`), or deterministic hash on `tenant_id` / `user_id` for **sticky canaries** (so the same user doesn't flip between v1 and v2 on refresh!).
- **Endpoint Selection inside Cluster:**
  - **Power of Two Choices (P2C) + Least Requests:** Pick 2 random healthy backends, route to the one with fewer active requests. Avoids Round-Robin's herd/slow-node problem without `O(N)` scan!

### 5.3 Connection Pooling, Timeouts, Retries & Circuit Breakers
1. **Connection Pooling:** Never open a new TCP+TLS socket per upstream call. Maintain persistent **HTTP/2** (multiplexed) or **HTTP/1.1 keep-alive** connection pools per upstream worker thread (`thread-local` pools avoid mutex contention!).
2. **Timeouts & Deadlines:** Always set `connect_timeout` (e.g., `200ms`) + `request_timeout` (per route). Propagate remaining deadline via header (`X-Request-Deadline`) so upstreams abort abandoned work.
3. **Safe Retries:** Retry **only** on connection failure / `503` for **idempotent methods** (`GET`, `HEAD`, `PUT`, `DELETE`, or requests carrying an `Idempotency-Key`), with **exponential backoff + jitter** and a **retry budget** (max 10–20% of total traffic can be retries to prevent retry storms!).
4. **Circuit Breaker + Bulkhead (Isolation):**
   - Track error rate / consecutive timeouts per upstream cluster. Trip **OPEN** for `cooldown_sec` $\rightarrow$ fail fast with `503` instead of hanging gateway sockets!
   - **Bulkhead (`max_concurrent`):** Cap in-flight requests per upstream (e.g., `orders-service` gets max 500 concurrent requests) so a slow `analytics-service` cannot exhaust all gateway file descriptors and starve `checkout-service`!

---

## 6. Deep Dive #2: Authentication & Security at the Edge (24–31 min)

### 6.1 AuthN vs. AuthZ Boundary
- **Gateway owns Authentication (AuthN)** ("Who is this caller?") + **Coarse Authorization** (route-level RBAC / OAuth scopes like `orders:write`, tenant membership).
- **Backend Microservices own Fine-Grained Authorization** ("Does `user_42` own `order_99`?"), because only the service owns the resource ownership DB.

### 6.2 Stateless JWT + Local JWKS Cache (Zero-Hop Auth!)
```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant GW as API Gateway
    participant IdP as Identity Provider (JWKS)
    participant SVC as Upstream Service

    Note over GW,IdP: Background refresh every 5-15 min
    C->>GW: GET /v1/orders + Authorization: Bearer <JWT(kid=k2)>
    GW->>GW: 1. Lookup public key k2 in local JWKS cache
    alt Key k2 missing (Key Rotation!)
        GW->>IdP: SingleFlight GET /.well-known/jwks.json (rate-limited)
        IdP-->>GW: Public Keys {k1, k2}
    end
    GW->>GW: 2. Verify RS256/ES256 sig + exp/iss/aud/scopes
    GW->>GW: 3. Strip client X-Auth-* headers, inject verified identity
    GW->>SVC: Forward request + X-Auth-User-Id + mTLS
```

- **Key Rotation (`kid` miss) & Thundering Herd:** When the IdP rotates signing keys, thousands of requests suddenly arrive with a new `kid`. Use **SingleFlight** (coalesce concurrent cache-miss refreshes into 1 HTTP call to IdP) + a **negative cache cooldown** (e.g., 10s) so attackers sending random `kid`s cannot DDoS your IdP!
- **Revocation Trade-off:**
  - *Problem:* Pure stateless JWTs cannot be revoked before `exp`.
  - *Solution:* Keep Access Tokens **short-lived (5–15 min)** + Refresh Tokens at the IdP. For high-security events (account compromise / logout-all), check a tiny **Redis Revocation Set** (`revoked:jti:<id>` or `revoked_before:<user_id>`) with TTL = max JWT lifetime.

### 6.3 API Keys & Opaque Tokens (B2B / Partner Traffic)
- Never store raw API keys in DB/Redis. Store **`HMAC-SHA256(secret_pepper, raw_key)`** (fast `O(1)` lookup, unlike bcrypt which burns CPU at 100K QPS!).
- Cache `(key_hash -> tenant_id, tier, scopes)` in **L1 in-memory LRU (60s TTL)** + **L2 Redis**. Negative-cache invalid keys briefly (5–10s) to stop brute-force floods from hitting Redis.

### 6.4 Preventing Header Spoofing & Securing Downstream
- **Rule #1:** Always **delete/overwrite** `X-Auth-User-Id`, `X-Auth-Tenant-Id`, `X-Auth-Scopes` on ingress before forwarding—never trust client-sent internal headers!
- **Defense in Depth:** Authenticate gateway-to-backend traffic via **mTLS (SPIFFE/Service Mesh)** or sign an **internal short-lived JWT** (`X-Internal-Auth`) so a compromised internal pod cannot forge calls bypassing the gateway.

---

## 7. Deep Dive #3: Throttling, Rate Limiting & Backpressure (31–36 min)

*(Keep this crisp—reference Distributed Rate Limiter mechanics without getting bogged down!)*

1. **Multi-Layer Throttling Pipeline:**
   - **Layer 1 (Edge/WAF):** L4 SYN floods & coarse IP DDoS drop before hitting gateway.
   - **Layer 2 (Gateway Pre-Auth):** Tight per-IP rate limit on unauthenticated/expensive endpoints (e.g. `POST /login` = 10 req/min/IP).
   - **Layer 3 (Gateway Post-Auth):** Per-`tenant_id` / `user_id` + `route_id` quota using **Token Bucket** (allows controlled bursts, `O(1)` 2 numbers in Redis) or **Sliding Window Counter** (smooths boundary spikes).
2. **Atomicity & Latency:**
   - Execute rate-limit check in a **single Redis Lua script** (`< 2 ms`).
   - **Hot-Key Optimization (L1 Local Micro-Batching):** For mega-tenants (`100K RPS` on one key), gateway nodes acquire batches of e.g. `100` tokens from Redis every few ms and decrement locally in memory—cutting Redis QPS by **100x**!
3. **Failure Mode Policy:**
   - Standard APIs: **`FAIL_OPEN`** with a Circuit Breaker on Redis (never take down production if Redis hiccups).
   - Security/Billing/LLM-inference endpoints: **`FAIL_CLOSED`** or fall back to conservative **local per-node limits** (`limit / num_gateways`).
4. **Adaptive Load Shedding (Self-Protection):**
   - Rate limiting protects against *abusive clients*; **Load Shedding** protects the *gateway & backends* when traffic exceeds total capacity or upstream latency spikes (`CPU > 85%` or `in_flight > limit` $\rightarrow$ immediately drop lowest-priority requests with `503` + `Retry-After`).

---

## 8. Low-Level Design (LLD) (36–42 min)

Draw this clean class hierarchy on the whiteboard—emphasize **Design Patterns** and **Zero Lock Contention**:

```mermaid
classDiagram
    class ApiGateway {
        -AtomicReference~GatewaySnapshot~ snapshot
        -FilterChainFactory chainFactory
        +handle(HttpRequest) HttpResponse
        +reload(GatewaySnapshot) void
    }
    class GatewaySnapshot {
        +int version
        +RouteTrie router
        +Map~String, UpstreamCluster~ clusters
    }
    class Filter {
        <<interface>>
        +doFilter(RequestContext, FilterChain) HttpResponse
    }
    class RouteTrie {
        -TrieNode root
        +addRoute(RouteConfig) void
        +match(method, host, path) RouteMatch
    }
    class Authenticator {
        <<interface>>
        +authenticate(HttpRequest) AuthIdentity
    }
    class RateLimiter {
        <<interface>>
        +allow(key, rule) RateLimitDecision
    }
    class UpstreamCluster {
        -LoadBalancer lb
        -CircuitBreaker breaker
        -Semaphore bulkhead
        +forward(RequestContext) HttpResponse
    }

    ApiGateway --> GatewaySnapshot : atomic swap
    GatewaySnapshot --> RouteTrie
    GatewaySnapshot --> UpstreamCluster
    ApiGateway --> Filter : Chain of Responsibility
    Filter <|-- TracingFilter
    Filter <|-- AuthFilter
    Filter <|-- RateLimitFilter
    Filter <|-- UpstreamProxyFilter
    AuthFilter --> Authenticator : Strategy
    RateLimitFilter --> RateLimiter : Strategy
```

### Key LLD Patterns & Why They Impress Interviewers
1. **Chain of Responsibility (`FilterChain`):** Clean composable pipeline (`Tracing -> Routing -> Auth -> RateLimit -> HeaderTransform -> UpstreamProxy`). Adding a new feature (e.g., CORS, WAF, Caching) is **Open/Closed**—just insert a `Filter`.
2. **Radix / Segment Trie (`RouteTrie`):** Deterministic `O(segments)` route resolution with priority `exact > :param > *wildcard` and parameter extraction.
3. **Immutable Config Snapshot + Atomic Swap (`GatewaySnapshot`):** Control plane builds a brand-new `RouteTrie` + `Cluster` map off the hot path, validates it, and swaps a single pointer/reference (`snapshot`). In-flight requests finish safely on the old snapshot; new requests immediately use the new one—**zero read locks on the hot path!**
4. **Strategy Pattern (`Authenticator`, `RateLimiter`, `LoadBalancer`):** Decouples `JwtAuthenticator`, `ApiKeyAuthenticator`, `TokenBucketRateLimiter`, and `WeightedCanaryLoadBalancer`.
5. **Resilience Wrappers (`CircuitBreaker` + `Bulkhead`):** Prevents slow upstreams from exhausting gateway threads/connections.

*(See runnable reference implementation in [api_gateway_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/api_gateway_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **Control Plane Outage:** Gateway caches the **Last-Known-Good (LKG)** snapshot on local disk too, so even if a node restarts while Control Plane is down, it boots and serves traffic!
- **Observability (Golden Signals):** Emit per-route latency histograms (`gateway_overhead_ms` vs `upstream_latency_ms`—critical so you know who to blame!), `4xx`/`5xx` rates, `429` throttle counts, circuit-breaker state transitions, and distributed trace headers (`traceparent` / W3C Trace Context).
- **Config Validation & Canary Rollout:** Validate route syntax + run dry-run/shadow routing in Control Plane before pushing to Data Plane; roll out config versions canary-style (`5% -> 25% -> 100%`) with instant rollback by version ID.

### Top 10 Rapid-Fire Interview Follow-ups
1. **Why Envoy/NGINX/Go (event loop) over a traditional thread-per-request server?**
   - Gateways are I/O-bound waiting on upstream sockets. Thread-per-request wastes ~1 MB stack/thread and burns CPU on context switches under 100K connections (Slowloris vulnerability), whereas `epoll`/`kqueue` event loops multiplex 100K+ sockets on a handful of threads.
2. **How do you handle a Redis outage during rate limiting?**
   - Wrap Redis calls in a **Circuit Breaker** + `2–5 ms` timeout. Default to **`FAIL_OPEN`** for general APIs (or degrade to local per-node in-memory limits) and **`FAIL_CLOSED`** only for security-critical endpoints like `/login` or `/otp`.
3. **How do you prevent a client from spoofing `X-Forwarded-For` or `X-Auth-User-Id`?**
   - Strip/overwrite all `X-Auth-*` headers at ingress. For IP, take the **rightmost** IP appended by your own trusted L4/CDN proxy, never the leftmost client-supplied header value.
4. **How do you handle JWT key rotation without dropping requests?**
   - IdP publishes both old + new public keys in `/.well-known/jwks.json` before signing with the new `kid`. Gateway caches keys and uses **SingleFlight** + negative-cache cooldown on unknown `kid` to fetch updates safely.
5. **What if a route needs both per-IP and per-user rate limits?**
   - Run multiple rules in priority/chain order (e.g., coarse `IP` limit pre-auth to stop unauthenticated floods, then `user_id`/`tenant_id` tier limit post-auth), and return the tightest `X-RateLimit-Remaining` header.
6. **How do you handle long-lived WebSockets / Server-Sent Events / gRPC streaming?**
   - Separate connection timeouts from idle stream timeouts; support HTTP/2 end-to-end (for gRPC) and `Upgrade: websocket` tunneling; enforce **max concurrent connections per tenant** instead of per-request rate limits.
7. **How do you avoid hot-key bottlenecks in Redis for a massive tenant (e.g., 200K RPS)?**
   - Use **L1 local micro-batching** (reserve 100 tokens at a time from Redis into gateway RAM) or **key sharding** across $K$ Redis keys with `limit / K` per shard.
8. **Should the API Gateway do response aggregation (BFF pattern)?**
   - Keep the **Core Edge Gateway** thin (routing, auth, throttling, TLS)—no business logic! If clients need fan-out aggregation, place a dedicated **BFF / GraphQL Federation layer** *behind* the gateway so gateway reliability stays 99.999%.
9. **How do you support multi-region active-active?**
   - Route users via **GeoDNS / Anycast** to the nearest region's Gateway + local regional Redis + local regional microservices. Sync Control Plane configs globally; keep rate-limit state regional (accepting slight cross-region slack, or sync async via CRDT/gossip if strict).
10. **What if an upstream takes 30s and the client disconnects after 1s?**
    - Propagate client-disconnect cancellation (`context.Done()` / HTTP/2 `RST_STREAM`) to the upstream connection so backends immediately abort wasted DB/compute work.

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: we separated the **Control Plane** (validated config push with LKG fallback) from a stateless, event-driven **Data Plane**. Every request flows through an in-memory **Filter Pipeline**: header sanitization $\rightarrow$ **$O(\text{segments})$ Radix/Trie routing** $\rightarrow$ **zero-hop JWT/JWKS** (or hashed L1/Redis API key) authentication $\rightarrow$ **Token Bucket Redis Lua** throttling $\rightarrow$ **Bulkhead + Circuit Breaker** protected **HTTP/2 pooled** upstreams. This keeps gateway overhead under **5–10 ms p99** while scaling horizontally to **100K–1M+ QPS**."*
