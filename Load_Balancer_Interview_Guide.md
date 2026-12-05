# Load Balancer (Routing Algorithms & Health Checks) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Distributed Load Balancer** end-to-end—covering **L4 vs. L7 architecture**, **Routing Algorithms (Smooth WRR, P2C, Peak EWMA, Consistent Hashing/Maglev)**, **Active & Passive Health Checks (Hysteresis, Panic Threshold, Draining)**, **BGP/ECMP High Availability**, and **clean LLD**—without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | Functional (L4/L7 routing, pluggable algorithms, active/passive health checks, graceful draining, TLS termination), Non-functional (`< 1–5 ms` added latency, `1M+ RPS`, `99.999%` HA, zero SPOF). |
| **05–09 min** | **2. Back-of-the-Envelope Math** | Throughput (`1M RPS`), concurrent connections via Little's Law, conntrack/TLS RAM per LB node, and **health-check storm math** (`LBs × Backends`). |
| **09–13 min** | **3. L4 vs. L7 & Control/Data Plane** | VIP abstraction, L4 (NAT / DSR / Maglev) vs L7 (Envoy/HTTP proxy), Control Plane (Service Discovery + Health Aggregator) vs Data Plane (lock-free endpoint snapshots). |
| **13–23 min** | **4. Deep Dive #1: Routing Algorithms** | Round Robin, **Smooth Weighted RR**, Least Connections, **Power of Two Choices (P2C)**, **Peak EWMA**, and **Consistent Hashing + Bounded Load / Maglev**. |
| **23–32 min** | **5. Deep Dive #2: Health Checks & Lifecycle** | Active L4/L7 probes (`/livez` vs `/readyz`), **hysteresis thresholds**, **passive outlier detection** (gray failures), **panic threshold (50%)**, **graceful draining**, and **slow start**. |
| **32–40 min** | **6. LLD (Low-Level Design)** | Class diagram, **Strategy** (`RoutingStrategy`), **State** (`HEALTHY`/`UNHEALTHY`/`DRAINING`), **Copy-on-Write Snapshot** for lock-free hot path, atomic active-connection counters. |
| **40–45 min** | **7. HA, Scale & Follow-ups** | **DNS + BGP Anycast + ECMP** (load balancing the load balancers!), TLS offloading, sticky sessions vs stateless backends, observability, and rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Traffic Distribution (L4 & L7):** Accept client traffic on a **Virtual IP (VIP)** and distribute it across a dynamic pool of backend servers at **Layer 4** (TCP/UDP) and/or **Layer 7** (HTTP/1.1, HTTP/2, gRPC, WebSockets).
2. **Pluggable Routing Algorithms:** Support Round Robin, Weighted Round Robin, Least Connections, Power of Two Choices (P2C), Latency-aware (EWMA), and Consistent Hashing (for cache affinity / sticky sessions).
3. **Health Checking & Outlier Ejection:**
   - **Active Health Checks:** Periodic probes (TCP handshake, HTTP `/readyz`, gRPC health check) to detect crashed or unready backends.
   - **Passive Health Checks:** Inspect live responses (`5xx`, timeouts, connection resets) to eject "gray-failure" servers quickly.
4. **Dynamic Membership & Graceful Draining:** Add/remove backends dynamically via Service Discovery without dropping in-flight requests (`DRAINING` state).
5. **TLS Termination & Connection Multiplexing (L7):** Terminate TLS at the LB edge and reuse persistent keep-alive connections to backends.

### Non-Functional Requirements (NFR)
1. **Ultra-Low Latency Overhead:** Added latency must be **< 1 ms (L4)** and **< 2–5 ms p99 (L7)**.
2. **Massive Throughput & Scalability:** Scale horizontally to **1M–10M+ RPS** and **millions of concurrent connections** (`100+ Gbps`).
3. **High Availability (99.999%) & Zero SPOF:** Failure of any single LB node or Availability Zone must automatically reroute traffic in `< 1–3 s` without dropping the VIP.
4. **Fast Health Convergence:** Detect a dead backend and stop routing to it within **2–5 seconds** without causing false-positive cascading outages.

> **Interview Tip — Ask 3 crisp clarifying questions, then lock defaults:**
> *"Are we designing an L4 packet-level load balancer, an L7 reverse-proxy load balancer, or a two-tier L4 → L7 fleet? Should we optimize for uniform stateless backends or stateful/cache-heavy backends requiring consistent hashing? And what is our target scale (e.g., 1M RPS, 5,000 backends)?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### 1. Throughput & LB Fleet Sizing
- Target peak traffic: **1,000,000 RPS**, average response size = **10 KB**.
- Total egress bandwidth: $10^6 \times 10\text{ KB} = 10\text{ GB/s} = \mathbf{80\text{ Gbps}}$ (well within multi-100G NIC capacity across a small fleet).
- **L7 Proxy capacity** (TLS termination + HTTP parsing): a single modern 32–64 vCPU node (e.g., Envoy/NGINX) handles **~50k–100k RPS** $\rightarrow$ **15–20 L7 LB nodes** (with 2x headroom = **30–40 nodes**).
- **L4 Packet Forwarder capacity** (XDP/DPDK/IPVS): handles **5M–10M packets/sec** per node $\rightarrow$ **2–4 active L4 nodes** easily saturate a 100 Gbps NIC.

### 2. Concurrent Connections & Memory (Little's Law)
- Suppose average request latency $W = 50\text{ ms}$ ($0.05\text{ s}$) at $\lambda = 10^6\text{ RPS}$:
  - Active in-flight requests: $L = \lambda \times W = 10^6 \times 0.05 = \mathbf{50{,}000}$ concurrent active requests.
  - With HTTP keep-alive / mobile clients holding idle sockets open (say **2M concurrent client TCP connections** across 40 LBs = **50k connections/LB**):
  - Per-connection memory: TCP socket buffer + conntrack (`~500 B`) + TLS session state (`~3 KB`) $\approx \mathbf{4\text{ KB/conn}}$.
  - $50{,}000 \times 4\text{ KB} \approx \mathbf{200\text{ MB RAM/LB}}$ (trivially fits in memory; ephemeral port exhaustion on backend side is avoided via connection pooling or multiple source IPs).

### 3. Health-Check Storm Math (Crucial!)
- Suppose we have **5,000 backends** and **50 LB nodes**.
- If *every* LB independently probes *every* backend every `1 s`:
  $$50 \times 5{,}000 = \mathbf{250{,}000\text{ health-check req/sec}}$$
  Each backend receives **50 `/readyz` requests/sec** just from health checks! At 200 LB nodes, that's 200 req/s of pure probe overhead per server.
- **Takeaway:** At large scale, you must either **partition/coordinate active probing** in a Control Plane (or use **gossip / centralized Health Aggregator**), jitter probe timers, or keep probes ultra-cheap.

---

## 3. L4 vs. L7 & Control Plane vs. Data Plane (09–13 min)

### L4 vs. L7 Load Balancing
| Dimension | Layer 4 (Transport: TCP/UDP) | Layer 7 (Application: HTTP/gRPC) |
| :--- | :--- | :--- |
| **Inspects** | 5-tuple (`srcIP, srcPort, dstIP, dstPort, proto`) | URL path, headers, cookies, JWT, method, body |
| **Connection Model** | **Pass-through / Packet rewriting** (NAT, IP-in-IP, or **DSR**) | **Terminates client TCP+TLS**; opens separate pooled TCP to backend |
| **Latency & CPU** | **< 100 µs** (kernel XDP/eBPF or DPDK) | **1–5 ms** (user-space TLS + HTTP parsing) |
| **Smart Features** | Fast DDoS absorption, ECMP/Maglev, DSR | Path routing (`/api` vs `/static`), retries, auth, WAF, circuit breaking |
| **Production Pattern** | **Tier 1 (Edge):** L4 absorbs connections & balances across L7 tier | **Tier 2 (Proxy):** L7 routes to microservices |

#### Bonus Architecture Point: Direct Server Return (DSR) at L4
- In standard **NAT mode**, both ingress (small HTTP `GET`, 500 B) and egress (large video/image response, 5 MB) pass through the L4 LB—making the LB's egress NIC the bottleneck.
- In **DSR**, the L4 LB rewrites only the **destination MAC address** (or encapsulates in IPIP/GRE) to the chosen backend, which has the VIP configured on its loopback (`lo`) interface. The backend responds **directly to the client**, bypassing the LB completely!

### High-Level Architecture (Control Plane vs. Data Plane)

```mermaid
flowchart TB
    Clients(["Clients"]) --> DNS["Geo-DNS / Anycast VIP"]
    DNS --> ECMP["L3 Border Routers (BGP ECMP)"]

    subgraph Tier1 ["Tier 1: L4 Load Balancers (Stateless Maglev / IPVS)"]
        L4A["L4 LB-1"]
        L4B["L4 LB-2"]
    end

    subgraph Tier2 ["Tier 2: L7 Proxy Fleet (Data Plane - Envoy / NGINX)"]
        L7A["L7 LB-1\n(In-Memory Snapshot)"]
        L7B["L7 LB-2\n(In-Memory Snapshot)"]
    end

    ECMP --> L4A & L4B
    L4A & L4B --> L7A & L7B
    L7A & L7B -->|"Pooled HTTP/2 / gRPC"| Backends["Backend Pool\n(S1, S2, S3...)"]

    subgraph ControlPlane ["Control Plane (Out-of-Band)"]
        SD["Service Discovery\n(etcd / Consul / K8s)"] --> Ctrl["LB Control Plane\n(xDS / Config Server)"]
        HC["Health Check Aggregator\n(Active Probe Fleet)"] --> Ctrl
        Ctrl -.->|"Push Immutable Pool Snapshot\n(< 500 ms)"| Tier2
        Ctrl -.->|"Update Maglev Hash Table"| Tier1
    end
```

**Why separate Control Plane & Data Plane?**
- **Data Plane** never calls etcd/DB on a request's critical path. It reads an **immutable in-memory snapshot** of healthy backends (`O(1)` or `O(log N)` lock-free).
- **Control Plane** handles service registration, routing rules, TLS certs, and coordinated health probing, pushing delta updates (like Envoy **xDS**) asynchronously. If the Control Plane dies, the Data Plane **continues serving traffic** using its last known snapshot!

---

## 4. Deep Dive #1: Routing Algorithms (13–23 min)

In the interview, group routing algorithms into **3 families** and explain *when each breaks* and *which one you recommend by default*.

### Family A: Static Algorithms (Zero Runtime Feedback)

1. **Round Robin (RR)**
   - Cycles sequentially: `idx = atomic_inc() % N`.
   - **Time:** $O(1)$, zero state beyond one counter.
   - **Flaw:** Assumes identical server hardware *and* identical request cost. If Request #1 takes `5 s` (report export) and Request #2 takes `2 ms` (`/ping`), one server piles up a massive queue.

2. **Weighted Round Robin (WRR) & Nginx Smooth WRR**
   - Assigns static capacity weights (e.g., `S1=5, S2=1, S3=1` for bigger machines or canary releases `95%/5%`).
   - **Naive WRR Bug:** Sends `S1, S1, S1, S1, S1, S2, S3`—a **burst** of 5 consecutive requests hits `S1` at once!
   - **Nginx Smooth WRR (Mention this!):** Each node tracks `current_weight`:
     - On each request: `node.current_weight += node.effective_weight` for all healthy nodes; pick node with max `current_weight`; subtract `total_weight` from the winner.
     - Sequence for `(5, 1, 1)` becomes **`S1, S1, S2, S1, S3, S1, S1`**—perfectly interleaved!

3. **IP Hash (`hash(client_ip) % N`)**
   - Deterministic routing without state.
   - **Flaw 1:** Corporate NATs/mobile carriers put 10,000 users behind one IP $\rightarrow$ hot spot.
   - **Flaw 2:** Changing `N` (`N -> N-1`) remaps almost `~90%+` of clients!

---

### Family B: Dynamic / Load-Aware Algorithms (Production Default for L7)

4. **Least Connections (LC) & Weighted Least Connections (WLC)**
   - Picks `argmin(active_connections / weight)`.
   - **Why it shines:** Self-adapts to heterogeneous request latencies (slow queries hold connections longer, so new requests naturally flow elsewhere).
   - **Flaw 1 ($O(N)$ scan):** Scanning 2,000 backends on every request adds CPU overhead.
   - **Flaw 2 (Thundering Herd on Recovery):** When a crashed server restarts or passes health check with `active_connections = 0`, *every* LB sees `0` and slams it simultaneously with a flood of requests!

5. **Power of Two Choices (P2C) — *Recommended Default for Large Pools!***
   - **How it works:** Pick **2 healthy backends uniformly at random**, compare their `active_connections` (or `active_connections / weight`), and pick the less-loaded one.
   - **Why interviewers love it:**
     - **$O(1)$ time** regardless of whether the pool has 10 or 10,000 backends!
     - Mitzenmacher's theorem: reduces max queue length exponentially from $\Theta(\frac{\log N}{\log \log N})$ (pure random) down to $\Theta(\log \log N)$—nearly as good as global Least Connections!
     - **Naturally eliminates thundering herd** on a newly recovered `0`-connection node because each LB only samples it with probability $2/N$.

6. **Peak EWMA (Exponentially Weighted Moving Average Latency) — *Best for Gray Failures***
   - Tracks `load_score = active_conns * ewma_latency` (or `ewma_latency * (pending + 1)`).
   - **Why it beats pure Least Connections:** Suppose `S1` has a failing SSD and takes `2,000 ms` per request while returning `200 OK`, whereas `S2` takes `10 ms`. `S1` might still have low `active_conns` if clients time out, or slowly drain; Peak EWMA immediately penalizes `S1` by **200x** and shifts traffic to `S2` in milliseconds!

---

### Family C: Hash-Based Affinity Algorithms (For Caching / Stateful Routing)

7. **Consistent Hashing (Ring + Virtual Nodes) & Bounded Load**
   - Hash both backends (with `V = 150–200` **virtual nodes** per physical server) and request keys (`user_id`, `tenant_id`, `cache_key`) onto `[0, 2^32 - 1]`. Binary search (`O(log(N*V))`) for the next clockwise node.
   - **Why Virtual Nodes?** Without vnodes, small $N$ causes uneven key distribution (`±30%` skew) and removing 1 node dumps all its load onto 1 neighbor. With 150 vnodes, load variance drops to `< 5%` and failure load spreads evenly across all remaining nodes.
   - **Bounded-Load Consistent Hashing (Google Vimeo paper):** Cap each backend's load at `ceil(avg_load * c)` (e.g., `c = 1.25`). If the primary hash target is over the cap, walk clockwise to the next vnode. Prevents viral/celebrity hot keys from melting a single cache shard!

8. **Maglev Hashing (Google L4 Stateless Consistent Hashing)**
   - Precomputes a fixed-size **lookup table** (e.g., `M = 65,537` prime slots) using backend permutation preferences.
   - **Lookup is $O(1)$ array indexing** (`table[hash(5_tuple) % M]`)—fast enough for line-rate L4 packet forwarding while maintaining minimal disruption when backends change!

### Routing Algorithm Cheat-Sheet (Draw This Decision Table!)
| Workload / Requirement | Best Algorithm | Complexity | Key Gotcha to Mention |
| :--- | :--- | :--- | :--- |
| Homogeneous stateless APIs, small pool | **Smooth WRR** | $O(N)$ / $O(1)$ | Ignores slow requests |
| Varying request costs, large L7 pool | **P2C (Least Conns)** | **$O(1)$** | Use Slow Start for cold nodes |
| Sensitive to tail latency / gray failures | **P2C + Peak EWMA** | **$O(1)$** | Needs latency clock decay |
| In-memory cache / sharded state affinity | **Consistent Hash + Bounded Load** | $O(\log(N \cdot V))$ | Virtual nodes (`150+`) mandatory |
| High-speed stateless L4 fleet | **Maglev Hashing** | **$O(1)$** | Table rebuild happens in control plane |

---

## 5. Deep Dive #2: Health Checks & Backend Lifecycle (23–32 min)

Health checking is where senior candidates separate themselves from textbook answers. Cover **all 5 pillars** below:

### Pillar 1: Active Health Checks (Probing)
1. **L4 Probe (TCP Connect / SYN-ACK):**
   - Cheap, detects crashed VM, dead process, or closed port.
   - *Blind spot:* Process can still accept TCP connections on socket listen backlog while deadlocked or OOM-thrashing!
2. **L7 Probe (`GET /livez` vs `GET /readyz`):**
   - **`/livez` (Liveness):** Is the process event loop alive? Never check downstream dependencies here.
   - **`/readyz` (Readiness):** Can this backend serve traffic *right now*? Checks local thread pool saturation, model/cache warm-up, and shutdown flag.
   - **Critical Trap — Cascading Self-Inflicted Outage:** Never make `/readyz` fail if an optional/shared downstream DB blips slowly—otherwise *all 1,000 backends* fail `/readyz` simultaneously, the LB empties the pool, and your whole site returns `503` even for endpoints that didn't need that DB!

### Pillar 2: Hysteresis (Preventing Flapping)
Never mark a node down on 1 failed probe or up on 1 success (network micro-bursts cause violent **flapping**).
- Configure asymmetric thresholds:
  - `interval = 2s` (+ random jitter `±200ms` to avoid synchronized probe bursts)
  - `timeout = 1s` (must be `< interval`!)
  - `unhealthy_threshold = 3` (takes `~6s` to eject)
  - `healthy_threshold = 2` (takes `~4s` to re-admit)

### Pillar 3: Passive Health Checks (Outlier Detection)
Active checks run every few seconds and only hit `/readyz`. **Passive checks inspect real client responses inline:**
- Track per-backend rolling error signals:
  - `consecutive_5xx >= 5` (e.g., `502`/`503`/`504`) OR `consecutive_gateway_errors >= 3` (TCP reset / connect timeout).
  - Latency outlier: backend `p99` exceeds `3x` pool median.
- **Action:** Temporarily **eject** the backend for `base_ejection_time = 30s * ejection_count` (exponential backoff up to `5 min`).
- **Why this matters:** Instantly catches **gray failures** (e.g., one host has a corrupted disk or bad TLS cert, passes `/readyz`, but fails 100% of `/orders` requests).

### Pillar 4: Panic Threshold (The Anti-Death-Spiral Circuit Breaker!)
- **Scenario:** A bad config push or transient spike causes 60% of backends to fail health checks.
- If the LB dutifully routes 100% of traffic onto the remaining 40% of servers, they immediately overload and fail health checks too $\rightarrow$ **total cascading meltdown (0% healthy)**.
- **Solution (`min_healthy_panic_threshold = 50%`):** When the percentage of healthy backends drops **below 50%**, the LB enters **Panic Mode**: it *ignores health status* and routes across **all** backends in the pool, maximizing surviving capacity while alerts fire!

### Pillar 5: Graceful Connection Draining & Slow Start
```mermaid
stateDiagram-v2
    [*] --> WARMING_UP: Registered in Service Discovery\n(passes healthy_threshold)
    WARMING_UP --> HEALTHY: warmup_duration elapsed\n(weight ramped 10% -> 100%)
    HEALTHY --> UNHEALTHY: Active failures >= unhealthy_threshold\nOR Passive outlier ejected
    UNHEALTHY --> WARMING_UP: Active successes >= healthy_threshold\nOR Ejection timer expired
    HEALTHY --> DRAINING: SIGTERM / Scale-in / Deploy
    WARMING_UP --> DRAINING: SIGTERM / Scale-in / Deploy
    DRAINING --> REMOVED: Active conns == 0\nOR drain_timeout (30s) expired
    REMOVED --> [*]
```
- **Draining:** Stop assigning *new* requests/connections immediately. Keep existing TCP/HTTP2 streams alive up to `drain_timeout` (e.g., `30 s`). Send `Connection: close` (HTTP/1.1) or `GOAWAY` (HTTP/2) so clients reconnect cleanly to another node.
- **Slow Start:** A newly booted JVM/Python/cache server has cold CPU caches, JIT, and connection pools. Ramping its effective weight from `0.1x -> 1.0x` over `30–60 s` prevents instant timeout floods.

---

## 6. Low-Level Design (LLD) (32–40 min)

### Core Class Diagram

```mermaid
classDiagram
    class LoadBalancer {
        -AtomicReference~PoolSnapshot~ snapshot
        -RoutingStrategy strategy
        -PassiveHealthMonitor passiveMonitor
        +selectBackend(RequestContext ctx) BackendNode
        +recordResult(BackendNode node, boolean success, long latencyMs) void
        +updatePoolSnapshot(List~BackendNode~ nodes) void
    }

    class RoutingStrategy {
        <<interface>>
        +select(PoolSnapshot snapshot, RequestContext ctx) BackendNode
    }

    class SmoothWeightedRoundRobinStrategy {
        -ReentrantLock lock
        +select(PoolSnapshot snapshot, RequestContext ctx) BackendNode
    }

    class P2CLeastConnectionsStrategy {
        +select(PoolSnapshot snapshot, RequestContext ctx) BackendNode
    }

    class ConsistentHashStrategy {
        -int virtualNodes
        -double loadBoundFactor
        +select(PoolSnapshot snapshot, RequestContext ctx) BackendNode
    }

    class BackendNode {
        +String nodeId
        +String host
        +int port
        +int baseWeight
        +AtomicInteger activeConnections
        +HealthState state
        +double ewmaLatencyMs
        +effectiveWeight(long nowMs) int
    }

    class HealthChecker {
        -HealthCheckConfig config
        -ProbeClient probeClient
        -Map~String, NodeProbeState~ states
        +runCheckCycle(List~BackendNode~ nodes) void
    }

    class PoolSnapshot {
        +List~BackendNode~ allNodes
        +List~BackendNode~ routableNodes
        +boolean panicMode
        +TreeMap~Long, BackendNode~ hashRing
    }

    LoadBalancer --> RoutingStrategy
    LoadBalancer --> PoolSnapshot
    PoolSnapshot --> BackendNode
    SmoothWeightedRoundRobinStrategy ..|> RoutingStrategy
    P2CLeastConnectionsStrategy ..|> RoutingStrategy
    ConsistentHashStrategy ..|> RoutingStrategy
    HealthChecker --> BackendNode : updates state
```

### Design Patterns & Concurrency Highlights
1. **Strategy Pattern (`RoutingStrategy`):** Swap RR, Smooth WRR, P2C Least Connections, Peak EWMA, or Bounded Consistent Hashing cleanly at runtime per VIP/service.
2. **Copy-on-Write / Immutable `PoolSnapshot`:**
   - The **hot data path** (`selectBackend`) reads an immutable `PoolSnapshot` via `AtomicReference` (lock-free!). Even the Consistent Hash ring is pre-built inside the snapshot whenever membership or health changes.
   - The **control / health-check thread** builds a new `PoolSnapshot` when a node transitions `HEALTHY <-> UNHEALTHY <-> DRAINING`, evaluates **Panic Mode**, and swaps the pointer atomically.
3. **Lock-Free Per-Node Counters (`AtomicInteger` / `LongAdder`):**
   - `active_connections` uses atomic increment/decrement on request start/finish; `ewma_latency` updates via CAS or fine-grained per-node lock (zero global contention!).
4. **State Pattern (`HealthState`):** Explicit lifecycle (`WARMING_UP`, `HEALTHY`, `UNHEALTHY`, `DRAINING`, `REMOVED`) prevents race conditions like routing to a draining node that happens to pass one stray probe.

> **Reference Implementation:** See [load_balancer_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/load_balancer_lld.py) for a runnable Python implementation featuring Smooth WRR, P2C Least Connections, Peak EWMA, Bounded-Load Consistent Hashing, Active Hysteresis Probes, Passive Outlier Detection, Panic Threshold, Graceful Draining, Slow Start, and multi-threaded concurrency tests.

---

## 7. High Availability, Scaling & Wrap-up (40–45 min)

### 1. How Do You Load Balance the Load Balancers? (Eliminating SPOF)
If you only have 1 LB, *it* is the single point of failure! Use a **3-layer ingress funnel**:
1. **Geo-DNS + Anycast:** `api.example.com` resolves via **Anycast BGP IP** (same VIP advertised from multiple data centers/PoPs; internet routing sends the user to the nearest healthy PoP).
2. **L3 Border Routers + ECMP (Equal-Cost Multi-Path):** Inside a DC, routers hash the packet's 5-tuple across **N active L4 LB nodes** announcing the same VIP over **BGP**. If one L4 node crashes, BGP withdraws its route in `< 1–3 s` and ECMP rebalances!
3. **Stateless L4 Fleet (Maglev) → L7 Fleet (Envoy):** Even if ECMP reshuffles an L4 node during scaling, **Maglev consistent hashing** ensures packets for the same TCP connection still land on the *same* L7 Envoy node so existing TLS/TCP connections don't break!

### 2. Sticky Sessions vs. Stateless Backends
- Prefer **stateless backends** (store session state in Redis/JWT) so any backend can serve any request.
- When stickiness *is* mandatory (e.g., WebSockets, stateful in-memory ML/game servers, local cache optimization):
  - **L7 Cookie Affinity:** LB sets an encrypted cookie (`LB_ROUTE=node_hash`) or uses **Consistent Hashing** on `user_id`/`session_id` (unlike sticky cookies, consistent hashing gracefully fails over without invalidating every session).

### 3. Key Observability Metrics & Alerts
- **Golden Signals per VIP & Backend:** RPS, `2xx`/`4xx`/`5xx` rate, `p50`/`p95`/`p99` upstream latency vs LB overhead latency.
- **Health Signals:** `% healthy backends`, **Panic Mode active** (page immediately!), passive outlier ejections/min, active probe timeouts.
- **Connection Signals:** Active connections, connection pool saturation, TCP `SYN` drops / ephemeral port exhaustion.

---

## 8. Rapid-Fire Tricky Follow-ups (Interview Knockouts!)

1. **Q: "What if all backends fail health checks during a brief downstream DB blip?"**
   - *A:* First, keep `/readyz` decoupled from shared external DBs (check only local process readiness). Second, enforce a **Panic Threshold (50%)**: if `< 50%` of the pool is healthy, ignore health filters and route across all backends so healthy capacity isn't crushed by a cascading death spiral.
2. **Q: "Why use Power of Two Choices (P2C) instead of global Least Connections?"**
   - *A:* Scanning all $N$ backends per request is $O(N)$ and creates a **thundering herd** when a freshly restarted server has `0` connections (all LBs stampede it simultaneously). P2C picks 2 random nodes in $O(1)$, achieves $O(\log \log N)$ max load balance, and spreads herd risk naturally.
3. **Q: "How does an L4 LB survive adding or removing an L4 node behind ECMP without dropping active TCP connections?"**
   - *A:* **Maglev Consistent Hashing!** Each L4 node maintains an identical `M`-slot lookup table derived only from the backend set. If ECMP hashes an in-flight packet to a different L4 node, the new L4 node maps the 5-tuple to the *exact same* backend.
4. **Q: "What happens if an LB runs out of ephemeral ports (65k limit) when talking to backends?"**
   - *A:* A 5-tuple `(src_ip, src_port, dst_ip, dst_port, proto)` only limits ports **per `(src_ip, dst_ip, dst_port)` tuple**—not globally! Still, for massive fan-in to one backend VIP, use **HTTP/2 multiplexing** (thousands of requests over 1 TCP socket), connection pooling, or bind **multiple virtual source IPs** on the LB.
5. **Q: "How do you prevent 100 LBs from DDoSing your backends with `/readyz` probes?"**
   - *A:* Use a **coordinated Control Plane Health Aggregator** (partition backends across dedicated probers or elect a leader per rack/zone) and push aggregated health snapshots to the L7 Data Plane via xDS, combined with **passive outlier detection** on live traffic.
6. **Q: "Active vs. Passive health checks—why do you need both?"**
   - *A:* **Active** checks detect dead nodes *even when traffic is zero* and safely know when to **re-admit** an ejected node. **Passive** checks react in milliseconds to **gray failures** (where `/readyz` returns `200`, but real `/checkout` traffic fails with `500`).
