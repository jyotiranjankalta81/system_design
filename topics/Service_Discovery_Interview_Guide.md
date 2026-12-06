# Service Discovery System (Registry & Heartbeat) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can lead a 45-minute System Design interview for a **Distributed Service Discovery System (Eureka / Consul / etcd / Envoy xDS style)** end-to-end—covering **HLD**, **Registry & Replication (AP vs. CP)**, **Heartbeats, Leases & Self-Preservation Mode**, **Delta Watch Fan-Out & Fail-Open Client Caches**, and **clean LLD**—without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | Functional (`Register`, `Heartbeat`, `Deregister`, `Discover`, `Watch`), Non-functional (AP vs. CP framing, `< 1 ms` local lookup, `< 2 s` convergence, `99.999%` HA), Client-side vs. Server-side discovery. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | Catalog RAM (`100k instances ≈ 100 MB`), **Heartbeat write load** (`20k–30k QPS`), **Naive Polling vs. Delta Watch** bandwidth math (`1 GB/s` $\to$ `< 5 MB/s`). |
| **09–13 min** | **3. API Design & Data Model** | gRPC/REST APIs (`Register`, `Heartbeat`, `Deregister`, `Discover`, `Watch`), `incarnation` / `revision` tokens, `ServiceInstance` & `Lease` schema, DNS bridge (`SRV`/`A`). |
| **13–19 min** | **4. High-Level Architecture** | Control Plane (Registry Cluster + Lease Reaper + Delta Log + Watch Dispatcher) vs. Data Plane (Direct RPC via SDK/Sidecar Cache), Client-side vs. Server-side vs. Service Mesh. |
| **19–27 min** | **5. Deep Dive #1: Heartbeats & Self-Preservation** | Push vs. Pull vs. Local Node Agent, jittered timers, monotonic clocks, **$O(\log N)$ Min-Heap / Timing Wheel expiration**, **Self-Preservation Mode**, graceful `DRAINING` lifecycle. |
| **27–35 min** | **6. Deep Dive #2: Consistency, Replication & Watch Scaling** | **AP (Eureka / Gossip)** vs. **CP (etcd / Consul Raft)**, async peer replication & anti-entropy, **Revision Delta Ring Buffer**, coalescing deploy storms, fail-open client caches, why DNS alone fails. |
| **35–38 min** | **7. Deep Dive #3: Zone-Aware Routing & Security** | AZ affinity (latency + cross-AZ egress savings), fallback thresholds, mTLS / SPIFFE workload identity to prevent rogue registration hijacking. |
| **38–43 min** | **8. LLD (Low-Level Design)** | Class diagram, `ServiceRegistry`, `ExpirationHeap`, `SelfPreservationGuard`, `DeltaLog`, `WatchManager`, `ReplicatedRegistryCluster`, `DiscoveryClient`, thread safety. |
| **43–45 min** | **9. Edge Cases & Rapid-Fire Q&A** | Stale `Register`/`Deregister` reordering (`incarnation`), cold-start stampede, empty-list protection, flapping pods, multi-region federation. |

---

## 1. Requirements & Core Framing (00–05 min)

### Functional Requirements (FR)
1. **Service Registration (`Register`):** A service instance registers its `service_name`, `instance_id`, `host`, `port`, `zone/AZ`, `version`, and `metadata/tags` on startup.
2. **Liveness Tracking (`Heartbeat` / Health Checks):** Instances renew leases periodically (or respond to local agent health checks). Dead or unreachable instances are automatically evicted after `lease_ttl_ms` expires.
3. **Graceful Deregistration (`Deregister` / `DRAINING`):** Instances explicitly mark themselves `DRAINING` or deregister on `SIGTERM` before shutting down to avoid dropped requests.
4. **Service Discovery (`Discover` / `Resolve`):** Consumers query healthy endpoints for a given `service_name` (optionally filtered by `zone`, `version`, or `tags`).
5. **Change Notifications (`Watch` / `Subscribe`):** Consumers receive real-time incremental updates (`ADDED`, `UPDATED`, `REMOVED`) whenever a watched service's healthy pool changes.

### Non-Functional Requirements (NFR)
1. **Availability over Strict Consistency (AP in CAP for stateless services):** Even during a network partition or registry node failure, consumers must keep resolving endpoints from replicated registries or stale local caches. *(Explicitly contrast when CP is required—see Deep Dive #2.)*
2. **Ultra-Low Discovery Latency:** `< 1 ms` on the request hot path via an in-memory local SDK/sidecar cache (the Registry is **never** on the synchronous per-RPC critical path).
3. **Fast Convergence:** Detect a crashed instance and propagate eviction to watchers within **2–10 seconds** (configurable SLA vs. false-positive rate).
4. **Resilience to Partition Storms:** A partial network outage between providers and the registry must **never** cascade into wiping the entire service catalog (Self-Preservation Mode).

> **Interview Tip — Ask 3 crisp clarifying questions, then lock defaults:**
> *"1) What scale are we targeting—e.g., 5,000 services and 100k–500k ephemeral container instances? 2) Should this support general microservice RPC discovery (where AP / eventual consistency + client health checks win) or leader-election/DB-primary discovery (where CP linearizability is mandatory)? 3) Are clients embedding an SDK/sidecar (client-side discovery) or calling through an L7 gateway/DNS?"*
> *(Default scope: 5,000 services, 100,000 dynamic instances, AP-first microservice discovery with CP comparison, supporting both SDK Watch and DNS/Gateway consumers.)*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

Assume **5,000 microservices**, averaging **20 instances per service** = **100,000 active instances** (with Kubernetes-style churn).

### 1. Memory Footprint (Catalog Size)
- One `ServiceInstance` record (`service_name`, `instance_id`, `ip:port`, `zone`, `tags`, `status`, `incarnation`, `lease_timestamps`, `revision`) $\approx \mathbf{512\text{ B} – 1\text{ KB}}$.
- $100{,}000 \times 1\text{ KB} \approx \mathbf{100\text{ MB}}$ total active catalog! (Even at $1{,}000{,}000$ instances, it is $\sim\mathbf{1\text{ GB}}$.)
- **Takeaway:** The entire service registry fits comfortably **in RAM** on every registry node! Disk/WAL is only needed for fast cold-start recovery or CP consensus logs.

### 2. Heartbeat Write Load (The Real Write Driver)
- Suppose `heartbeat_interval = 5 s` and `lease_ttl = 15 s` (3 missed heartbeats = eviction).
- Steady-state heartbeat QPS:
  $$\frac{100{,}000\text{ instances}}{5\text{ s}} = \mathbf{20{,}000\text{ heartbeats/sec}}$$
- Bandwidth per heartbeat ($\sim 200\text{ B}$ HTTP/gRPC frame): $20{,}000 \times 200\text{ B} = \mathbf{4\text{ MB/s}}$ ($\sim 32\text{ Mbps}$).
- **Critical Architectural Insight:** $20{,}000$ writes/sec is **too heavy for a single unsharded Raft log** if every heartbeat does a disk `fsync` + quorum RTT. You solve this via either:
  1. **AP Peer-to-Peer Cluster (Eureka style):** Shard/spread clients across $5$–$10$ registry nodes ($\sim 2\text{k}$–$4\text{k}$ heartbeats/s per node) with in-memory lease tables + batched async replication.
  2. **CP Sharded Raft (etcd/Consul style):** Keep lease renewals in leader memory / batch lease ticks, or shard by `hash(service_name)` across $N$ Raft groups.

### 3. Discovery Read Load: Naive Polling vs. Revision-Based Delta Watch
- Suppose $100{,}000$ instances each call on average $10$ upstream services, and naively poll full service snapshots every $5\text{ s}$:
  - Read QPS: $\frac{100{,}000 \times 10}{5\text{ s}} = \mathbf{200{,}000\text{ QPS}}$!
  - If an average service payload is $5\text{ KB}$ ($20$ instances $\times 250\text{ B}$), full-snapshot polling burns $200{,}000 \times 5\text{ KB} = \mathbf{1\text{ GB/s}}$ ($8\text{ Gbps}$) of egress bandwidth doing redundant work when nothing changed!
- **With Revision-Indexed Delta Watches / Long-Polling:**
  - Steady-state (zero churn): long-poll connections stay idle (tiny keepalives $\implies \mathbf{< 5\text{ MB/s}}$).
  - During a deployment ($100$ pod events/sec), watchers receive only $\sim 250\text{ B}$ delta events instead of $5\text{ KB}$ full snapshots—a **20x–200x bandwidth reduction**.

---

## 3. API Design & Data Model (09–13 min)

### Registry gRPC / HTTP API

```protobuf
// 1. Provider Lifecycle APIs
Register(service_name, instance_id, host, port, zone, metadata, ttl_ms, incarnation)
  -> { lease_id, granted_ttl_ms, heartbeat_interval_ms, revision }

Heartbeat(service_name, instance_id, lease_id, incarnation, status /* UP | DRAINING */)
  -> { renewed: bool, expires_at_mono_ms: int64, server_revision: int64 }

Deregister(service_name, instance_id, lease_id, incarnation)
  -> { deregistered: bool, revision: int64 }

// 2. Consumer Discovery APIs
Discover(service_name, zone_preference, tag_filter, min_revision)
  -> { revision: int64, instances: []ServiceInstance, cache_ttl_ms: int32 }

// Incremental delta stream (or HTTP long-poll with ?since_revision=R&timeout_ms=30000)
Watch(service_names, since_revision)
  -> stream {
       from_revision: int64,
       to_revision: int64,
       is_full_snapshot: bool,
       events: []DeltaEvent // { type: ADDED|UPDATED|REMOVED, instance }
     }
```

> **Why `incarnation` (Epoch / Monotonic Timestamp) Matters:**
> Suppose Instance `pod-1` restarts rapidly on the same `instance_id` or experiences a network delay. Its *old* `Deregister` packet could arrive *after* its *new* `Register` packet! By attaching a monotonically increasing `incarnation` (e.g., startup monotonic timestamp or UUIDv7/counter), the registry ignores any `Heartbeat` or `Deregister` whose `incarnation < current.incarnation`.

### Core Data Model

| Entity | Key Fields | Purpose |
| :--- | :--- | :--- |
| **`ServiceInstance`** | `service_name`, `instance_id`, `host`, `port`, `zone`, `status` (`STARTING`, `UP`, `DRAINING`, `DOWN`), `metadata`, `incarnation`, `revision` | Immutable/versioned endpoint descriptor returned to consumers. |
| **`Lease`** | `lease_id`, `service_name`, `instance_id`, `ttl_ms`, `expires_at_mono_ms`, `incarnation` | Tracks liveness deadline using monotonic server time. |
| **`DeltaEvent`** | `revision`, `event_type` (`ADDED`/`UPDATED`/`REMOVED`), `service_name`, `instance` | Stored in a bounded `DeltaLog` ring buffer for fast incremental `Watch` catch-up. |

### Legacy / Polyglot Bridge: DNS (`A` & `SRV` Records)
- Legacy services that cannot embed a Discovery SDK query a **DNS Bridge** (like **Consul DNS** or **Kubernetes CoreDNS**):
  - `payments.service.consul` $\to$ `A` records (random subset of healthy `UP` IPs, `TTL = 0–5s`).
  - `_http._tcp.payments.service.consul` $\to$ `SRV` records returning `(priority, weight, port, target_host)`.

---

## 4. High-Level Architecture (13–19 min)

### Discovery Topologies: Client-Side vs. Server-Side vs. Service Mesh

| Pattern | How It Works | Pros | Cons | Examples |
| :--- | :--- | :--- | :--- | :--- |
| **Client-Side Discovery** | Consumer embeds Discovery SDK; caches registry locally; runs LB (P2C/RR) & talks directly to provider. | **Zero extra network hop** (`< 1 ms`), no LB bottleneck, rich zone/load-aware routing. | Must maintain SDKs across every language (Go, Java, Python). | Netflix Eureka + Ribbon, gRPC xDS client |
| **Server-Side Discovery** | Consumer calls a static VIP/DNS (`payments.internal`); L4/L7 LB queries Registry & proxies traffic. | Language-agnostic consumers; simple client code. | Extra network hop (`+1–3 ms`); LB fleet must scale with all east-west traffic. | AWS ALB/NLB, K8s `kube-proxy` + Ingress |
| **Service Mesh (Sidecar)** | Sidecar proxy (Envoy) runs in every pod; fetches **xDS** watches from Control Plane; intercepts local outbound TCP/HTTP. | **Best of both worlds:** language-agnostic + zero centralized LB hop + mTLS/retries for free. | Sidecar CPU/RAM overhead per pod; operational complexity. | Istio / Envoy xDS, Consul Connect |

**Interview Recommendation:** Propose **Client-Side Discovery (SDK) or Sidecar (xDS)** as the primary architecture—separating the **Control Plane** (Registry Cluster) from the **Data Plane** (direct service-to-service traffic)—with an optional **DNS/Gateway adapter** for legacy callers.

```mermaid
flowchart TB
    subgraph Providers["Service Providers (e.g., Payment Service)"]
        P1["Pod 1 (zone: us-east-1a)<br/>Local Agent / SDK Heartbeat"]
        P2["Pod 2 (zone: us-east-1b)<br/>Local Agent / SDK Heartbeat"]
    end

    subgraph ControlPlane["Service Registry Cluster (Control Plane)"]
        R1["Registry Node 1<br/>- In-Memory Catalog<br/>- Min-Heap Lease Reaper<br/>- Self-Preservation Guard<br/>- DeltaLog + WatchManager"]
        R2["Registry Node 2"]
        R3["Registry Node 3"]
        R1 <-->|"Async Peer Replication<br/>(or Raft Consensus)"| R2
        R2 <-->|"Async Peer Replication<br/>(or Raft Consensus)"| R3
        R1 <-->|"Anti-Entropy Sync"| R3
    end

    subgraph Consumers["Service Consumers (e.g., Checkout Service)"]
        C1["Consumer SDK / Sidecar<br/>- Local Endpoint Snapshot<br/>- Fail-Open Disk/RAM Cache<br/>- Zone-Aware P2C LB"]
    end

    P1 -->|"Register / Heartbeat (jittered)<br/>Deregister (on SIGTERM)"| R1
    P2 -->|"Register / Heartbeat"| R2
    R1 -.->|"Watch Stream / Long-Poll<br/>(Incremental Deltas)"| C1
    C1 ==>|"Direct Data-Plane RPC<br/>(Zero Registry Hop!)"| P1
    C1 ==>|"Zone Fallback RPC"| P2
```

**Why Control Plane / Data Plane Separation Is Mandatory:**
If the entire Registry Cluster goes offline for 5 minutes, **zero live RPCs fail**—every `Consumer SDK` continues routing using its cached healthy snapshot and runs passive outlier detection on live requests!

---

## 5. Deep Dive #1: Heartbeats, Leases & Self-Preservation (19–27 min)

### 5.1 Push Heartbeat vs. Pull Health Check vs. Local Node Agent
1. **Pure Push (Provider $\to$ Registry):**
   - *Pros:* Works behind NAT/firewalls, scales cleanly when sharded, immediately detects one-way network partition from provider to registry.
   - *Trap:* A deadlocked/OOM-thrashing JVM might keep an idle background heartbeat thread alive while its HTTP worker pool is completely hung!
2. **Pure Pull (Registry $\to$ Provider `/readyz`):**
   - *Pros:* Verifies the app actually serves requests and needs zero SDK on the provider.
   - *Trap:* Creates an $N \times M$ probe storm at scale and fails across restrictive VPC/NAT boundaries.
3. **Production Gold Standard — Hybrid Local Node Agent (Consul Agent / Kubelet model):**
   - A lightweight daemon runs on **every host/VM/node**.
   - It **pulls** `http://localhost:port/readyz` (or TCP/gRPC probe) against co-located containers every `2–5 s` (zero network traversal, catches hung worker pools!).
   - It **pushes** a single **multiplexed heartbeat** for all healthy containers on that host up to the Registry Cluster (reducing heartbeat RPCs by `10x–50x`!).

### 5.2 Timing Discipline: Jitter, Monotonic Clocks & $O(\log N)$ Reaper
- **Timing Ratio:** Set `lease_ttl >= 3 * heartbeat_interval` (e.g., `heartbeat = 10 s`, `TTL = 30 s`). Tolerates 2 dropped UDP/TCP packets or a short GC pause without flapping.
- **Heartbeat Jitter (`±15%`):** Never schedule heartbeats at exact `10.000 s` intervals—after a datacenter power blip or mass deploy, 100k instances will synchronize and DDoS the registry in lockstep (**thundering herd**). Add `random.uniform(-0.15, +0.15) * interval`.
- **Monotonic Clocks ONLY:** Server-side `expires_at_mono_ms` MUST use `CLOCK_MONOTONIC` (`time.monotonic_ns()`), never wall-clock time (`time.time()`), so NTP backward jumps never keep dead leases alive or prematurely expire healthy ones.
- **$O(\log N)$ Lease Expiration (Min-Heap or Hierarchical Timing Wheel):**
  - Scanning all `100,000` instances every second wastes CPU and holds locks too long.
  - Maintain a **Min-Heap** `(expires_at_mono_ms, instance_key, incarnation)` (or a **Hashed Timing Wheel** for $O(1)$ amortized insert/expire):
    - On `Heartbeat`, **lazy update**: update `instance.expires_at_mono_ms` in the hash map ($O(1)$) without deleting from the middle of the heap; push new entry only when needed or let the reaper pop `(exp, key, inc)` and check `if exp == current.expires_at_mono_ms: evict()` else reschedule!
    - Result: Reaper touches **only** expired entries in $O(k \log N)$ time.

### 5.3 Self-Preservation Mode (The #1 Interview Differentiator!)
Imagine a top-of-rack switch or AZ fiber cut partitions **85% of instances** from reaching the Registry, even though those instances are **100% healthy and still serving callers**:
- **Without Self-Preservation:** After `30 s`, the Registry expires 85,000 instances $\implies$ pushes shrunk pools to all consumers $\implies$ 100% of traffic floods the remaining 15% of instances $\implies$ **cascading global outage**.
- **With Self-Preservation (Eureka Pattern):**
  1. Registry tracks `expected_heartbeats_per_min` $= \text{active\_instances} \times \frac{60}{\text{heartbeat\_interval\_s}} \times 0.85$ (configurable threshold, e.g., `85%`).
  2. In a sliding 60-second window, it counts `actual_heartbeats_received`.
  3. If `actual_heartbeats < expected_threshold` (and `active_instances >= min_instances_for_guard`):
     - **Enter `SELF_PRESERVATION` mode!**
     - **Suspend automatic lease expirations** (keep existing instances in the registry!).
     - Continue accepting **new `Register`** calls and **explicit `Deregister`** calls (graceful shutdowns still work!).
     - Fire a high-severity ops alert (`RegistrySelfPreservationActive`) so engineers inspect network health.
  4. Once `actual_heartbeats >= expected_threshold` again, exit Self-Preservation and resume normal reaping.

> **Nuance to mention in the interview:** Self-Preservation protects against **mass network partition**, NOT a real 90% crash. That is why consumers **still run client-side passive outlier detection** (circuit breaking on `5xx`/timeouts) on live traffic—if instances truly crashed during Self-Preservation, callers eject them locally within 3 failed requests!

### 5.4 Graceful Shutdown Lifecycle (`STARTING` $\to$ `UP` $\to$ `DRAINING` $\to$ `DOWN`)

```mermaid
stateDiagram-v2
    [*] --> STARTING: Pod boots (warm up caches/JIT)
    STARTING --> UP: "/readyz passes + Register(UP)"
    UP --> UP: "Heartbeat renews Lease"
    UP --> DRAINING: "SIGTERM received -> Deregister / Heartbeat(DRAINING)"
    DRAINING --> DOWN: "Wait propagation_delay (5-10s) + in-flight drain"
    UP --> DOWN: "Lease TTL expired (Crash / OOM)"
    DOWN --> [*]
```

- **Why `DRAINING` + `propagation_delay`?** Even if the Registry removes a pod at $t = 0$, watchers and local client caches take `0.5–5 s` to receive the delta. If the pod kills its HTTP server immediately on `SIGTERM`, in-flight and newly routed requests from slightly stale caches hit `Connection Refused` (`502`). Sleeping `5–10 s` after marking `DRAINING` eliminates zero-downtime deploy errors!

---

## 6. Deep Dive #2: Consistency, Replication & Watch Scaling (27–35 min)

### 6.1 The Big Architectural Choice: AP vs. CP Registry

| Dimension | **AP Registry (Eureka / SWIM Gossip)** | **CP Registry (etcd / ZooKeeper / Consul Raft)** |
| :--- | :--- | :--- |
| **CAP Behavior on Partition** | Both sides of partition stay **writable & readable**; nodes reconcile later. | Minority partition **rejects writes** (cannot register/renew); linearizable reads on majority. |
| **Replication Mechanism** | Peer-to-peer async HTTP/gRPC replication + periodic **anti-entropy** full-state digest sync. | **Raft / Zab quorum** (`>= N/2 + 1` nodes must fsync before ACK). |
| **Scale Ceiling** | Very high (`100k+` instances, `50k+` heartbeats/s) with linear horizontal peer scaling. | Bounded per Raft group (`~10k–15k` writes/s); needs multi-Raft sharding for massive scale. |
| **Stale Data Risk** | May return a dead instance for `10–30 s` until gossip/heartbeat timeout + client passive ejection catches it. | Strictly fresh after commit, *but* client caches still introduce `~0.5–2 s` staleness unless bypassing cache. |
| **Best Used For** | **Stateless microservice RPC discovery** (95% of industry workloads). | **Leader election, DB primary discovery, distributed locks, dynamic config**. |

> **Senior Interview Soundbite:** *"Even a CP registry like etcd only guarantees linearizability **at the registry boundary**. Once a consumer caches the endpoint list for 1 second—or a TCP packet is in flight—the data plane is inherently eventually consistent! Therefore, for microservice traffic, **AP availability + client-side passive health checks** beats CP unavailability every time."*

### 6.2 How Peer-to-Peer Async Replication & Anti-Entropy Work (AP Mode)
1. Client sends `Register` / `Heartbeat` / `Deregister` to **any** Registry Node (say Node A).
2. Node A updates its local catalog immediately (`200 OK`) and enqueues an async replication task (`replicate_queue`) to Nodes B and C.
3. **Loop Prevention:** Replicated writes carry `is_replicated=True` so B and C apply them locally without re-broadcasting back to A.
4. **Conflict Resolution:** Compare `(incarnation, last_updated_mono_or_lamport)`—higher `incarnation` wins; within the same `incarnation`, `Deregister` tombstone beats stale `Heartbeat`.
5. **Anti-Entropy (Repairing Dropped Replications):** Every `30 s`, peers exchange a lightweight Merkle tree / service-revision summary and fetch missing/divergent service entries so a restarted node catches up completely.

### 6.3 Scaling `Watch` Fan-Out Without Meltdowns
If `50,000` pods watch the registry and a `1,000`-pod service does a rolling deploy, naive push explodes ($50{,}000 \times 1{,}000 = 50\text{M}$ notifications!):
1. **Service-Scoped Subscriptions:** Clients subscribe ONLY to the `~5–20` services they actually call (`Watch(["auth", "billing"])`), **never** the global catalog!
2. **Revision-Indexed `DeltaLog` Ring Buffer:**
   - Every registry mutation (`ADDED`, `UPDATED`, `REMOVED`) increments a monotonic `revision` (`int64`) and appends a `DeltaEvent` to a bounded circular buffer (e.g., last `10,000` revisions).
   - A client reconnecting with `since_revision = 9500` receives **only events `9501..current`** in $O(\Delta)$.
   - If `since_revision < oldest_retained_revision` (buffer wrapped), the server automatically sends `is_full_snapshot = True` to resync safely!
3. **Coalescing / Debouncing Window (`100–250 ms`):**
   - Buffer rapid bursts of events per service over `100–250 ms` and collapse redundant transitions (`ADDED` then `UPDATED` $\to$ single `ADDED`; `ADDED` then `REMOVED` $\to$ no-op) before pushing to watchers.
4. **Empty-List Protection & Fail-Open Cache:**
   - **Never** overwrite a valid cached pool of `50` endpoints with `[]` on a transient error or registry timeout! Persist the last-known-good snapshot to local disk (`/var/cache/discovery/snapshot.json`) so even if a consumer restarts *while* the registry is down, it still bootstraps cleanly.

### 6.4 Why DNS Alone Fails for Modern Microservices
- **Aggressive Caching:** Legacy JVM (`networkaddress.cache.ttl`), glibc `nscd`, and browsers frequently ignore low DNS TTLs (`5s`), pinning traffic to dead IPs for minutes or indefinitely.
- **No Rich Metadata:** Standard `A`/`AAAA` records only map `name -> IP`; they cannot express port numbers (without `SRV`, which most HTTP clients ignore), AZ tags, canary weights, or `DRAINING` status.
- **Packet Size Limit:** Classic UDP DNS responses cap at `512 bytes` (`~10–15` IPs), truncating large services unless TCP/EDNS0 is used.

---

## 7. Deep Dive #3: Zone-Aware Routing & Security (35–38 min)

1. **Zone / Topology-Aware Discovery (Latency + Cost Optimization):**
   - Cross-AZ network hops in AWS/GCP add `~0.5–1.5 ms` RTT and cost **~$0.01–$0.02/GB** each way!
   - The `DiscoveryClient` inspects `instance.zone == local_zone`.
   - **Rule:** Route **100% locally** to same-zone `UP` instances as long as `local_healthy_count >= min_local_instances` (or `local_healthy_ratio >= 0.5 * global_avg`). If the local AZ degrades, spill over proportionally to remote AZs (**Zone-Aware Load Balancing**).
2. **Registry Security (Preventing Traffic Hijacking):**
   - Without auth, a compromised pod in `dev` could call `Register(service_name="payments", host="evil-ip")` and steal production traffic!
   - **Fix:** Require **mTLS with Workload Identity (SPIFFE / SVID certificates)**. The Registry verifies that the client's certificate SAN (`spiffe://prod.corp/ns/payments/sa/payments-api`) is authorized to register under `service_name == "payments"`.

---

## 8. Low-Level Design (LLD) (38–43 min)

### Class Diagram

```mermaid
classDiagram
    class ClockSource {
        <<interface>>
        +now_ms() int
    }
    class SimulatedMonotonicClock {
        -int _now_ms
        +now_ms() int
        +advance(delta_ms) int
    }

    class InstanceStatus {
        <<enumeration>>
        STARTING
        UP
        DRAINING
        DOWN
    }

    class ServiceInstance {
        +str service_name
        +str instance_id
        +str host
        +int port
        +str zone
        +InstanceStatus status
        +Dict~str, str~ metadata
        +int incarnation
        +int revision
        +int weight
    }

    class Lease {
        +str lease_id
        +str key
        +int ttl_ms
        +int expires_at_mono_ms
        +int incarnation
    }

    class ExpirationHeap {
        -List~Tuple~ _heap
        +schedule(expires_at_ms, key, incarnation) void
        +pop_expired(now_ms) List~Tuple~
    }

    class SelfPreservationGuard {
        -int _window_ms
        -float _threshold_ratio
        -Deque~int~ _renewal_timestamps
        +record_renewal(now_ms) void
        +is_active(active_count, heartbeat_interval_ms, now_ms) bool
    }

    class DeltaLog {
        -int _max_events
        -Deque~DeltaEvent~ _events
        -int _revision
        +append(event_type, instance) DeltaEvent
        +events_since(since_revision) Tuple~bool, int, List~
    }

    class WatchManager {
        -Dict~str, List~WatchSubscriber~~ _subscribers
        +subscribe(service_name, since_revision) WatchSubscriber
        +notify(service_name, event) void
        +wait_for_updates(sub, timeout_ms) List~DeltaEvent~
    }

    class ServiceRegistry {
        -ClockSource _clock
        -Dict~str, Dict~str, ServiceInstance~~ _catalog
        -Dict~str, Lease~ _leases
        -ExpirationHeap _exp_heap
        -SelfPreservationGuard _guard
        -DeltaLog _delta_log
        -WatchManager _watch_mgr
        +register(...) RegisterResult
        +heartbeat(...) HeartbeatResult
        +deregister(...) bool
        +discover(service_name, zone, tags) DiscoverResult
        +watch(service_name, since_revision, timeout_ms) WatchResult
        +reap_expired() int
    }

    class ReplicatedRegistryCluster {
        -List~ServiceRegistry~ _nodes
        +sync_replication_step() int
        +anti_entropy_reconcile() int
    }

    class DiscoveryClient {
        -ServiceRegistry _registry
        -str _local_zone
        -Dict~str, CachedPool~ _cache
        +get_instances(service_name) List~ServiceInstance~
        +select_endpoint(service_name) ServiceInstance
        +sync_service(service_name) void
    }

    SimulatedMonotonicClock ..|> ClockSource
    ServiceRegistry --> ClockSource
    ServiceRegistry *-- ServiceInstance
    ServiceRegistry *-- Lease
    ServiceRegistry *-- ExpirationHeap
    ServiceRegistry *-- SelfPreservationGuard
    ServiceRegistry *-- DeltaLog
    ServiceRegistry *-- WatchManager
    ReplicatedRegistryCluster o-- ServiceRegistry
    DiscoveryClient --> ServiceRegistry
```

### Design Patterns & Concurrency Highlights
1. **Lazy-Deletion Min-Heap (`ExpirationHeap`):** `Heartbeat` updates `lease.expires_at_mono_ms` in $O(1)$ without scanning the heap; the reaper pops entries with `exp <= now_ms` and compares against the live `Lease`—skipping stale heap entries or re-pushing renewed ones in $O(\log N)$ amortized time.
2. **Sliding-Window Circuit Breaker (`SelfPreservationGuard`):** Tracks renewal timestamps in a bounded `deque`; if actual heartbeats drop below `85%` of expected rate, `reap_expired()` halts automatic lease eviction while still honoring explicit `deregister()` calls.
3. **Revision-Indexed Ring Buffer (`DeltaLog`) + Condition Variables (`WatchManager`):** Watchers pass `since_revision`. If `since_revision` is still inside the ring buffer, they receive $O(\Delta)$ incremental events immediately (or block on a per-service `threading.Condition` until `notify()` wakes them); if compacted, `DeltaLog` signals `needs_full_snapshot=True`.
4. **Copy-on-Write / Fail-Open Client Cache (`DiscoveryClient`):** `select_endpoint()` reads an immutable cached list locally with **zero network calls**, applies **zone-aware filtering** + **Power of Two Choices (P2C) / Round-Robin**, and retains stale endpoints if the registry becomes unreachable (**empty-list & outage protection**).
5. **Thread Safety (`threading.RLock` + Per-Condition Waiters):** `ServiceRegistry` serializes catalog/lease/delta mutations cleanly without holding locks while blocking long-polling watcher threads (`WatchManager` uses its own fine-grained locks and `Condition` objects).

> **Reference Implementation:** See [service_discovery_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/service_discovery_lld.py) for a complete, runnable Python implementation covering `ServiceRegistry` (Registration, `incarnation` fencing, $O(\log N)$ `ExpirationHeap`, `SelfPreservationGuard`, `DeltaLog` ring buffer, long-poll `WatchManager`), `ReplicatedRegistryCluster` (AP async replication + conflict resolution + anti-entropy sync), `DiscoveryClient` (zone-aware P2C selection, delta sync, fail-open cache), and a full deterministic + multi-threaded test suite.

---

## 9. Edge Cases & Rapid-Fire Tricky Follow-ups (43–45 min)

1. **Q: "What happens if an instance restarts fast and its old `Deregister` arrives *after* its new `Register`?"**
   - *A:* Every registration carries a monotonically increasing **`incarnation`** (e.g., startup monotonic timestamp or generation counter). The registry rejects any `Heartbeat` or `Deregister` with `incarnation < stored.incarnation`.
2. **Q: "During a massive cluster restart, 100k instances simultaneously hammer `Register` and `Discover`. How do you prevent a cold-start meltdown?"**
   - *A:* Three layers: **(1)** Consumers read from persisted local disk snapshots (`/var/cache/discovery`) on startup so they don't block on `Discover`; **(2)** Providers apply **startup jitter** before `Register` and exponential backoff on `429`/`503`; **(3)** Registry nodes use **Self-Preservation** until heartbeat volume stabilizes.
3. **Q: "How do you prevent a buggy deployment or empty registry state from wiping every client's routing table?"**
   - *A:* **Empty-List Protection (Panic / Fail-Open Guard)** on the `DiscoveryClient`: if a `Discover` response returns `0` instances for a service that previously had `> 0` healthy instances, reject the wipe (unless explicitly flagged `decommissioned=True`) and keep the stale cache while alerting ops.
4. **Q: "What if a service instance is alive (passing heartbeats), but returning HTTP `500`s to callers (gray failure)?"**
   - *A:* A registry heartbeat only proves *control-plane liveness*, not *data-plane health*. Pair service discovery with **Client-Side Passive Outlier Detection**: if a caller sees `N` consecutive `5xx`/timeouts from `pod-7`, the client SDK locally ejects `pod-7` for an exponentially increasing cooldown (`10s -> 20s -> 40s`) without waiting for the registry!
5. **Q: "How do you scale Service Discovery across multiple regions (US-East, EU-West)?"**
   - *A:* **Never** run a single global Raft/gossip cluster across WANs (`150 ms` RTT hurts heartbeats). Run an **independent Registry Cluster per region** for blast-radius isolation; share only cross-region ingress VIPs/gateways via lightweight asynchronous **Control-Plane Federation** (or Geo-DNS failover).
6. **Q: "If you store leases in a Min-Heap, doesn't `Heartbeat` require $O(N)$ search to update the expiry?"**
   - *A:* **No!** Use **Lazy Deletion**: `Heartbeat` only updates `lease.expires_at_mono_ms` in the $O(1)$ hash map. When the reaper later pops `(old_exp, key, inc)` from the heap, it checks `lease.expires_at_mono_ms`: if `lease.expires_at_mono_ms > now_ms`, it simply pushes the new `(lease.expires_at_mono_ms, key, inc)` back onto the heap! *(Or use an indexed heap / Timing Wheel if memory churn from repeated renewals needs bounding—though pushing only when an old entry is popped keeps heap size bounded to $\le 1\text{ entry per active lease}$!)*
