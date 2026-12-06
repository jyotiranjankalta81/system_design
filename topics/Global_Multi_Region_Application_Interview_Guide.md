# Global Multi-Region Application (Replication & Disaster Recovery) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Global Multi-Region Application** end-to-end—covering **Active-Passive vs. Active-Active Topologies**, **Read-Local / Write-Home & Multi-Leader CRDTs vs. Spanner/Paxos**, **Read-Your-Writes Session Pinning & HLC**, **GDPR Residency**, and **Witness-Fenced Split-Brain-Free Failover**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Low-latency global reads/writes, GDPR/data residency pinning, multi-region replication, automated/safe failover & failback. **NFR:** `< 100 ms` global p95 reads, `99.995%` availability, strict **RPO / RTO** per tier (e.g., RPO `0` for ledger vs `< 5s` for social; RTO `< 30–60s`). |
| **05–09 min** | **2. Back-of-the-Envelope Math** | 3+ regions (`us-east`, `eu-central`, `ap-south`), speed-of-light cross-region RTT (`70–150 ms`), global QPS (`150K reads/s`, `15K writes/s`), cross-region replication bandwidth (`~30 MB/s`), write conflict rate (`< 0.1%` for user-scoped writes). |
| **09–13 min** | **3. Routing, Replication & Health APIs** | Routing policy (`GeoRouter`), session causal token (`X-Causal-Token`), replication CDC envelope (`HLC`, `fencing_epoch`), external Witness lease API (`acquire_lease`, `fence_epoch`), health probe semantics. |
| **13–17 min** | **4. High-Level Design (HLD)** | Draw global architecture: `Anycast / GeoDNS + Health Controller -> Regional Stacks (US / EU / APAC) + Global Control Plane / Witness`, plus `Multi-Region DB` and `Async Cross-Region CDC Bus`. |
| **17–24 min** | **5. Deep Dive #1: Multi-Region Topologies** | **Active-Passive** vs. **Active-Active (Read-Local Write-Home)** vs. **Multi-Leader (Async CDC)** vs. **Global Consensus (Spanner/CockroachDB)**. RPO, RTO, write latency, and blast-radius trade-offs. |
| **24–31 min** | **6. Deep Dive #2: Replication, Consistency & Conflict Resolution** | Replication lag (`50–200 ms`) & **Read-Your-Writes (RYW)** via causal session tokens; **Hybrid Logical Clocks (HLC)** vs. NTP drift; **CRDTs** (`G-Counter`, `LWW-Element-Set`) vs. **LWW pitfalls**; **GDPR home-region pinning**. |
| **31–36 min** | **7. Deep Dive #3: Disaster Recovery & Failover** | **Split-brain prevention** using an external **Witness + monotonic Fencing Tokens**; **grey failure** detection (control plane vs. data plane probes); automated vs. human-gated failover; **game-day chaos testing & failback reconciliation**. |
| **36–42 min** | **8. LLD (Low-Level Design)** | `GeoRouter` (latency + health + GDPR pinning), `HybridLogicalClock`, `MultiRegionStore` (RYW fallback + LWW/CRDT merge), `WitnessFailoverManager` (monotonic fencing epoch). |
| **42–45 min** | **9. Ops, Edge Cases & Follow-ups** | Thundering herd on failover cold cache, cross-region egress cost, DNS TTL caching traps, clock skew storms, rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Proximity-Based Global Routing:** Route users to the nearest healthy regional stack (`US`, `EU`, `APAC`) while honoring regulatory **data residency** constraints.
2. **Multi-Region Data Access & Replication:** Support fast local reads everywhere and durable writes that replicate across regions (or stay pinned within allowed residency zones).
3. **Read-Your-Writes Consistency:** A user who updates their profile or creates a record must immediately see their own write on subsequent reads—even if routed to a slightly lagging replica.
4. **Conflict-Free Concurrent Updates (when Active-Active):** Deterministically converge concurrent writes across regions using causal metadata / CRDTs without silent corruption.
5. **Disaster Recovery (Failover & Failback):** Survive the complete loss of an entire cloud region (compute + DB + network partition) with zero split-brain and clean post-incident failback reconciliation.

### Non-Functional Requirements (NFR)
1. **Global Latency:** `< 100 ms` p95 for global reads (served locally from nearest region); `< 150 ms` p95 for local/home-region writes.
2. **Clear RPO & RTO Targets (Explicitly Clarify by Data Tier!):**
   - **Tier-0 Critical State (Auth, Payments/Inventory):** `RPO = 0` (synchronous multi-region quorum or single-region HA + sync replication within metro), `RTO < 60s`.
   - **Tier-1 User/App Data (Profiles, Feed, Docs):** `RPO < 5 seconds` (async cross-region CDC), `RTO < 30 seconds` automated regional drain.
3. **High Availability (`99.995%`):** Single region failure affects `0%` of users in other regions and recovers traffic for the failed region within RTO.
4. **Data Residency & Compliance (GDPR / Schrems II):** EU user PII must **never** leave `eu-central` storage/backups (except anonymized/non-PII routing metadata).

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a 3-region (`us-east`, `eu-central`, `ap-south`) global application targeting `<100ms` p95 reads, `RPO < 5s / RTO < 30s` for general state (and `RPO=0` options for critical writes), strict GDPR EU pinning, and split-brain-safe failover. Should we prioritize Read-Local / Multi-Region Active-Active over single-region Active-Passive?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Physics & Cross-Region RTT (Speed of Light in Fiber!)
- Fiber speed $\approx 200\text{ km/ms}$ (two-thirds speed of light in vacuum).
- **Round-Trip Times (RTT):**
  - `us-east` $\leftrightarrow$ `eu-central`: **~75–90 ms**
  - `eu-central` $\leftrightarrow$ `ap-south`: **~120–150 ms**
  - `us-east` $\leftrightarrow$ `ap-south`: **~180–220 ms**
- **Implication:** Any **synchronous** cross-region consensus (`Paxos`/`Raft` across 3 continents) automatically adds **`80–150+ ms`** to *every write*. Hence, high-throughput apps avoid synchronous cross-continental commits on the user hot path unless `RPO = 0` strictly demands it!

### Traffic, Replication Bandwidth & Conflict Math
- **Global Traffic (3 Regions):**
  - **Reads:** `150,000 QPS` (`50K` per region).
  - **Writes:** `15,000 QPS` (`5K` per region; `10:1` read:write ratio).
- **Cross-Region Replication Bandwidth:**
  - Avg write WAL/CDC event: `1 KB` (compressed) $\times$ `15,000 writes/s` = **`15 MB/s`** generated globally.
  - Each region receives updates from the other 2 regions (`10 MB/s` inbound per region, `20 MB/s` outbound per region) $\approx$ **`~160 Mbps`**—easily handled by dedicated inter-region links/Kafka MirrorMaker!
- **Write Conflict Rate:**
  - `99.9%+` of writes are single-user scoped (`user_id` or `tenant_id` partitioned). Only shared collaborative objects (e.g., shared counters, inventory, multi-user docs) experience concurrent cross-region writes (`< 0.1%`, i.e. `< 15 conflicts/s`).

---

## 3. Routing, Replication & Health APIs (09–13 min)

### 1. Edge Routing Policy (`GeoRouter` Contract)
```json
{
  "user_id": "usr_eu_991",
  "residency_policy": "EU_STRICT",
  "pinned_home_region": "eu-central",
  "client_location": {"lat": 40.71, "lon": -74.00},
  "causal_token": "eu-central:482910"
}
```
- **Routing Rule:** Even if `usr_eu_991` travels to New York (`us-east`), `residency_policy = EU_STRICT` pins their PII reads/writes to `eu-central` (or an EU-only failover region like `eu-west`).

### 2. Cross-Region CDC / Replication Envelope
```json
{
  "record_key": "cart:usr_42",
  "origin_region": "us-east",
  "fencing_epoch": 17,
  "hlc": {"wall_ms": 1710000123456, "logical": 2, "node_id": "us-east-1"},
  "causal_seq": 482911,
  "crdt_op": {"type": "LWW_SET_ADD", "element": "sku_99"},
  "residency_zone": "US"
}
```

### 3. External Witness & Fencing API (Split-Brain Prevention)
- `acquire_or_renew_lease(shard_id, candidate_region, current_epoch) -> (granted, new_fencing_epoch, lease_ttl_ms)`
- Every regional DB primary / replication writer **must** attach `fencing_epoch` to storage commits and CDC streams; storage rejects any write carrying `epoch < highest_seen_epoch`.

### 4. Regional Health Signal (`/healthz/deep`)
- Checks **both** shallow liveness (`200 OK`) and **deep dependency health** (local DB write probe latency, replication lag `< 10s`, error budget burn rate) to catch **grey failures** before DNS/Anycast routes blackhole traffic.

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    Users(["Global Users\n(Americas / Europe / APAC)"]) --> Anycast["Global Edge:\nAnycast BGP + GeoDNS + L7 Traffic Director"]

    subgraph ControlPlane ["Global Control Plane & External Witness (Neutral Region / Quorum)"]
        HC["Global Health Controller\n(Synthetic + Passive Probes)"]
        Witness["Distributed Witness / Consensus\n(Raft / etcd Fencing Epochs)"]
        HC <--> Witness
    end

    Anycast -.->|"Health-Weighted Steering\n(<30s failover)"| HC

    subgraph US ["Region: us-east (Primary Stack)"]
        GW_US["Regional L7 Gateway\n(RYW Token Check)"] --> App_US["Stateless App Tier"]
        App_US --> DB_US[("Regional DB\n(Leader / Multi-Leader)")]
        DB_US --> CDC_US["CDC Outbox / Kafka"]
    end

    subgraph EU ["Region: eu-central (GDPR Pinned Stack)"]
        GW_EU["Regional L7 Gateway\n(RYW Token Check)"] --> App_EU["Stateless App Tier"]
        App_EU --> DB_EU[("Regional DB\n(EU Data Pinned!)")]
        DB_EU --> CDC_EU["CDC Outbox / Kafka"]
    end

    subgraph APAC ["Region: ap-south (Regional Stack)"]
        GW_AP["Regional L7 Gateway\n(RYW Token Check)"] --> App_AP["Stateless App Tier"]
        App_AP --> DB_AP[("Regional DB\n(Replica / Multi-Leader)")]
        DB_AP --> CDC_AP["CDC Outbox / Kafka"]
    end

    Anycast --> GW_US
    Anycast --> GW_EU
    Anycast --> GW_AP

    CDC_US <-->|"Async Cross-Region CDC Bus\n(HLC + CRDT Merge, Non-PII EU Filter)"| CDC_AP
    CDC_US <-->|"Global Metadata Only\n(GDPR PII Blocked from Leaving EU)"| CDC_EU
    GW_AP -.->|"RYW Stale Fallback\n(if local lag > token)"| GW_US
```

### End-to-End Request Lifecycle
1. **Edge Steering:** User connects via **Anycast IP** (terminates TLS at nearest PoP in `< 20 ms`) or **GeoDNS** (with `30s` TTL). Edge checks **GDPR residency routing hints** (JWT claim / cookie / user directory shard) and forwards over persistent backbone tunnels to the target healthy regional stack.
2. **Local Read + RYW Check:** Regional Gateway extracts `X-Causal-Token` (e.g., `us-east:482910`). If the local DB replica has applied `>= 482910`, it serves in **`< 15 ms`**. If behind, it proxies that single read to the token's origin region (`Read-Your-Writes` guarantee!).
3. **Write & Async Replication:** Write executes locally with current `fencing_epoch` + `HLC` timestamp, returns updated `X-Causal-Token` to the client, and asynchronously publishes CDC events across the cross-region bus (filtering out `EU_STRICT` PII).

---

## 5. Deep Dive #1: Active-Passive vs. Active-Active Topologies (17–24 min)

Choose the topology explicitly based on **consistency vs. latency** requirements:

| Topology | How It Works | Read Latency | Write Latency | RPO / RTO | Best For |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **1. Active-Passive (Warm Standby)** | 1 Primary region handles all writes; Standby regions hold async replicas & scaled-down compute. | Slow cross-region (or stale local read) | `80–200 ms` from far regions | **RPO:** `1–10s` (async) / `0` (sync metro) <br> **RTO:** `1–10 min` | Regulated core banking, simple start-up phase, low-write apps |
| **2. Read-Local, Write-Home (Home-Region Sharding)** | Every user/tenant has **one Home Region** (e.g., Alice $\rightarrow$ `us-east`, Hans $\rightarrow$ `eu-central`). Reads served locally from replicated caches; writes routed to user's Home Region. | **`< 20–50 ms`** globally | **`< 40 ms`** (at home); `90 ms` while traveling | **RPO:** `1–5s` <br> **RTO:** `< 30s` (promote backup home) | **90% of SaaS / User-centric apps** + **GDPR compliance!** (Zero write conflicts!) |
| **3. Active-Active Multi-Leader (Async CDC)** | Every region accepts writes locally and replicates async to peers using **HLC / CRDTs** to resolve conflicts. | **`< 20 ms`** globally | **`< 30 ms`** globally | **RPO:** `1–5s` (unreplicated tail during sudden region death) <br> **RTO:** **`< 10–30s`** | Collaboration, carts, telemetry, feature flags, social feeds |
| **4. Global Consensus (Spanner / CockroachDB)** | Sharded **Paxos/Raft** across 3+ regions; **TrueTime** / HLC provides external consistency (`Serializable`). | **`< 20 ms`** (stale/bounded read) or `1 RTT` | **`80–150 ms`** (must wait for 2-of-3 region quorum) | **RPO = `0`** <br> **RTO = `< 10–30s`** | Global financial ledgers, inventory, uniqueness constraints |

> **Staff-Level Insight:** Hybridize! Use **Global Consensus / Single-Home Strong Consistency** for `billing & auth` (`< 5%` of writes) and **Active-Active Multi-Leader + CRDTs** for high-volume `user state, carts, preferences` (`95%` of writes).

---

## 6. Deep Dive #2: Replication, Consistency & Conflict Resolution (24–31 min)

### 6.1 Async Replication Lag & Read-Your-Writes (RYW)
- **Problem:** User in Tokyo updates their bio (routed to `us-east` home or local leader), immediately refreshes, and hits a lagging read replica (`lag = 120 ms`) showing the *old* bio.
- **Solution — Causal Session Tokens (Pinned Read):**
  1. Write returns a monotonic causal token: `X-Causal-Token: origin=us-east,seq=482910` (stored in an HTTP-only cookie or mobile client state for e.g. `10s`).
  2. Subsequent read sends that token. The local replica checks `local_applied_seq["us-east"] >= 482910`:
     - **True:** Serve locally in `10 ms`!
     - **False (replica lagging):** Either wait up to e.g. `50 ms` for CDC catch-up, or **transparently proxy that read to `us-east`** (never showing stale data to the writer!).

### 6.2 Hybrid Logical Clocks (HLC) — Why Wall-Clock LWW Fails
- **Pitfall of Pure Wall-Clock LWW:** Physical NTP clocks drift (`10–250 ms`, or jump backwards on NTP step). Region B's clock running 100 ms behind Region A silently overwrites *newer* user edits!
- **Solution — Hybrid Logical Clock (`HLC = (wall_ms, logical_counter, node_id)`):**
  - Combines bounded physical time `pt` with Lamport causal counter `c`:
    - On local event: `l' = max(l, pt)`; if `l' == l` then `c' = c + 1` else `c' = 0`.
    - On receiving message `(l_m, c_m)`: `l' = max(l, l_m, pt)`; advance `c'` above whichever `l` tied, guaranteeing **strictly monotonic causal ordering** ($A \rightarrow B \implies HLC(A) < HLC(B)$) with `node_id` as deterministic tie-breaker!

### 6.3 CRDTs vs. Last-Write-Wins (LWW)
- **When LWW is dangerous:** Two regions concurrently decrement inventory or add different items to a shopping cart JSON blob—LWW drops one user's entire edit!
- **Use Conflict-Free Replicated Data Types (CRDTs)** for algebraic convergence:
  - **`G-Counter` / `PN-Counter`:** Per-region vector `{us: 10, eu: 4}`; merge takes element-wise `max()`—never loses concurrent increments (likes, quota usage).
  - **`LWW-Element-Set` (or `OR-Set`):** Tracks `(add_hlc, remove_hlc)` per element (e.g., cart items `sku_1`, tags)—concurrently adding `sku_A` in US and `sku_B` in EU merges cleanly to `{sku_A, sku_B}`!

### 6.4 GDPR & Data Residency Pinning
- Maintain a lightweight **Global Routing Directory** (`user_id -> residency_zone, home_region`) containing **zero PII** (hashed IDs only).
- Tag every DB row & Kafka CDC event with `residency_zone` (`EU` vs `GLOBAL`).
- Cross-region CDC replicators enforce a **hard egress policy filter**: records tagged `EU_STRICT` are allowed to replicate **only** within EU-sovereign regions (`eu-central` $\leftrightarrow$ `eu-west`) and are dropped before crossing transatlantic cables!

---

## 7. Deep Dive #3: Disaster Recovery & Failover (31–36 min)

### 7.1 Preventing Split-Brain (External Witness + Fencing Tokens)
- **The Classic Nightmare:** Network cable between `us-east` and `eu-central` cuts (`network partition`). Both regions think the other is dead, both promote themselves to Primary, and both accept conflicting writes (`double-spend / split-brain`)!
- **Solution (Two-Part Defense):**
  1. **External Quorum / Witness (Odd Number of Fault Domains!):** Place a lightweight **Witness / Raft Coordinator** in a **3rd neutral failure domain** (e.g., `us-west` or 3-region Raft quorum). An isolated region (`1` of `3` votes) **cannot** renew its primary lease and automatically steps down into **read-only mode**!
  2. **Monotonic Fencing Tokens (`fencing_epoch`):** Every failover increments `epoch` (`17 -> 18`) in the Witness. All writes and CDC streams carry `epoch`. Storage nodes and downstream consumers **reject** any write from a "zombie old primary" still carrying `epoch = 17`!

### 7.2 Grey Failure Detection (The Hardest Failure Mode!)
- A region rarely fails cleanly (`100% down`). **Grey failures** happen when `/healthz` returns `200 OK`, while `40%` of DB queries time out or a broken NIC drops packets between App and DB.
- **Detection:** Combine **out-of-band synthetic canaries** (executing real end-to-end read+write probes from outside the region) with **passive telemetry** (regional 5xx burn rate, p99 latency > 1s for 60s, CDC lag spike).

### 7.3 Automated vs. Human-Gated Failover & Failback
- **Stateless Traffic Drain (Automated, `< 15–30s`):** GeoDNS / Anycast Traffic Director automatically shifts edge traffic away from an unhealthy region using pre-warmed peer capacity (`N+1` regional headroom—keep each region at `<= 60%` peak CPU so 2 surviving regions can absorb the 3rd!).
- **Stateful DB Primary Promotion (Guarded!):**
  - If `RPO > 0` (async replication), promoting a standby **risks losing the unreplicated `1–5s` tail** (and complicates failback).
  - Use **automated failover** only with strict **Witness lease expiration + quorum health verification**, or **1-click human-gated runbook** (`< 2 min` RTO) for critical non-zero-RPO databases to prevent false-positive thrashing!
- **Failback & Reconciliation:**
  - Never blindly flip traffic back to the recovered old primary!
  - Steps: (1) Keep old primary **fenced** (`read-only`), (2) replay missed CDC deltas from the new primary (or merge via CRDT/audit reconciliation queue for any `1–5s` orphaned tail transactions), (3) pre-warm caches (`cache warming`), (4) shift traffic gradually (`5% -> 25% -> 100%`).
- **Game-Day Chaos Testing:** Run scheduled quarterly regional evacuation drills (`Region Evacuation GameDays`) in production (e.g., Netflix Kong / Chaos Kong) so failover runbooks never rot!

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class GeoRouter {
        -Map~String, RegionHealth~ regions
        -Map~String, UserPolicy~ directory
        +route(userId, clientRegion, opType) RouteDecision
        +updateHealth(regionId, healthy, latencyMs) void
    }
    class HybridLogicalClock {
        -long wallMs
        -int logical
        -String nodeId
        +tick(physicalMs) HlcTimestamp
        +receive(remoteTs, physicalMs) HlcTimestamp
    }
    class WitnessCoordinator {
        -long epoch
        -String currentPrimary
        -double leaseExpiresAt
        +acquirePrimaryLease(regionId) LeaseResult
        +fenceAndPromote(newRegionId) LeaseResult
        +validateEpoch(epoch) bool
    }
    class MultiRegionStore {
        -Map~String, RegionReplica~ replicas
        -WitnessCoordinator witness
        +writeLww(regionId, userId, key, val, epoch) WriteResult
        +writeCrdtAdd(regionId, userId, key, elem, epoch) WriteResult
        +readWithRyw(regionId, userId, key, causalToken) ReadResult
        +replicateOnce() int
    }
    class LwwElementSet {
        -Map~String, HlcTimestamp~ adds
        -Map~String, HlcTimestamp~ removes
        +add(elem, ts) void
        +remove(elem, ts) void
        +merge(other) void
        +elements() Set~String~
    }

    GeoRouter --> MultiRegionStore : routes to region
    MultiRegionStore --> WitnessCoordinator : verifies fencing epoch
    MultiRegionStore --> HybridLogicalClock : stamps causal writes
    MultiRegionStore --> LwwElementSet : CRDT state merge
```

### Key LLD Patterns & Why They Impress Interviewers
1. **Policy-Driven `GeoRouter`:** Composes **GDPR Residency Pinning** (hard constraint) + **Health Filter** + **Lowest-Latency Fallback** cleanly without scattering `if region == "EU"` checks in business code.
2. **Causal Token Read-Your-Writes (`read_with_ryw`):** Tracks per-region replication sequence vectors (`applied_seq[origin_region]`) and transparently falls back to the causal origin region when the local replica lags behind the client's `CausalToken`.
3. **Hybrid Logical Clock (`HybridLogicalClock`):** Guarantees causal monotonicity even when physical clocks skew backwards across regions.
4. **CRDT Merge (`LwwElementSet` & `GCounter`):** Demonstrates deterministic, commutative, associative, idempotent state convergence across multi-leader replicas.
5. **Monotonic `FencingToken` (`WitnessCoordinator`):** Proves mathematically that an isolated zombie primary cannot corrupt state after failover.

*(See runnable reference implementation in [global_multi_region_application_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/global_multi_region_application_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **N+1 Capacity Headroom (Never Run Regions at 90% CPU):** If 1 of 3 regions dies, each surviving region absorbs `+50%` traffic (`1.5x`). Autoscale alerts must fire if global fleet utilization exceeds `55–60%`.
- **Cache Cold-Start Stampede on Failover:** When `us-east` drains into `us-central`, `us-central`'s Redis cache is cold for `us-east` hot keys. Protect DBs with **Request Coalescing (SingleFlight)** + **shadow traffic / continuous metadata pre-warming**.
- **DNS TTL Trap:** Sticky OS/JVM DNS caches ignore `30s` TTLs! Use **Anycast BGP** (failover in `< 5–10s` independent of client DNS) or HTTP/gRPC client-side endpoint lists refreshed over control-plane streams.

### Top 10 Rapid-Fire Interview Follow-ups
1. **Why can't we just use synchronous Paxos/Raft across US, EU, and APAC for everything?**
   - Speed-of-light RTT (`80–150 ms`) makes every write take `100+ ms` (plus tail latency), killing UX and throughput. Reserve global consensus for low-volume critical state (`RPO=0` ledgers/auth).
2. **How do you guarantee Read-Your-Writes with asynchronous cross-region replication?**
   - Return a **causal session token** (`origin_region:seq`) on write; on subsequent reads, if the local replica's applied sequence `< token.seq`, proxy that read to `origin_region` (or wait briefly).
3. **What goes wrong with simple timestamp Last-Write-Wins (LWW)?**
   - Physical NTP clock skew causes older writes from a fast-clock server to overwrite newer writes from a slow-clock server; also LWW loses concurrent edits to sets/counters. Use **HLC + CRDTs**.
4. **How do you prevent split-brain when an inter-region network link breaks?**
   - Never rely on 2-node heartbeats! Use an **external Witness / odd-node Raft quorum** issuing leases with **monotonic fencing tokens**; storage rejects writes with stale tokens.
5. **How do you enforce GDPR EU data residency in a global app?**
   - Keep a PII-free **Global Routing Directory** mapping EU users to `eu-central` (failover only to `eu-west`), pin their DB shards in EU, and filter EU-tagged rows out of cross-continental CDC streams.
6. **What is a "grey failure" and how do you detect it?**
   - A partial failure (slow DB, packet loss, TLS cert mismatch) where shallow `/healthz` still returns `200 OK`. Detect via **external end-to-end synthetic canaries** + passive p99/5xx burn-rate monitors.
7. **Should regional failover be 100% automated?**
   - **Stateless traffic steering** (Anycast/LB drain) should be automated (`< 30s`). **Stateful async DB promotion** is best gated by Witness lease expiry + strict quorum checks (or 1-click human confirmation) to avoid data-loss thrashing on transient network blips.
8. **How do you handle failback after the crashed region comes back online?**
   - Keep the recovered region fenced (`read-only`), catch up missed CDC events, reconcile any `RPO` tail conflicts in an audit log, warm caches, and shift traffic gradually (`5% -> 25% -> 100%`).
9. **How do you prevent cascading failure when a failed region's traffic slams surviving regions?**
   - Maintain `N+1` headroom (`<= 60%` steady-state utilization), enable **Request Coalescing (SingleFlight)** for cold-cache protection, and shed low-priority background traffic first.
10. **How do you prove your DR plan actually works?**
    - **Game-Day Chaos Engineering:** Periodically evacuate a live production region (e.g., drain `us-east` for 30 min) and verify RTO, RPO, RYW tokens, and cache absorption under real load.

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: we route users via **Anycast + GeoDNS** combined with a PII-free **Residency Directory** (`EU_STRICT` pinned to EU). Reads hit the nearest healthy region in **`< 100 ms`**, guarded by **causal session tokens** so writers never observe stale replicas (`Read-Your-Writes`). Multi-region updates propagate asynchronously over a **CDC bus** stamped with **Hybrid Logical Clocks** and merge deterministically via **CRDTs** (`LWW-Element-Set`, `G-Counter`), reserving synchronous quorum for `RPO=0` critical data. Finally, an external **Witness issues monotonic fencing tokens** to prevent split-brain during grey failures or partitions, enabling `< 30s` RTO failover and safe failback reconciliation."*
