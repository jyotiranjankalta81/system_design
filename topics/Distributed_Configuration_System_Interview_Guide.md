# Distributed Configuration System (Versioning & Dynamic Updates) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can lead a 45-minute System Design interview for a **Distributed Configuration Management System (etcd / ZooKeeper / Consul / Meta Zeus / AWS AppConfig / Apollo style)** from scratch—covering **HLD**, **CP Control Plane vs. AP Data Plane**, **Immutable Monotonic Versioning & O(1) Rollback**, **Hierarchical Scope Resolution**, **Real-Time Watch Fan-Out & Thundering Herd Protection**, **Canary Rollouts**, and **clean LLD**—without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Framing** | Functional (`Publish` with CAS, `Get`, `Watch`, scoped overrides, progressive rollouts, instant rollback), Non-functional (**CP control plane + AP data plane**, `< 2s` global propagation, `99.999%` client read availability). |
| **05–09 min** | **2. Back-of-the-Envelope Math** | Hot config footprint (`~5 GB` fits in RAM), low write QPS (`~100–500/s`) vs. massive fan-out (`200k+` connected clients), why short-polling and direct-push fail, **Watch Fan-Out Proxy + Sidecar** math. |
| **09–13 min** | **3. API Design & Data Model** | gRPC/HTTP APIs (`PublishConfig`, `CreateRollout`, `RollbackConfig`, `GetConfig` with ETag, `WatchConfigs` stream), `ConfigVersion`, `ScopeRule`, `RolloutPolicy`, `AuditLog`. |
| **13–19 min** | **4. High-Level Architecture** | Control Plane (AuthZ, Schema/Policy Validator, Raft Metadata Store, Immutable Blob Store, Rollout Controller) + Data Plane (Regional Watch Fan-Out Proxies, Host Sidecars, Client SDK + LKG Disk Cache). |
| **19–27 min** | **5. Deep Dive #1: Versioning, Scopes & Rollback** | **Monotonic versions on rollback** (`v5 -> v6` copying `v4`, NEVER reverting version number), CAS (`expected_base_version`), hierarchical override precedence, deterministic effective ETag, 3-layer validation pipeline. |
| **27–35 min** | **6. Deep Dive #2: Dynamic Updates & Herd Control** | Push vs. Pull vs. Long-Poll vs. gRPC Bidi Stream, `last_seen_revision` cursor + compaction fallback, **Thundering Herd** mitigation (Fan-Out Tree, Paced Push, Delta Patch, Jittered Reconnect), **RCU Atomic Snapshot Swap** in SDK. |
| **35–38 min** | **7. Deep Dive #3: Canary Rollouts & Resilience** | Deterministic canary bucketing (`hash(rollout_id, instance_id) % 100`), health-gated progression & auto-rollback, **LKG (Last Known Good)** atomic disk cache + poison-pill quarantine. |
| **38–43 min** | **8. LLD (Low-Level Design)** | Class diagram, `ConfigValidator` chain, `VersionedConfigStore` (CAS + Hierarchical Resolution + Rollout), `RevisionLog`, `WatchBroker`, `ConfigClientSDK` (RCU + atomic LKG + quarantine). |
| **43–45 min** | **9. Edge Cases & Rapid-Fire Q&A** | Why rollback increments version, multi-key tearing (atomic bundles), secrets management (KMS envelope encryption), Raft compaction mid-disconnect, poison-pill crash loops. |

---

## 1. Requirements & Core Framing (00–05 min)

### Functional Requirements (FR)
1. **CRUD & Scoped Configuration (`Publish` / `Get`):** Store structured configurations (JSON/YAML/Protobuf key-value sets or typed bundles) organized by **namespace** and **hierarchical scopes** (`global` $\rightarrow$ `region` $\rightarrow$ `env` $\rightarrow$ `service` $\rightarrow$ `cluster` $\rightarrow$ `instance`).
2. **Immutable Versioning & Audit Trail:** Every change produces an immutable, monotonically increasing version with SHA-256 `etag`, author, commit message, timestamp, and optimistic concurrency (`expected_base_version`).
3. **Real-Time Dynamic Updates (`Watch`):** Connected microservices receive configuration changes in **real time (`< 1–5s` p99)** without restarting processes or tight polling.
4. **Validation & Progressive Rollouts:** Reject malformed/unsafe configs before publish. Support staged canary rollouts (`1% -> 10% -> 50% -> 100%`) with bake time and **instant 1-click or automated rollback**.
5. **Client Resilience & Local Fallback:** Applications must never crash or fail to start if the configuration service is temporarily unreachable (use in-memory snapshot + local **Last Known Good (LKG)** disk cache).

### Non-Functional Requirements (NFR)
1. **Asymmetric Consistency & Availability (The #1 Interview Insight!):**
   - **Control Plane (Writes / Versioning / Rollouts) = CP:** Linearizable via Raft/Paxos. Guarantees strict version ordering, no lost updates (CAS), and zero split-brain config publishes.
   - **Data Plane (Reads / Watch Delivery / SDK) = AP (`99.999%` availability):** Reads are local (`< 1 ms` from SDK memory, `< 5 ms` from sidecar/edge). A control-plane outage **must never** bring down production traffic.
2. **High Fan-Out Scale:** Support `200,000+` concurrent client instances watching `50,000+` config keys/bundles.
3. **Blast-Radius Protection:** Rate-limited/paced push fan-out (no thundering herd), atomic multi-key bundle updates (no half-applied configs), and safe reload without tearing in-flight requests.

> **Interview Tip — Ask 3 crisp clarifying questions, then lock defaults:**
> *"1) Are we managing dynamic runtime configs and feature flags (small KB payloads pushed in seconds), or large multi-GB ML artifacts? 2) Should clients survive a total control-plane outage during both steady-state and cold-start? 3) Do we need hierarchical overrides (global -> env -> region -> service) and canary percentage rollouts?"*
> *(Lock defaults: Small structured configs `1 KB–100 KB`; CP writes + AP reads/watches with LKG/edge fallback; yes to hierarchical overrides and canary rollouts.)*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

Let's size a production Distributed Config Service serving **200,000 microservice instances** across **10,000 hosts**:

1. **Storage & Memory Footprint:**
   - `50,000` active config bundles $\times$ `5 KB` average payload $\times$ `20` hot versions in fast store = **~5 GB**.
   - *Takeaway:* The entire active dataset + hot version history fits **in RAM** of a 3-node or 5-node Raft cluster (backed by NVMe WAL + snapshots), while older historical versions archive cleanly to S3/Object Storage.

2. **Write Throughput (Control Plane is Light):**
   - Human engineers, CI/CD pipelines, and auto-remediation bots generate ~`50–500` writes/sec peak.
   - A single Raft group handles `~10,000–20,000` writes/sec $\implies$ **Control-plane write throughput is NOT the bottleneck!** (Partitioning is needed for **watch fan-out**, not write QPS.)

3. **Read & Fan-Out Math (Data Plane is the Real Bottleneck!):**
   - **Naive Short Polling (every 5s):** `200,000 / 5 = 40,000 QPS` $\times$ `5 KB` = **`200 MB/s` (1.6 Gbps)** continuously wasted even when **zero** configs changed.
   - **Naive Direct Push from Raft Leader:** If a global config changes and `200,000` clients connect directly to the Raft leader:
     - `200,000` persistent TLS sockets on 1 leader = file-descriptor & memory exhaustion (`~10 GB+` kernel socket buffers).
     - `200,000 × 5 KB = 1 GB` outbound burst from 1 node $\implies$ **NIC saturation & leader election timeout!**
   - **Production Fan-Out Tree (Control Plane $\rightarrow$ Regional Watch Proxies $\rightarrow$ Host Sidecars):**
     - Deploy **40 stateless Watch Fan-Out Proxies** across AZs/regions.
     - With a **node-local Host Agent (DaemonSet)** on `10,000` hosts (20 pods/host): external connections drop **20x** (`200k` $\rightarrow$ `10k`, i.e., **~250 connections per Watch Proxy**!).
     - Even without host agents, `200,000 / 40 = 5,000` gRPC streams per Watch Proxy $\times$ `~30 KB` per stream = **`~150 MB` RAM** per proxy.
     - With **100 ms–1 s paced push** (`5,000` notifications/sec/proxy $\times$ `5 KB` = `25 MB/s` = `200 Mbps`), a single global change propagates to all 200,000 instances in **< 1–2 seconds** with zero saturation!

---

## 3. API Design & Data Model (09–13 min)

### Control Plane gRPC / HTTP API (CP — Strong Consistency)

```protobuf
// 1. Publish a new immutable version (with Optimistic Locking CAS + Idempotency)
PublishConfig(
  namespace: string,           // e.g. "payments/checkout-svc"
  key: string,                 // e.g. "runtime.json"
  scope: ScopeSelector,        // { env: "prod", region: "us-east", service: "checkout" }
  payload_bytes: bytes,
  schema_id: string,
  expected_base_version: int64, // CAS! Rejects with 409 Conflict on concurrent edit
  author: string,
  commit_message: string,
  idempotency_key: string
) -> { version: int64, global_revision: int64, sha256_etag: string, created_at_ms: int64 }

// 2. Create a progressive canary rollout
CreateRollout(
  namespace: string,
  key: string,
  target_version: int64,
  stages: repeated RolloutStage, // [{ percentage: 1, bake_sec: 120 }, { percentage: 10, ... }, { percentage: 100 }]
  auto_rollback_on_error: bool
) -> { rollout_id: string, status: RolloutStatus }

// 3. Instant Rollback (ALWAYS creates a NEW monotonic version!)
RollbackConfig(
  namespace: string,
  key: string,
  scope: ScopeSelector,
  target_version: int64,
  reason: string,
  author: string
) -> { new_version: int64, copied_from_version: int64, global_revision: int64 }
```

### Data Plane gRPC / HTTP API (AP — High Availability)

```protobuf
// 1. Cold-Start / Fallback Fetch (Conditional GET via ETag / Version)
GetConfig(
  namespace: string,
  key: string,
  client_context: { env, region, service, cluster, instance_id, labels },
  known_etag: string
) -> { status: OK | NOT_MODIFIED, effective_version: int64, global_revision: int64,
       resolved_payload: bytes, etag: string, hmac_signature: string }

// 2. Multiplexed Real-Time Watch Stream (1 connection per client/sidecar)
WatchConfigs(stream {
  subscriptions: repeated { namespace, key, last_seen_revision: int64, known_etag: string },
  client_context: ClientContext
}) -> stream ConfigChangeEvent {
  namespace: string,
  key: string,
  effective_version: int64,
  global_revision: int64,
  etag: string,
  delivery_mode: FULL_SNAPSHOT | JSON_MERGE_PATCH | RESET_REQUIRED,
  payload_or_patch: bytes
}

// 3. Optional Telemetry / Health ACK for Automated Canary Gates
ReportApplyStatus(instance_id, namespace, key, version, status /* APPLIED | REJECTED | CRASH_QUARANTINED */)
```

### Core Data Models

| Entity | Key Fields | Purpose |
| :--- | :--- | :--- |
| **`ConfigEntry`** | `namespace`, `key`, `scope_key`, `head_version`, `active_rollout_id`, `schema_id` | Tracks current head pointer and active rollout per scoped config. |
| **`ConfigVersion`** | `(namespace, key, scope_key, version)`, `payload`, `sha256_etag`, `parent_version`, `rollback_of_version`, `author`, `created_at_ms` | Immutable snapshot of every historical state. Never modified or deleted in place. |
| **`RevisionEntry`** | `global_revision` (monotonic), `namespace`, `key`, `scope_key`, `version`, `op_type`, `timestamp_ms` | Append-only Raft commit log index used as cursor for Watch replay. |
| **`RolloutPolicy`** | `rollout_id`, `target_version`, `baseline_version`, `stages`, `current_stage_idx`, `state`, `error_count` | State machine governing gradual canary expansion and auto-rollback. |
| **`AuditRecord`** | `audit_id`, `actor`, `action`, `diff_summary`, `reason`, `timestamp_ms` | Tamper-evident compliance log ("who changed what, when, and why"). |

---

## 4. High-Level Architecture (13–19 min)

```mermaid
flowchart TB
    subgraph CP ["Control Plane (CP - Strong Consistency / Raft)"]
        Admin["Admin UI / CI-CD / CLI"] --> AuthGW["Control Gateway (AuthN/RBAC/Approval)"]
        AuthGW --> Validator["3-Layer Validator (Schema + Policy + Diff)"]
        Validator --> MetaRaft["Raft Metadata & Revision Store (etcd/Raft)"]
        Validator --> BlobStore["Immutable Version Archive (S3 / GCS)"]
        MetaRaft --> RolloutCtrl["Rollout Controller (Canary & Health Gate)"]
        RolloutCtrl --> MetaRaft
    end

    subgraph DP ["Data Plane Distribution Tier (AP - 99.999% Availability)"]
        MetaRaft -- "Watch CDC Stream (revision + metadata)" --> Relay["Regional Fan-Out Proxies (In-Memory Cache + Pub/Sub)"]
        BlobStore -. "Cold-start / Compaction Fallback" .-> CDN["CDN / Read-Through Snapshot Cache"]
    end

    subgraph Fleet ["Application Fleet (200k Instances)"]
        Relay -- "Multiplexed gRPC Stream / Long-Poll" --> Sidecar["Host Sidecar / DaemonSet Agent (Optional)"]
        Sidecar -- "Local IPC / Unix Socket" --> SDK["App Client SDK (RCU Memory + LKG Disk Cache)"]
        Relay -- "Direct gRPC Stream (if no sidecar)" --> SDK
        CDN -. "Bootstrap Fallback if Proxies Down" .-> SDK
    end
```

### Key Architectural Separations (Explain These Explicitly!)
1. **Why separate Control Plane (CP) from Data Plane (AP)?**
   - A bad network partition or overload in the Control Plane (e.g., an admin running a massive audit query or Raft leader re-election) **must never** drop client reads or prevent services from booting.
   - Regional Fan-Out Proxies cache the latest resolved configs in memory and keep serving reads/watches even if the Raft Control Plane is completely unreachable!
2. **Why put a Host Sidecar / DaemonSet Agent on K8s/VMs?**
   - Co-locates a tiny agent on each physical/virtual host (`20` app pods share `1` upstream watch stream).
   - App pods read from localhost/Unix socket in `< 0.5 ms`, and the host agent maintains a shared LKG disk directory so newly started pods cold-start instantaneously even during a regional control-plane outage.
3. **Why keep an Immutable Snapshot Archive on Object Storage + CDN?**
   - If a Watch Proxy restarts cold or a massive fleet autoscaling event spins up `10,000` new pods simultaneously, cold-start bootstrap requests hit the **CDN / S3 Snapshot Cache** instead of hammering the Raft cluster!

---

## 5. Deep Dive #1: Versioning, Scopes & Rollback (19–27 min)

### 5.1 Why Rollback MUST Create a New Monotonic Version
A classic junior trap is thinking rollback means "set `active_version` back from `5` to `4`" or deleting `v5`. **Never do this!**
- **Problem if version decrements (`5 -> 4`):**
  - Client A already received `v5`. When the server pushes `v4`, Client A's SDK compares `incoming_version (4) <= current_version (5)` and **drops it as a stale/out-of-order message**!
  - Or, if Client B was on `v4`, upgraded to `v5`, and the Watch cursor tracks `global_revision`, reverting version numbers breaks monotonic ordering and pollutes audit history.
- **Correct Production Design:**
  - `RollbackConfig(target_version=4)` creates **`v6`**, whose payload is copied verbatim from `v4`, with metadata `rollback_of_version = 4` and a new `global_revision`.
  - Every client sees `6 > 5`, converges monotonically, and the audit log preserves the full causal timeline: `v4 -> v5 (bad) -> v6 (rollback to v4)`.

### 5.2 Optimistic Concurrency Control (CAS) on Publish
Two engineers editing the same config concurrently must not silently overwrite each other (**Lost Update Anomaly**):
- Every `PublishConfig` passes `expected_base_version` (the version the editor read before modifying).
- Inside the Raft state machine transaction:
  ```text
  if current_head_version != expected_base_version:
      reject with 409 Conflict (ConcurrentModificationError)
  ```
- Additionally, include an `idempotency_key` (TTL 24h) so network retries on timeout don't create duplicate versions (`v6`, `v7`).

### 5.3 Hierarchical Scope Resolution (Layering & Precedence)
Configs rarely apply identically everywhere. We define a strict precedence chain from lowest (broadest) to highest (most specific):

$$\text{global} \;\prec\; \text{region} \;\prec\; \text{env} \;\prec\; \text{service} \;\prec\; \text{cluster} \;\prec\; \text{instance}$$

- **Resolution Semantics:**
  - For structured JSON/map configs, use **deterministic deep-merge** (or explicit key-level override) from lowest precedence to highest precedence.
  - After merging for a client's `ClientContext`, compute **`effective_etag = SHA256(canonical_json(resolved_map))`**.
  - *Massive Bandwidth Win:* If an admin updates `region=eu-west`, the server recomputes effective configs or filters by scope—clients in `us-east` see the exact same `effective_etag` and receive **zero** unnecessary reloads!

### 5.4 Three-Layer Validation Pipeline (Stop Bad Configs Before They Ship!)
Major production outages (Cloudflare, Meta, AWS) often trace back to a single bad config push. Enforce validation **synchronously on `PublishConfig`**:
1. **Layer 1 — Syntax & Schema Validation:** Parse JSON/YAML/TOML and validate against a registered **JSON Schema / Protobuf descriptor** (types, required keys, regex, min/max bounds).
2. **Layer 2 — Semantic & Cross-Field Policy (OPA / Rego / Custom Rules):** Catch logically impossible configs that pass type checks—e.g.:
   - `retry_attempts * per_try_timeout_ms <= total_request_timeout_ms`
   - `connection_pool_max >= connection_pool_min`
   - `feature_rollout_pct` cannot jump from `0%` to `100%` without a canary policy if `env == "prod"`.
3. **Layer 3 — Blast-Radius Diff & Approval Gate:** Compute structured diff + affected instance count; high-blast-radius changes (`> 10%` of prod fleet) require 2-person approval before activating.

---

## 6. Deep Dive #2: Dynamic Updates & Herd Control (27–35 min)

### 6.1 Transport Comparison (Why Streaming + Cursor Wins)

| Mechanism | Propagation Latency | Network Overhead (Idle) | Firewall / NAT Friendly | Offline Catch-up | Verdict |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Short Polling** | High (avg `T/2`) | Terrible (`N / T` QPS) | Yes | Easy | Avoid at scale |
| **Pure Push (Webhook)** | `< 500 ms` | Zero | Poor (inbound ports) | Drops offline clients | Too fragile |
| **HTTP Long-Polling** | `< 1 s` | Low (re-arms on timeout) | Excellent | Via `revision` param | Great fallback |
| **gRPC / HTTP/2 Bidi Stream** | **`< 200 ms`** | **Minimal (1 multiplexed TCP)** | **Excellent (client-initiated)** | **Via `last_seen_revision`** | **Primary choice** |

### 6.2 How the Watch Protocol Handles Disconnects & Compaction
1. **Steady State:** Client holds **1 multiplexed gRPC stream** to a Watch Proxy carrying `subscriptions = [(ns, key, last_seen_revision)]`.
2. **Incremental Replay:** When a client reconnects with `last_seen_revision = 1050` and the server is at `1065`:
   - If `1050 >= log.oldest_retained_revision`, the Watch Proxy replays only the **15 missed events** (or coalesced latest version per changed key!) in order.
3. **Compaction Catch-Up (`RESET_REQUIRED`):**
   - If the client was offline for days and `1050 < log.oldest_retained_revision`, the server emits `RESET_REQUIRED` (equivalent to etcd's `ErrCompacted`).
   - The client SDK immediately triggers a **full snapshot fetch** (`GetConfig`) from the Watch Proxy / CDN Snapshot Cache and resets its `last_seen_revision`.

### 6.3 Preventing Thundering Herd & Network Meltdowns
1. **Edge Fan-Out Tree + Host Sidecar:** Control Plane pushes once to ~40 proxies; proxies fan out to ~10k host agents (or 200k pods). Raft leader is completely shielded.
2. **Paced / Jittered Notification Dispatch:** Watch Proxies push notifications through a token-bucket pacer (e.g., max `5,000` pushes/sec per proxy) so `200,000` pods don't all parse, GC, or re-open DB pools at the exact same millisecond!
3. **Delta Patches + Coalescing:** If a `100 KB` routing table changes 1 entry, send an **RFC 7396 JSON Merge Patch (`~200 B`)** if `len(patch) < 0.5 * len(full)` and `client_version == prev_version`. If a key changes 5 times in 100ms, coalesce and deliver the latest state.
4. **Reconnect Storm Protection:** On Watch Proxy crash/deploy, clients reconnect using **Exponential Backoff with Full Jitter** (`sleep = random(0, min(cap, base * 2^attempt))`).

### 6.4 Client-Side Safe Dynamic Reloading (Zero Half-Baked Reads!)
- **RCU (Read-Copy-Update) Immutable Snapshot Swap:**
  - Inside the client application, `ConfigSnapshot` is **immutable**.
  - On update, the SDK builds a brand-new `ConfigSnapshot`, runs client-side app validators, and swaps a single atomic reference (`self._snapshot = new_snapshot`).
  - In-flight HTTP/RPC handlers holding a local reference to `old_snapshot` finish cleanly; new requests pick up `new_snapshot`.
- **Atomic Config Bundles (Preventing Multi-Key Tearing):**
  - Never split coupled parameters (e.g., `db.host` and `db.password` or `rate_limit.qps` and `rate_limit.burst`) across independent uncoordinated watches. Group coupled keys into a **single versioned bundle** updated atomically under one `effective_version`.

---

## 7. Deep Dive #3: Progressive Rollouts & Client Resilience (35–38 min)

### 7.1 Deterministic Canary Bucketing
When rolling out `v5` over baseline `v4` at `canary_pct = 10%`:
```python
bucket = int.from_bytes(blake2b(f"{namespace}:{key}:{rollout_id}:{instance_id}".encode(), digest_size=8).digest(), "big") % 100
target_version = v5 if bucket < canary_pct else v4
```
- **Why deterministic hashing?**
  - **Monotonic Cohort Expansion:** Increasing `10% -> 25%` adds `buckets 10..24` while keeping `buckets 0..9` on `v5`—no flapping!
  - **Stateless Resolution:** Any Watch Proxy can independently compute which version an `instance_id` belongs to without querying a central session table!
  - **Explicit Overrides:** Allow `selector_tags` (e.g., `canary=true` or `region=us-west-2`) to pin specific cohorts in Stage 0 before percentage rollout.

### 7.2 Automated Canary Health Gate & Poison-Pill Quarantine
What if `v5` passes JSON Schema validation, **but triggers an application panic / OOM 200ms after `on_change` fires**?
1. **Two-Phase Local Apply + Health Bake:**
   - SDK receives `v5`, updates in-memory snapshot, and fires `on_change` listeners.
   - **CRITICAL:** SDK **DOES NOT overwrite the LKG disk cache yet!**
   - Only after `on_change` succeeds without throwing AND the process survives a brief local health check (e.g., `5–10s` or explicit `mark_healthy(v5)`), the SDK atomically persists `v5` to LKG (`write tmp -> fsync -> os.replace`).
2. **Poison-Pill Crash-Loop Quarantine:**
   - Before applying `v5` in memory, write a small pending marker file (`pending_version = 5`). Clear it once healthy.
   - If the process **crashes** while `pending_version == 5` and restarts: on boot, the SDK detects the un-cleared `pending_version = 5`, **quarantines `v5`** locally, boots safely from **LKG (`v4`)**, and reports `CRASH_QUARANTINED` to the Rollout Controller!
   - When `CRASH_QUARANTINED` or error metrics cross threshold (e.g. `> 1%` of canary fleet), `RolloutController` triggers **automatic rollback (`v6 = copy of v4`)**!

---

## 8. Low-Level Design (LLD) (38–43 min)

### Class Diagram

```mermaid
classDiagram
    class ConfigValidator {
        <<interface>>
        +validate(namespace, key, payload) None
    }
    class SchemaValidator {
        -Dict~str, FieldSpec~ _schema
        +validate(namespace, key, payload) None
    }
    class PolicyValidator {
        -List~Callable~ _rules
        +validate(namespace, key, payload) None
    }
    class CompositeValidator {
        -List~ConfigValidator~ _validators
        +validate(namespace, key, payload) None
    }

    class ConfigVersion {
        +int version
        +int global_revision
        +Dict payload
        +str etag
        +int parent_version
        +int rollback_of_version
        +str author
        +int created_at_ms
    }

    class RevisionLog {
        -int _next_revision
        -int _max_retained
        -Deque~RevisionEvent~ _events
        +append(event) int
        +since(last_revision) List~RevisionEvent~
    }

    class RolloutController {
        -Dict~str, RolloutPolicy~ _rollouts
        +create_rollout(...) RolloutPolicy
        +resolve_version_for_client(ns, key, client_ctx, head_ver) int
        +advance_stage(rollout_id) RolloutPolicy
        +report_health(rollout_id, instance_id, healthy) Optional~RolloutPolicy~
    }

    class VersionedConfigStore {
        -CompositeValidator _validator
        -RevisionLog _rev_log
        -RolloutController _rollout_ctrl
        -Dict _entries
        +publish(ns, key, scope, payload, expected_base_version, ...) ConfigVersion
        +rollback(ns, key, scope, target_version, reason, author) ConfigVersion
        +resolve_effective_config(ns, key, client_ctx) ResolvedConfig
    }

    class WatchBroker {
        -VersionedConfigStore _store
        -Dict~str, WatchSession~ _sessions
        +subscribe(client_id, client_ctx, subs) WatchSession
        +notify_revision(event) int
        +poll_events(client_id, timeout_s) List~ConfigDelivery~
    }

    class LKGFileStore {
        -Path _base_dir
        +save_lkg(ns, key, snapshot) None
        +load_lkg(ns, key) Optional~ClientSnapshot~
        +mark_pending(ns, key, version) None
        +clear_pending(ns, key, version) None
        +get_quarantined(ns, key) Set~int~
    }

    class ConfigClientSDK {
        -WatchBroker _broker
        -VersionedConfigStore _store
        -LKGFileStore _lkg
        -ClientSnapshot _current
        +bootstrap(ns, key) ClientSnapshot
        +sync_once(ns, key) bool
        +get(path, default) Any
    }

    SchemaValidator ..|> ConfigValidator
    PolicyValidator ..|> ConfigValidator
    CompositeValidator ..|> ConfigValidator
    VersionedConfigStore --> CompositeValidator
    VersionedConfigStore *-- RevisionLog
    VersionedConfigStore *-- RolloutController
    VersionedConfigStore *-- ConfigVersion
    WatchBroker --> VersionedConfigStore
    ConfigClientSDK --> WatchBroker
    ConfigClientSDK --> VersionedConfigStore
    ConfigClientSDK *-- LKGFileStore
```

### Design Patterns & Concurrency Highlights
1. **Chain / Composite Validation (`CompositeValidator`):** Cleanly stacks syntactic `SchemaValidator` + semantic `PolicyValidator` before touching Raft state, rejecting invalid configs synchronously.
2. **Thread-Safe Control Plane (`threading.RLock` in `VersionedConfigStore`):** Serializes `publish()` CAS checks, `global_revision` assignment, and `RevisionLog.append()` atomically so Watch consumers never observe out-of-order revisions or gaps.
3. **Compaction-Aware Replay (`RevisionLog`):** Bounded deque tracks `_oldest_revision`. If a lagging client requests `since(r)` where `r < _oldest_revision`, it raises `CompactedRevisionError`, triggering an automatic full-snapshot reset.
4. **RCU Atomic Snapshot + Two-Phase LKG (`ConfigClientSDK`):** Reads lock-free from immutable `ClientSnapshot` reference; updates validate locally first, swap pointer atomically, mark pending version for crash-loop quarantine, and atomically `write-temp -> fsync -> os.replace` LKG only after health confirmation.

> **Reference Implementation:** See [distributed_configuration_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/distributed_configuration_lld.py) for a complete, runnable Python implementation covering 3-layer validation, CAS + idempotency, monotonic rollback, hierarchical scope deep-merge, deterministic canary rollouts with auto-rollback, compaction-aware `RevisionLog`, multiplexed `WatchBroker` (with delta vs. full snapshot delivery), and `ConfigClientSDK` (RCU swap, atomic LKG disk fallback, and poison-pill crash-loop quarantine), along with a full test suite.

---

## 9. Edge Cases & Rapid-Fire Tricky Follow-ups (43–45 min)

1. **Q: "Why does `RollbackConfig(target_version=4)` create `v6` instead of restoring `v4` as current?"**
   - *A:* Watch streams and client caches enforce monotonic version progression (`incoming > current`). If rollback reverted the version number to `4`, clients already running `v5` would discard `v4` as stale! Creating `v6` (with `v4`'s payload and `rollback_of_version=4`) ensures monotonic convergence across every client while keeping history immutable.

2. **Q: "How do you handle Secrets (DB passwords, API keys, TLS certs) vs. standard configs?"**
   - *A:* **Never** store plaintext secrets in regular config logs, Watch Proxies, or LKG disk files! Store either:
     1. **Opaque secret references** (`secret_ref: "vault://prod/db/orders"`) that the Client SDK resolves directly from KMS/Vault using workload identity (SPIFFE/IAM) with short-lived in-memory TTLs, **OR**
     2. **Envelope-encrypted values** encrypted with a per-service KMS Data Encryption Key (DEK) so Watch Proxies only forward ciphertext they cannot decrypt.

3. **Q: "What happens if a config passes schema validation, yet causes the app to crash 200ms after applying it (Poison Pill)?"**
   - *A:* Two-layer defense: **(a) Canary 1% stage** limits blast radius to a tiny slice of instances; **(b) Client SDK Poison-Pill Quarantine** writes a `pending_version` marker before applying and updates LKG **only after** `apply + health_bake` succeeds. If the process crashes and restarts, it detects `pending_version`, quarantines that version, boots on LKG, and emits `CRASH_QUARANTINED` so the Rollout Controller auto-rolls back!

4. **Q: "How do you prevent Multi-Key Tearing (e.g., updating `db_host` and `db_port` together)?"**
   - *A:* Model related configs as a **single atomic versioned bundle** (or commit multiple keys in a single Raft multi-op transaction tagged with one `global_revision` barrier), and apply updates on the client via an **RCU atomic snapshot swap** (`self._snapshot = new_snapshot`). In-flight requests see all old fields; new requests see all new fields.

5. **Q: "What if all Watch Proxies AND the Control Plane are down when a service cold-starts (e.g., AZ power event recovery)?"**
   - *A:* Three-tier fallback on `bootstrap()`:
     1. Try Regional Watch Proxy / Control Plane `GetConfig`.
     2. Fallback to **CDN / S3 Read-Through Snapshot Cache** (eventually consistent, `99.9999%` durable).
     3. Fallback to **local LKG file on disk** (written by the host sidecar or previous process run). The service **always boots** unless it is a brand-new host with zero disk state AND S3/CDN is simultaneously down.

6. **Q: "How do you track whether 100% of the fleet actually converged to `v6` ('Config Drift')?"**
   - *A:* Clients piggyback `{ namespace, key, applied_version, etag, status }` on periodic Watch heartbeats (`~every 30–60s`). Aggregated telemetry feeds a **Fleet Convergence Dashboard** (`99.8% on v6, 0.2% stuck on v5`), enabling operators to spot wedged instances before closing an incident.

7. **Q: "How would you extend this to Multi-Region?"**
   - *A:* Keep **one global CP Control Plane** (single primary Raft cluster or global Spanner/CockroachDB, optionally with regional read-only Raft learners) for strict global version monotonicity (`~150ms` cross-region publish latency is fine for humans/CI), paired with **Regional Watch Fan-Out Clusters** and **Regional S3/CDN Snapshot Mirrors**. Reads and watches stay `< 5ms` inside every region and survive WAN splits!
