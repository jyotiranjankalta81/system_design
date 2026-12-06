# Container Orchestration Platform (Scheduling & Reconciliation) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Container Orchestration Platform** (Kubernetes-grade control plane) end-to-end—covering **Watchable State Store (`etcd`)**, **Level-Triggered Reconciliation & Informers**, **Two-Phase Scheduling (`Filter -> Score -> Bind` + Preemption)**, **Rolling Updates (`maxSurge` / `maxUnavailable`)**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Declarative workload specs (`Pod`, `Deployment`), bin-packing/spread scheduling, self-healing & rolling updates, node health & eviction. **NFR:** `5,000+` nodes, `150,000` pods, HA control plane (`2f+1`), level-triggered convergence, `< 1s` normal scheduling latency. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | Cluster state in `etcd` (`~1–2 GB` under `8 GB` cap), Informer Watch fan-out (`5,000+` concurrent watches served by API Server Watch Cache), scheduling throughput (`500–1,000 pods/sec` burst), `NodeLease` heartbeat bandwidth. |
| **09–13 min** | **3. Declarative API & Contracts** | Kubernetes-style resource envelope (`metadata.resourceVersion`, `spec` vs `status`), `Pod`/`Deployment`/`Node` schemas, and `WatchEvent` (`ADDED`, `MODIFIED`, `DELETED`) semantics. |
| **13–17 min** | **4. High-Level Design (HLD)** | Draw full Control Plane + Data Plane: `API Server (Auth/Admission/WatchCache) <-> etcd (Raft)`, `Scheduler`, `Controller Manager (Deployment/ReplicaSet/Node)`, `Worker Nodes (Kubelet + CRI + CNI + CSI + kube-proxy)`. |
| **17–24 min** | **5. Deep Dive #1: Control Plane & Reconciliation** | Why **edge-triggered** fails vs **level-triggered** reconciliation, **Optimistic Concurrency (`resourceVersion` CAS `409 Conflict`)**, **`SharedIndexInformer`** local cache + rate-limiting `WorkQueue`. |
| **24–31 min** | **6. Deep Dive #2: Scheduling Pipeline** | Scheduling Queue (`activeQ` / `backoffQ` / `unschedulable`), Phase 1 **Filtering** (CPU/RAM, Taints/Tolerations, NodeAffinity), Phase 2 **Scoring** (`LeastRequested` vs `BinPack` + `PodTopologySpread`), Phase 3 **Optimistic Binding & Preemption**. |
| **31–36 min** | **7. Deep Dive #3: Node Lifecycle & Updates** | Pod state machine (`Pending -> Running -> Succeeded/Failed`), **Startup/Liveness/Readiness** probes, Deployment **`maxSurge`/`maxUnavailable`** rolling updates & rollback, **`NodeLease` heartbeats** & PDB-aware eviction. |
| **36–42 min** | **8. LLD (Low-Level Design)** | `WatchableStateStore` (`resourceVersion` CAS + watch streams), `TwoPhaseScheduler` (Filter/Score/Preemption), `ReplicaSetController`, `DeploymentController`, `NodeLifecycleController`. |
| **42–45 min** | **9. Ops, Edge Cases & Follow-ups** | `etcd` compaction/defrag, thundering herd on API Server restart, Split-Brain/Zombie pods on partition, PDB deadlock on drain, rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Declarative Workload Management:** Users submit desired state (`Deployment` with replicas, image, CPU/RAM requests, placement constraints); the platform continuously drives actual cluster state to match desired state.
2. **Constraint-Aware Scheduling:** Place `Pending` pods onto eligible worker nodes satisfying CPU/memory capacity, `nodeSelector`/affinity, `Taints/Tolerations`, and multi-AZ high-availability spread—plus **Preemption** for critical workloads.
3. **Self-Healing & Zero-Downtime Rollouts:** Automatically restart crashed containers, reschedule pods off dead nodes, and execute **rolling updates** (`maxSurge`, `maxUnavailable`) with instant revision **rollback**.
4. **Node & Networking Lifecycle:** Track worker node liveness, attach container networking (**CNI**), persistent storage (**CSI**), and L4 service load balancing (`kube-proxy`/eBPF).

### Non-Functional Requirements (NFR)
1. **Cluster Scale:** Support **5,000+ worker nodes** and **150,000 concurrent pods** in a single cluster.
2. **Control Plane High Availability:** Survive control-plane node failures via **3x/5x Raft-backed `etcd`** + stateless active-active API Servers + leader-elected Scheduler/Controller Manager (`Lease` lock).
3. **Level-Triggered Convergence:** Missed watch events, controller restarts, or transient network blips must never leave the cluster permanently out of sync.
4. **Data Plane Independence:** Existing running containers on worker nodes must continue serving traffic even if the entire Control Plane is temporarily unreachable.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a Kubernetes-style container orchestrator targeting 5,000 nodes and 150K pods—focusing on the Watchable API/etcd store, level-triggered Informer/Controller reconciliation loops, the Filter-Score-Bind scheduler with preemption, and Kubelet/Deployment lifecycle. Does that cover the areas you want to go deepest on?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Cluster State Size in `etcd`
- **150,000 Pods** $\times$ `~4 KB/pod` (JSON/Protobuf metadata + spec + status) = **600 MB**.
- **5,000 Nodes** $\times$ `~5 KB/node` + **20,000 Services/Endpoints/ConfigMaps** ($\times$ `5 KB`) = **~125 MB**.
- **Total Active State:** **~750 MB – 1.5 GB** (comfortably below `etcd`'s recommended `8 GB` storage ceiling, keeping snapshots fast and memory bounded!).

### Watch Fan-Out & API Server Caching
- `5,000` Kubelets + `5,000` `kube-proxy` instances + Controllers = **~10,000+ persistent Watch connections** to the API Server.
- **Why API Server Watch Cache (cacher) is mandatory:** If `10,000` watchers each queried `etcd` on every pod update (`500` pod updates/sec), `etcd` would face `5M` reads/sec!
- With an **in-memory Watch Cache** (`ring buffer` of recent `resourceVersion` deltas inside each API Server), `etcd` pushes **1 event** per mutation to each API Server, which fans out in memory to local watchers.

### Scheduling Throughput & Heartbeat Bandwidth
- **Scheduling Throughput:** Burst recovery (e.g., 10% node loss = 15K pods rescheduled): at **500–1,000 pods/sec**, recovery completes in **15–30 seconds**. (Achieved by evaluating only a sampled `percentageOfNodesToScore`, e.g., 10–15% of 5,000 nodes, once enough feasible nodes are found!).
- **Node Heartbeat Bandwidth (Why `NodeLease` Exists):**
  - *Old way:* Sending full `NodeStatus` (`~15 KB` with 100 container images/conditions) every `10s` across `5,000` nodes = `7.5 MB/s` of heavy `etcd` Raft writes!
  - *Modern way (`Lease` object):* Kubelet renews a tiny **`~500 B` `Lease`** every `10s` (`500 * 500 B/s = 250 KB/s` total), and only sends full `NodeStatus` every `5 min` or on status change!

---

## 3. Declarative API & Watch Contracts (09–13 min)

### 3.1 Universal Resource Envelope (Spec vs. Status + CAS)
Every cluster object separates **user intent (`spec`)** from **observed reality (`status`)** and carries a monotonic **`resourceVersion`** for optimistic concurrency control:

```json
{
  "apiVersion": "apps/v1",
  "kind": "Deployment",
  "metadata": {
    "name": "checkout-api",
    "namespace": "prod",
    "uid": "d9a1-4402",
    "resourceVersion": 48291
  },
  "spec": {
    "replicas": 10,
    "strategy": {"maxSurge": 2, "maxUnavailable": 1},
    "template": {
      "labels": {"app": "checkout"},
      "containers": [{"image": "checkout:v2.4", "cpuMilli": 500, "memMi": 512}],
      "priority": 100
    }
  },
  "status": {
    "replicas": 10,
    "readyReplicas": 10,
    "observedGeneration": 3
  }
}
```

### 3.2 Watch Stream Contract (`List` + `Watch`)
```protobuf
enum EventType { ADDED = 0; MODIFIED = 1; DELETED = 2; }

message WatchEvent {
  EventType type = 1;
  uint64 resource_version = 2;
  Object object = 3;
}
```
- **Protocol:** Clients call `List(kind)` $\rightarrow$ receive snapshot at `rv = 48291` $\rightarrow$ open `Watch(kind, resourceVersion=48291)` to stream strictly ordered deltas with **zero missed events**. If `rv` is too old (compacted in `etcd`), server returns `410 Gone` and the client performs a fresh `List`.

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    User(["CLI / GitOps / CI"]) -->|"HTTPS REST + Watch"| LB["Control Plane LB"]

    subgraph ControlPlane ["Control Plane (Multi-AZ HA)"]
        LB --> API["API Server Fleet\n(AuthN/AuthZ, Admission,\nWatch Cache, CAS Validator)"]
        API <-->|"gRPC + Raft Quorum"| Etcd[("etcd Cluster\n(3-5 Raft Nodes,\nMVCC Watchable Store)")]

        Sched["Scheduler (Active Leader)\n(Queue -> Filter -> Score -> Bind)"] <-->|"List/Watch + Bind Pod"| API
        CM["Controller Manager (Active Leader)\n(Deployment, ReplicaSet, Node Controllers)"] <-->|"List/Watch + Reconcile"| API
    end

    subgraph WorkerNode ["Worker Nodes (5,000+ Nodes)"]
        Kubelet["Kubelet (Node Agent)\n(Watch Assigned Pods, Probes, Lease)"] <-->|"Watch Pods / Update Status"| API
        Kubelet --> CRI["Container Runtime (CRI)\n(containerd / runc)"]
        Kubelet --> CNI["CNI Plugin (Pod IP / eBPF)"]
        Kubelet --> CSI["CSI Plugin (Volumes)"]
        KProxy["kube-proxy / eBPF\n(Service VIP -> Pod Endpoints)"] <-->|"Watch Endpoints"| API
    end
```

### End-to-End Lifecycle of `kubectl apply deployment` (`replicas: 3`)
1. **Persist Intent:** User submits `Deployment` $\rightarrow$ `API Server` runs AuthN/AuthZ, Mutating/Validating Admission Webhooks (e.g., inject defaults/sidecar, reject privileged pods), and writes `Deployment` to `etcd` (`status: pending`).
2. **Deployment $\rightarrow$ ReplicaSet:** `DeploymentController` receives Watch event, creates a `ReplicaSet` (`v1`, `replicas: 3`).
3. **ReplicaSet $\rightarrow$ Pods:** `ReplicaSetController` sees `0 < 3` actual pods and creates `3` `Pod` objects (`phase: Pending`, `nodeName: ""`).
4. **Scheduling:** `Scheduler` watches `Pod(nodeName=="")`, runs **`Filter -> Score -> Bind`**, and atomically sets `pod.spec.nodeName = "node-42"` via `API Server` CAS.
5. **Execution:** `Kubelet` on `node-42` watches pods filtered by `spec.nodeName=node-42`, pulls container image via **CRI**, sets up network namespace via **CNI**, runs probes, and updates `pod.status.phase = Running`.

---

## 5. Deep Dive #1: Control Plane Architecture & Level-Triggered Reconciliation (17–24 min)

### 5.1 Edge-Triggered vs. Level-Triggered Control Loops
- **Why Edge-Triggered ("React to event X") Fails:** If a controller crashes mid-handling `PodDeleted`, or a network drop loses an event, the system drifts permanently from desired state unless special recovery code handles every transition.
- **Level-Triggered ("Observe Current State vs. Desired State"):**
  - Every reconcile call ignores *how* the event happened and simply computes:
    $$\Delta = \text{DesiredState}(\text{spec}) - \text{ActualState}(\text{cache})$$
  - Even if 50 events are coalesced into 1 key in the workqueue, or the controller restarts cold, the next `reconcile(key)` converges idempotently to the exact desired state!

### 5.2 SharedIndexInformer & Rate-Limiting WorkQueue
```mermaid
flowchart LR
    API["API Server\n(List + Watch)"] -->|"1. Stream Deltas"| Reflector["Reflector"]
    Reflector -->|"2. Enqueue Delta"| FIFO["DeltaFIFO"]
    FIFO -->|"3. Pop & Update"| Indexer["Local Thread-Safe\nIndexer Cache (RAM)"]
    FIFO -->|"4. Notify Key\n(ns/name)"| WQ["Rate-Limiting\nWorkQueue (Deduped)"]
    WQ -->|"5. Pop Key"| Worker["Controller Worker\nreconcile(ns/name)"]
    Worker -->|"Read Current State\n(0 Network Calls!)"| Indexer
    Worker -->|"Apply Diff (CAS)"| API
```
- **Why Informers Scale:** Multiple controllers share one **`SharedIndexInformer`** per resource type, reading from a local indexed RAM cache with **zero extra API calls** during reconciliation.
- **WorkQueue Deduplication + Backoff:** If a `Deployment` changes 10 times in 50 ms, `WorkQueue` collapses it into **1 entry** (`prod/checkout-api`), and retries transient errors (`409 Conflict` / API timeout) with **exponential backoff**.

### 5.3 Optimistic Concurrency (`resourceVersion` CAS)
- Every `etcd` key tracks a cluster-wide monotonic `mod_revision` (`resourceVersion`).
- When a controller reads `ReplicaSet(rv=100)` and sends `PUT` with `rv=100`, `etcd` atomically rejects the write (`409 Conflict`) if another writer bumped it to `rv=101`. The controller simply re-queues the key, reads fresh state (`rv=101`), and recomputes the diff—**zero distributed locks!**

---

## 6. Deep Dive #2: Two-Phase Scheduling Pipeline (24–31 min)

### 6.1 Scheduling Queue
- **`activeQ`:** Newly arrived `Pending` pods ready to schedule (ordered by `PriorityClass` descending).
- **`backoffQ`:** Pods that failed scheduling previously, waiting out exponential backoff (`1s -> 2s -> ... -> 10s`).
- **`unschedulablePods`:** Pods blocked by cluster capacity; moved back to `activeQ` *only* when a cluster change event occurs (new node added, pod deleted, node resources freed)—avoiding wasted CPU spinning!

### 6.2 Phase 1: Filtering (Hard Predicates)
Eliminate all nodes that cannot run the pod:
1. **`NodeResourcesFit`:** Check `node.allocatable - sum(assigned_pod_requests) >= pod.requests` (CPU millicores, RAM MiB, ephemeral storage).
2. **`TaintToleration`:** Reject nodes with `NoSchedule` taints (e.g., `gpu=true:NoSchedule`, `node.kubernetes.io/unschedulable:NoSchedule`) unless the pod declares a matching `Toleration`.
3. **`NodeSelector` / `NodeAffinity`:** Match required node labels (`disktype=nvme`, `topology.kubernetes.io/zone in [us-east-1a, 1b]`).
4. **`PodTopologySpread` (Hard constraints):** Enforce `whenUnsatisfiable: DoNotSchedule` max skew across failure domains.

*Scale Optimization (`percentageOfNodesToScore`):* On a 5,000-node cluster, stop filtering once ~500 feasible nodes (10%) are found (rotating the starting cursor each pod so all nodes get examined fairly!).

### 6.3 Phase 2: Scoring (Soft Priorities, `0–100`)
Rank feasible nodes by weighted sum of scoring plugins:
- **`LeastAllocated` (Spread / Balanced):** Favors nodes with the most remaining free CPU & RAM (`score = ((free_cpu/cap_cpu) + (free_mem/cap_mem)) * 50`)—best for avoiding noisy neighbors and keeping headroom for bursts.
- **`MostAllocated` (Bin-Packing):** Favors fuller nodes (`100 - LeastAllocated`)—maximizes cluster utilization and allows Cluster Autoscaler to scale down empty VMs to save cloud cost!
- **`TopologySpread` / `InterPodAffinity`:** Penalizes zones/nodes already holding replicas of the same `Deployment` so an AZ outage never takes down all replicas.

### 6.4 Phase 3: Optimistic Binding & Priority Preemption
- **Optimistic `Assume` + Async `Bind`:** Writing `Bind` to `etcd` takes `~5–10 ms`. Rather than stalling the scheduler waiting on `etcd`, the scheduler **optimistically reserves** resources in its local `SchedulerCache` (`AssumePod`), immediately schedules the next pod, and runs the `Bind` API call asynchronously (rolling back `AssumeCache` if `Bind` fails).
- **Preemption (When Zero Nodes Pass Filter):**
  - If a high-priority pod (`priority=1000`, e.g., payment service) finds no feasible node, the scheduler simulates evicting lower-priority pods (`priority < 1000`) on candidate nodes, respecting `PodDisruptionBudget` (`PDB`) if possible.
  - It deletes the chosen victim pods, sets `pod.status.nominatedNodeName = target_node` (reserving the future slot from lower-priority pods), and retries once victims terminate!

---

## 7. Deep Dive #3: Node Agent Lifecycle, Health & Rolling Updates (31–36 min)

### 7.1 Pod State Machine & Probes
- **Phases:** `Pending` (waiting for schedule/image pull) $\rightarrow$ `Running` (at least one container running) $\rightarrow$ `Succeeded` / `Failed` / `Unknown` (node lost contact).
- **Three Probes (Executed locally by Kubelet):**
  1. **`StartupProbe`:** Disables liveness/readiness until slow-booting JVM/ML apps finish initializing.
  2. **`LivenessProbe`:** Detects deadlocked apps $\rightarrow$ Kubelet kills and restarts container locally (exponential `CrashLoopBackOff`: `10s -> 20s -> ... -> 5m`).
  3. **`ReadinessProbe`:** Controls traffic! When failing, API Server/Endpoints controller removes Pod IP from **Service Endpoints** (no traffic routed), **without** restarting the pod.

### 7.2 Deployment Rolling Updates (`maxSurge` & `maxUnavailable`)
To upgrade `v1` (`10` replicas) to `v2` safely without downtime:
- **`maxSurge` (e.g., `2`):** Max total pods (`v1 + v2`) allowed *above* desired `replicas` (`<= 12`).
- **`maxUnavailable` (e.g., `1`):** Max unavailable pods below desired `replicas` (`ready >= 9`).
- **Mechanism:** `DeploymentController` owns multiple `ReplicaSet`s (one per revision template hash). It creates `RS_v2`, scales `RS_v2` up within `maxSurge`, waits for new pods to pass `ReadinessProbe` (`minReadySeconds`), and scales `RS_v1` down within `maxUnavailable`—preserving `RS_v1` at `0` replicas for instant `rollback`!

### 7.3 Node Heartbeats, Eviction & PodDisruptionBudgets (PDB)
- Kubelet renews its **`NodeLease`** every `10s`.
- **`NodeLifecycleController`:** If a node misses heartbeats for `node-monitor-grace-period` (`40s`), it marks `Ready=Unknown` and applies a `node.kubernetes.io/unreachable:NoExecute` taint. After `pod-eviction-timeout` (or `tolerationSeconds`, default `5m`), pods are evicted/deleted so `ReplicaSetController` recreates them on healthy nodes.
- **`PodDisruptionBudget` (PDB):** Protects voluntary disruptions (node drains/upgrades) by guaranteeing e.g. `minAvailable: 80%` or `maxUnavailable: 1`. (Note: involuntary crashes on dead nodes bypass PDB so stuck pods can still be rescheduled!).

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class WatchableStateStore {
        -int resourceVersion
        -Map~String, ResourceObject~ objects
        -List~WatchEvent~ history
        +create(obj) ResourceObject
        +put(obj, expectedRv) ResourceObject
        +delete(key, expectedRv) void
        +list(kind) Tuple~List, int~
        +watch(kind, sinceRv) List~WatchEvent~
    }
    class TwoPhaseScheduler {
        -WatchableStateStore store
        -List~FilterPlugin~ filters
        -List~ScorePlugin~ scorers
        +schedulePendingPods() List~Pod~
        -filterNodes(pod, nodes) List~Node~
        -scoreNodes(pod, nodes) Node
        -tryPreempt(pod, nodes) bool
    }
    class ReplicaSetController {
        -WatchableStateStore store
        +reconcile(rsKey) void
    }
    class DeploymentController {
        -WatchableStateStore store
        +reconcile(deployKey) void
        +rollback(deployKey, targetRevision) void
    }
    class NodeLifecycleController {
        -WatchableStateStore store
        +reconcileNodes(nowSec) void
    }

    TwoPhaseScheduler --> WatchableStateStore : Filter/Score/Bind CAS
    ReplicaSetController --> WatchableStateStore : Level-triggered sync
    DeploymentController --> WatchableStateStore : Manage ReplicaSets
    NodeLifecycleController --> WatchableStateStore : Lease check & evict
```

### Key LLD Patterns & Why They Impress Interviewers
1. **Optimistic CAS State Store (`WatchableStateStore`):** Every mutation bumps a global monotonic `resourceVersion` and enforces `expected_rv == current_rv` (`OptimisticLockError`), eliminating distributed locks across concurrent controllers and schedulers.
2. **Plugin / Strategy Pipeline in Scheduler (`FilterPlugin`, `ScorePlugin`):** Cleanly decouples hard constraints (`NodeResourcesFit`, `TaintToleration`, `NodeSelector`) from soft scoring (`BalancedScore`, `BinPackScore`, `TopologySpreadScore`), making custom scheduling policies trivial to compose.
3. **Pure Level-Triggered Controllers (`ReplicaSetController`, `DeploymentController`, `NodeLifecycleController`):** Each `reconcile()` computes `desired - actual` from store state without relying on edge event history, making every controller idempotent and crash-safe.

*(See runnable reference implementation in [container_orchestration_platform_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/container_orchestration_platform_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **`etcd` Compaction & Defragmentation:** Because `etcd` is MVCC, old revisions accumulate fast under `500` updates/sec. Configure auto-compaction (e.g., every 5 min) and scheduled rolling defragmentation so `etcd` doesn't hit its `8 GB` quota and freeze writes (`NOSPACE` alarm).
- **API Server Restart Thundering Herd:** When an API Server restarts, thousands of Kubelets reconnect simultaneously and call `List(Pods)`. Mitigate with **APF (API Priority & Fairness)** queues, **Protobuf** serialization (instead of JSON), and **Watch Bookmarks** (`rv` checkpoints so reconnects don't receive `410 Gone`).
- **Zombie Pods on Network Partition:** If a node loses connection to Control Plane, Control Plane marks it `NotReady` and reschedules pods elsewhere—but the partitioned Kubelet may still run the old pods! Fix with **Graceful Node Shutdown / Fencing** and removing partitioned pod IPs from Service Endpoints / Cloud Load Balancers immediately so split-brain pods receive zero traffic.

### Top 10 Rapid-Fire Interview Follow-ups
1. **Why is Kubernetes level-triggered instead of message-queue / event-driven?**
   - Missed events, controller restarts, or out-of-order deliveries are inevitable at 5,000-node scale. Level-triggered loops inspect current vs. desired state and converge idempotently on the next cycle without complex event-replay state machines.
2. **How does the API Server avoid overwhelming `etcd` with 10,000 Watch clients?**
   - Every API Server runs an in-memory **Watch Cache (Cacher)** storing a sliding window of recent `WatchEvent`s from `etcd`. `etcd` sends 1 stream per API Server; API Servers fan out to all Kubelets and controllers in RAM.
3. **What happens if two schedulers or controllers try to update the same Pod simultaneously?**
   - Optimistic concurrency (`resourceVersion` CAS): the first succeeds and bumps `rv`; the second gets `409 Conflict`, refreshes from its Informer cache, and either aborts (if already bound) or retries.
4. **How do you schedule 150,000 pods quickly without scoring all 5,000 nodes per pod?**
   - Use **`percentageOfNodesToScore`** (e.g., 10% on 5,000 nodes = 500 feasible nodes) with a rotating starting index across scheduling cycles, plus **Scheduler Cache** in-memory node resource summaries.
5. **Difference between `LivenessProbe` and `ReadinessProbe`?**
   - `ReadinessProbe` removes a busy/warming pod from Service load balancing without killing it; `LivenessProbe` restarts a deadlocked container. Never make `LivenessProbe` depend on downstream DBs or a DB blip will restart your entire fleet!
6. **How do `maxSurge` and `maxUnavailable` interact during a rolling update?**
   - With `replicas=10, maxSurge=2, maxUnavailable=1`: total pods (`v1 + v2`) never exceed `12`, and `ready` pods never drop below `9`. Setting `maxSurge=1, maxUnavailable=0` guarantees zero capacity loss during rollout.
7. **When does Preemption happen, and how do you avoid preemption thrashing?**
   - Preemption runs only when no node passes Phase 1 Filtering for a high-priority pod. Prevent thrashing by **nominating** the target node (`nominatedNodeName`) and disallowing preemption of equal-or-higher priority pods or pods violating a `PodDisruptionBudget` (unless unavoidable).
8. **Why does Kubelet renew a `Lease` object instead of updating `NodeStatus` every 10 seconds?**
   - `NodeStatus` payloads are 10–30 KB (addresses, capacity, condition arrays, cached image lists). Renewing a 500-byte `Lease` object cuts `etcd` write bandwidth and Raft disk IOPS by **30x–50x**.
9. **What happens to running containers if `etcd` or the API Server goes down for 10 minutes?**
   - Running containers on worker nodes keep running normally (Data Plane independence!). Only new deployments, autoscaling, and rescheduling of failed pods pause until the Control Plane recovers.
10. **How does `kube-proxy` / eBPF route traffic to 150K pods at scale?**
    - Legacy `iptables` degrades at `> 5,000` services due to $O(N)$ sequential rule traversal on every packet. Production clusters use **IPVS** ($O(1)$ hash table) or **eBPF (Cilium)** socket-level load balancing bypassing `netfilter` entirely.

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: we designed a 5,000-node, 150K-pod container orchestrator built around a **Raft-backed `etcd` store** fronted by stateless **API Servers** with an **in-memory Watch Cache** and **`resourceVersion` CAS**. Controllers (`Deployment`, `ReplicaSet`, `NodeLifecycle`) use **`SharedIndexInformer`s** and **level-triggered reconciliation** so missed events never cause permanent drift. The **Two-Phase Scheduler** filters nodes (`CPU/RAM`, `Taints/Tolerations`, `NodeSelector`), scores feasible candidates (`Balanced`/`BinPack` + `TopologySpread`), optimistically binds via `AssumeCache`, and supports **priority preemption**—while worker **Kubelets** renew lightweight `Lease` heartbeats, run `Liveness`/`Readiness` probes, and keep running workloads isolated from transient Control Plane outages."*
