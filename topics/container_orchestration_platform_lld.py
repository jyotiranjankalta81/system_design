"""Low-Level Design (LLD) reference implementation for a Container Orchestration Platform.

Covers the three core interview pillars:
1. Watchable Control-Plane Store (`WatchableStateStore`):
   - etcd-style versioned resource store with monotonic `resourceVersion` CAS (`OptimisticLockError`).
   - Ordered `List + Watch(since_rv)` delta event stream (`ADDED`, `MODIFIED`, `DELETED`).
2. Two-Phase Scheduler + Preemption (`TwoPhaseScheduler`):
   - Phase 1 Filtering predicates: `NodeResourcesFit`, `TaintToleration`, `NodeSelector`.
   - Phase 2 Scoring plugins: `BalancedScore` (LeastAllocated), `BinPackScore` (MostAllocated),
     and `TopologySpreadScore` across failure-domain zones.
   - Phase 3 Optimistic CAS Binding + Priority-based Preemption evicting lower-priority pods.
3. Level-Triggered Reconciliation & Lifecycle (`ReplicaSetController`, `DeploymentController`, `NodeLifecycleController`):
   - Scale-up / scale-down convergence.
   - `maxSurge` / `maxUnavailable` rolling updates + revision rollback.
   - Node heartbeat `Lease` expiration -> `NotReady` tainting -> pod eviction & rescheduling.
"""

from __future__ import annotations

import copy
import threading
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Declarative Resource Models & Watchable State Store (etcd Simulation)
# ---------------------------------------------------------------------------


class OptimisticLockError(Exception):
    """Raised on `resourceVersion` CAS mismatch (HTTP 409 Conflict)."""


class EventType(Enum):
    ADDED = "ADDED"
    MODIFIED = "MODIFIED"
    DELETED = "DELETED"


class PodPhase(Enum):
    PENDING = "Pending"
    RUNNING = "Running"
    FAILED = "Failed"


@dataclass
class Node:
    name: str
    cpu_capacity: int       # millicores
    mem_capacity: int       # MiB
    zone: str = "us-east-1a"
    labels: Dict[str, str] = field(default_factory=dict)
    taints: Dict[str, str] = field(default_factory=dict)  # key -> effect ("NoSchedule" | "NoExecute")
    ready: bool = True
    last_heartbeat_sec: float = 0.0
    resource_version: int = 0


@dataclass
class Pod:
    name: str
    namespace: str = "default"
    image: str = "app:v1"
    cpu_request: int = 100
    mem_request: int = 128
    priority: int = 0
    node_selector: Dict[str, str] = field(default_factory=dict)
    tolerations: Set[str] = field(default_factory=set)
    labels: Dict[str, str] = field(default_factory=dict)
    owner_uid: str = ""
    node_name: Optional[str] = None
    phase: PodPhase = PodPhase.PENDING
    ready: bool = False
    nominated_node: Optional[str] = None
    resource_version: int = 0

    @property
    def key(self) -> str:
        return f"{self.namespace}/{self.name}"


@dataclass
class ReplicaSet:
    name: str
    namespace: str = "default"
    uid: str = ""
    replicas: int = 0
    image: str = "app:v1"
    cpu_request: int = 100
    mem_request: int = 128
    priority: int = 0
    labels: Dict[str, str] = field(default_factory=dict)
    owner_deploy: str = ""
    revision: int = 1
    resource_version: int = 0

    @property
    def key(self) -> str:
        return f"{self.namespace}/{self.name}"


@dataclass
class Deployment:
    name: str
    namespace: str = "default"
    replicas: int = 1
    image: str = "app:v1"
    cpu_request: int = 100
    mem_request: int = 128
    priority: int = 0
    max_surge: int = 1
    max_unavailable: int = 0
    labels: Dict[str, str] = field(default_factory=dict)
    revision: int = 1
    revision_history: Dict[int, str] = field(default_factory=dict)  # revision -> image
    resource_version: int = 0

    @property
    def key(self) -> str:
        return f"{self.namespace}/{self.name}"


@dataclass(frozen=True)
class WatchEvent:
    event_type: EventType
    kind: str
    key: str
    resource_version: int
    obj: object


class WatchableStateStore:
    """In-memory etcd-style store with monotonic `resourceVersion` CAS and watch streams."""

    def __init__(self) -> None:
        self._rv = 0
        self._data: Dict[str, Dict[str, object]] = {
            "Node": {},
            "Pod": {},
            "ReplicaSet": {},
            "Deployment": {},
        }
        self._events: List[WatchEvent] = []
        self._lock = threading.Lock()

    def _kind_of(self, obj: object) -> str:
        return type(obj).__name__

    def _key_of(self, obj: object) -> str:
        if isinstance(obj, Node):
            return obj.name
        return obj.key  # type: ignore[attr-defined]

    def create(self, obj: object) -> object:
        kind = self._kind_of(obj)
        key = self._key_of(obj)
        with self._lock:
            if key in self._data[kind]:
                raise OptimisticLockError(f"{kind} {key} already exists")
            self._rv += 1
            cloned = copy.deepcopy(obj)
            cloned.resource_version = self._rv  # type: ignore[attr-defined]
            self._data[kind][key] = cloned
            self._events.append(WatchEvent(EventType.ADDED, kind, key, self._rv, copy.deepcopy(cloned)))
            return copy.deepcopy(cloned)

    def put(self, obj: object, expected_rv: Optional[int] = None) -> object:
        kind = self._kind_of(obj)
        key = self._key_of(obj)
        with self._lock:
            existing = self._data[kind].get(key)
            if existing is None:
                raise KeyError(f"{kind} {key} not found")
            current_rv = existing.resource_version  # type: ignore[attr-defined]
            check_rv = expected_rv if expected_rv is not None else obj.resource_version  # type: ignore[attr-defined]
            if check_rv != current_rv:
                raise OptimisticLockError(
                    f"CAS conflict on {kind}/{key}: expected rv={check_rv}, current rv={current_rv}"
                )
            self._rv += 1
            cloned = copy.deepcopy(obj)
            cloned.resource_version = self._rv  # type: ignore[attr-defined]
            self._data[kind][key] = cloned
            self._events.append(WatchEvent(EventType.MODIFIED, kind, key, self._rv, copy.deepcopy(cloned)))
            return copy.deepcopy(cloned)

    def delete(self, kind: str, key: str, expected_rv: Optional[int] = None) -> None:
        with self._lock:
            existing = self._data[kind].get(key)
            if existing is None:
                return
            if expected_rv is not None and existing.resource_version != expected_rv:  # type: ignore[attr-defined]
                raise OptimisticLockError(f"Delete CAS conflict on {kind}/{key}")
            del self._data[kind][key]
            self._rv += 1
            self._events.append(WatchEvent(EventType.DELETED, kind, key, self._rv, copy.deepcopy(existing)))

    def get(self, kind: str, key: str) -> Optional[object]:
        with self._lock:
            val = self._data[kind].get(key)
            return copy.deepcopy(val) if val is not None else None

    def list(self, kind: str) -> Tuple[List[object], int]:
        with self._lock:
            return [copy.deepcopy(v) for v in self._data[kind].values()], self._rv

    def watch(self, kind: str, since_rv: int) -> List[WatchEvent]:
        with self._lock:
            return [e for e in self._events if e.kind == kind and e.resource_version > since_rv]


# ---------------------------------------------------------------------------
# 2. Two-Phase Scheduler (Filter -> Score -> Bind + Priority Preemption)
# ---------------------------------------------------------------------------


class ScoringMode(Enum):
    BALANCED = "BALANCED"   # LeastAllocated: spread across nodes
    BIN_PACK = "BIN_PACK"   # MostAllocated: pack tightly to save nodes


class TwoPhaseScheduler:
    """Schedules Pending pods via Filter predicates, Weighted Scoring, and Preemption."""

    def __init__(
        self,
        store: WatchableStateStore,
        scoring_mode: ScoringMode = ScoringMode.BALANCED,
        topology_spread_weight: float = 0.4,
    ) -> None:
        self.store = store
        self.scoring_mode = scoring_mode
        self.topology_spread_weight = topology_spread_weight

    def _node_allocated(self, node_name: str, pods: List[Pod]) -> Tuple[int, int]:
        cpu_used = 0
        mem_used = 0
        for p in pods:
            if p.node_name == node_name and p.phase != PodPhase.FAILED:
                cpu_used += p.cpu_request
                mem_used += p.mem_request
        return cpu_used, mem_used

    # --- Phase 1: Filtering (Predicates) ---
    def _fits_node(self, pod: Pod, node: Node, pods_on_cluster: List[Pod]) -> bool:
        if not node.ready:
            return False
        # Taints / Tolerations
        for taint_key, effect in node.taints.items():
            if effect in ("NoSchedule", "NoExecute") and taint_key not in pod.tolerations:
                return False
        # NodeSelector
        for k, v in pod.node_selector.items():
            if node.labels.get(k) != v:
                return False
        # NodeResourcesFit
        cpu_used, mem_used = self._node_allocated(node.name, pods_on_cluster)
        if cpu_used + pod.cpu_request > node.cpu_capacity:
            return False
        if mem_used + pod.mem_request > node.mem_capacity:
            return False
        return True

    # --- Phase 2: Scoring (0..100) ---
    def _score_node(self, pod: Pod, node: Node, all_nodes: List[Node], pods_on_cluster: List[Pod]) -> float:
        cpu_used, mem_used = self._node_allocated(node.name, pods_on_cluster)
        cpu_frac = (cpu_used + pod.cpu_request) / max(1, node.cpu_capacity)
        mem_frac = (mem_used + pod.mem_request) / max(1, node.mem_capacity)

        if self.scoring_mode == ScoringMode.BALANCED:
            resource_score = ((1.0 - cpu_frac) + (1.0 - mem_frac)) * 50.0
        else:
            resource_score = (cpu_frac + mem_frac) * 50.0

        # Topology spread across zones for pods sharing same owner_uid
        node_zone_map = {n.name: n.zone for n in all_nodes}
        zone_counts: Dict[str, int] = {n.zone: 0 for n in all_nodes}
        for p in pods_on_cluster:
            if p.owner_uid and p.owner_uid == pod.owner_uid and p.node_name in node_zone_map:
                z = node_zone_map[p.node_name]
                zone_counts[z] = zone_counts.get(z, 0) + 1
        max_count = max(zone_counts.values()) if zone_counts else 0
        current_zone_count = zone_counts.get(node.zone, 0)
        if max_count == 0:
            spread_score = 100.0
        else:
            spread_score = max(0.0, 100.0 * (1.0 - (current_zone_count / (max_count + 1))))

        w = self.topology_spread_weight
        return (1.0 - w) * resource_score + w * spread_score

    # --- Phase 3: Preemption ---
    def _try_preempt(self, pod: Pod, nodes: List[Node], pods: List[Pod]) -> Optional[Node]:
        best_node: Optional[Node] = None
        best_victims: List[Pod] = []

        for node in sorted(nodes, key=lambda n: n.name):
            if not node.ready:
                continue
            # Taints & NodeSelector still apply strictly
            if any(eff in ("NoSchedule", "NoExecute") and k not in pod.tolerations for k, eff in node.taints.items()):
                continue
            if any(node.labels.get(k) != v for k, v in pod.node_selector.items()):
                continue

            evictable = sorted(
                [p for p in pods if p.node_name == node.name and p.priority < pod.priority],
                key=lambda p: (p.priority, p.cpu_request),
            )
            cpu_used, mem_used = self._node_allocated(node.name, pods)
            freed_cpu = 0
            freed_mem = 0
            victims: List[Pod] = []
            for v in evictable:
                victims.append(v)
                freed_cpu += v.cpu_request
                freed_mem += v.mem_request
                if (cpu_used - freed_cpu + pod.cpu_request <= node.cpu_capacity) and (
                    mem_used - freed_mem + pod.mem_request <= node.mem_capacity
                ):
                    break
            else:
                continue  # Evicting all lower-priority pods still insufficient

            if best_node is None or len(victims) < len(best_victims):
                best_node = node
                best_victims = victims

        if best_node is None:
            return None

        for victim in best_victims:
            self.store.delete("Pod", victim.key, expected_rv=victim.resource_version)
        return best_node

    def schedule_once(self) -> List[Pod]:
        """Schedule all Pending pods ordered by priority descending."""
        raw_pods, _ = self.store.list("Pod")
        raw_nodes, _ = self.store.list("Node")
        pods: List[Pod] = raw_pods  # type: ignore[assignment]
        nodes: List[Node] = raw_nodes  # type: ignore[assignment]

        pending = sorted(
            [p for p in pods if p.node_name is None and p.phase == PodPhase.PENDING],
            key=lambda p: (-p.priority, p.name),
        )
        bound_pods: List[Pod] = []

        for pod in pending:
            # Refresh current pod list so bindings from earlier iterations are accounted for
            latest_pods, _ = self.store.list("Pod")
            cluster_pods: List[Pod] = latest_pods  # type: ignore[assignment]

            feasible = [n for n in nodes if self._fits_node(pod, n, cluster_pods)]
            chosen: Optional[Node] = None
            if feasible:
                chosen = max(
                    feasible,
                    key=lambda n: (self._score_node(pod, n, nodes, cluster_pods), n.name),
                )
            else:
                chosen = self._try_preempt(pod, nodes, cluster_pods)

            if chosen is not None:
                fresh = self.store.get("Pod", pod.key)
                if isinstance(fresh, Pod) and fresh.node_name is None:
                    fresh.node_name = chosen.name
                    fresh.phase = PodPhase.RUNNING
                    fresh.ready = True
                    updated = self.store.put(fresh, expected_rv=fresh.resource_version)
                    bound_pods.append(updated)  # type: ignore[arg-type]

        return bound_pods


# ---------------------------------------------------------------------------
# 3. Level-Triggered Controllers (ReplicaSet, Deployment, NodeLifecycle)
# ---------------------------------------------------------------------------


class ReplicaSetController:
    """Drives actual active Pod count to match `ReplicaSet.replicas`."""

    def __init__(self, store: WatchableStateStore) -> None:
        self.store = store
        self._pod_seq = 0

    def reconcile_all(self) -> None:
        rs_list, _ = self.store.list("ReplicaSet")
        for obj in rs_list:
            rs: ReplicaSet = obj  # type: ignore[assignment]
            self.reconcile(rs.key)

    def reconcile(self, rs_key: str) -> None:
        obj = self.store.get("ReplicaSet", rs_key)
        if not isinstance(obj, ReplicaSet):
            return
        rs = obj
        all_pods, _ = self.store.list("Pod")
        owned = [p for p in all_pods if isinstance(p, Pod) and p.owner_uid == rs.uid and p.phase != PodPhase.FAILED]
        diff = rs.replicas - len(owned)
        if diff > 0:
            for _ in range(diff):
                self._pod_seq += 1
                pod = Pod(
                    name=f"{rs.name}-{self._pod_seq}",
                    namespace=rs.namespace,
                    image=rs.image,
                    cpu_request=rs.cpu_request,
                    mem_request=rs.mem_request,
                    priority=rs.priority,
                    labels=dict(rs.labels),
                    owner_uid=rs.uid,
                )
                self.store.create(pod)
        elif diff < 0:
            # Prefer deleting Pending/unready pods first, then newest pods
            to_delete = sorted(owned, key=lambda p: (p.ready, p.resource_version))[: abs(diff)]
            for p in to_delete:
                self.store.delete("Pod", p.key, expected_rv=p.resource_version)


class DeploymentController:
    """Manages ReplicaSets across revisions enforcing `maxSurge` and `maxUnavailable` rolling updates."""

    def __init__(self, store: WatchableStateStore) -> None:
        self.store = store

    def _rs_for_deploy(self, deploy: Deployment) -> List[ReplicaSet]:
        all_rs, _ = self.store.list("ReplicaSet")
        return sorted(
            [r for r in all_rs if isinstance(r, ReplicaSet) and r.owner_deploy == deploy.key],
            key=lambda r: r.revision,
        )

    def _ready_pods_for_rs(self, rs: ReplicaSet) -> int:
        pods, _ = self.store.list("Pod")
        return sum(
            1 for p in pods
            if isinstance(p, Pod) and p.owner_uid == rs.uid and p.phase == PodPhase.RUNNING and p.ready
        )

    def reconcile(self, deploy_key: str) -> None:
        obj = self.store.get("Deployment", deploy_key)
        if not isinstance(obj, Deployment):
            return
        deploy = obj
        if deploy.revision not in deploy.revision_history:
            deploy.revision_history[deploy.revision] = deploy.image
            deploy = self.store.put(deploy, expected_rv=deploy.resource_version)  # type: ignore[assignment]

        rss = self._rs_for_deploy(deploy)
        target_rs = next((r for r in rss if r.image == deploy.image and r.revision == deploy.revision), None)
        if target_rs is None:
            rs_name = f"{deploy.name}-r{deploy.revision}"
            new_rs = ReplicaSet(
                name=rs_name,
                namespace=deploy.namespace,
                uid=f"rs-{deploy.key}-r{deploy.revision}",
                replicas=0,
                image=deploy.image,
                cpu_request=deploy.cpu_request,
                mem_request=deploy.mem_request,
                priority=deploy.priority,
                labels=dict(deploy.labels),
                owner_deploy=deploy.key,
                revision=deploy.revision,
            )
            target_rs = self.store.create(new_rs)  # type: ignore[assignment]
            rss.append(target_rs)

        old_rss = [r for r in rss if r.uid != target_rs.uid]
        if not old_rss:
            if target_rs.replicas != deploy.replicas:
                target_rs.replicas = deploy.replicas
                self.store.put(target_rs, expected_rv=target_rs.resource_version)
            return

        # Rolling Update step respecting maxSurge & maxUnavailable
        max_total = deploy.replicas + deploy.max_surge
        min_available = max(0, deploy.replicas - deploy.max_unavailable)

        total_desired = sum(r.replicas for r in rss)
        # 1. Scale up new RS within maxSurge budget
        if target_rs.replicas < deploy.replicas and total_desired < max_total:
            room = min(deploy.replicas - target_rs.replicas, max_total - total_desired)
            if room > 0:
                target_rs.replicas += room
                target_rs = self.store.put(target_rs, expected_rv=target_rs.resource_version)  # type: ignore[assignment]
                total_desired += room

        # 2. Scale down old RS while preserving min_available ready pods
        total_ready = sum(self._ready_pods_for_rs(r) for r in rss)
        for old_rs in old_rss:
            if old_rs.replicas == 0:
                continue
            can_drop = max(0, total_ready - min_available)
            # If maxUnavailable allows scaling down even before new pods are ready
            if target_rs.replicas == deploy.replicas and self._ready_pods_for_rs(target_rs) == deploy.replicas:
                drop = old_rs.replicas
            else:
                drop = min(old_rs.replicas, can_drop)
            if drop > 0:
                old_rs.replicas -= drop
                self.store.put(old_rs, expected_rv=old_rs.resource_version)
                total_ready -= drop

    def update_image(self, deploy_key: str, new_image: str) -> Deployment:
        obj = self.store.get("Deployment", deploy_key)
        assert isinstance(obj, Deployment)
        obj.revision += 1
        obj.image = new_image
        obj.revision_history[obj.revision] = new_image
        return self.store.put(obj, expected_rv=obj.resource_version)  # type: ignore[return-value]

    def rollback(self, deploy_key: str, target_revision: Optional[int] = None) -> Deployment:
        obj = self.store.get("Deployment", deploy_key)
        assert isinstance(obj, Deployment)
        rev = target_revision if target_revision is not None else max(1, obj.revision - 1)
        if rev not in obj.revision_history:
            raise ValueError(f"Revision {rev} not found")
        obj.revision += 1
        obj.image = obj.revision_history[rev]
        obj.revision_history[obj.revision] = obj.image
        return self.store.put(obj, expected_rv=obj.resource_version)  # type: ignore[return-value]


class NodeLifecycleController:
    """Monitors node Lease heartbeats, marks stale nodes NotReady, and evicts pods."""

    def __init__(self, store: WatchableStateStore, grace_period_sec: float = 40.0) -> None:
        self.store = store
        self.grace_period_sec = grace_period_sec

    def reconcile(self, now_sec: float) -> List[str]:
        evicted_keys: List[str] = []
        nodes, _ = self.store.list("Node")
        pods, _ = self.store.list("Pod")
        for obj in nodes:
            node: Node = obj  # type: ignore[assignment]
            if now_sec - node.last_heartbeat_sec > self.grace_period_sec:
                if node.ready:
                    node.ready = False
                    node.taints["node.kubernetes.io/unreachable"] = "NoExecute"
                    self.store.put(node, expected_rv=node.resource_version)
                # Evict pods scheduled onto the dead node so ReplicaSet recreates them
                for p in pods:
                    if isinstance(p, Pod) and p.node_name == node.name:
                        self.store.delete("Pod", p.key, expected_rv=p.resource_version)
                        evicted_keys.append(p.key)
        return evicted_keys


# ---------------------------------------------------------------------------
# 4. Verification & Comprehensive Test Suite
# ---------------------------------------------------------------------------


def run_tests() -> None:
    # --- Test 1: WatchableStateStore CAS Conflict Detection & Watch Stream ---
    store = WatchableStateStore()
    n1 = store.create(Node("node-1", cpu_capacity=4000, mem_capacity=8192, zone="az-a", labels={"disk": "nvme"}))
    assert isinstance(n1, Node)
    rv0 = n1.resource_version

    # Concurrent stale CAS update must fail with OptimisticLockError
    stale_copy = copy.deepcopy(n1)
    n1.last_heartbeat_sec = 10.0
    n1_updated = store.put(n1, expected_rv=rv0)
    assert isinstance(n1_updated, Node) and n1_updated.resource_version > rv0

    cas_failed = False
    try:
        store.put(stale_copy, expected_rv=rv0)
    except OptimisticLockError:
        cas_failed = True
    assert cas_failed is True

    # Watch stream from rv0 delivers only delta events after rv0
    events = store.watch("Node", since_rv=rv0)
    assert len(events) == 1 and events[0].event_type == EventType.MODIFIED

    # --- Test 2: TwoPhaseScheduler Filtering, Scoring (Balanced vs BinPack vs Spread) & Preemption ---
    store.create(Node("node-2", cpu_capacity=4000, mem_capacity=8192, zone="az-b", labels={"disk": "hdd"}))
    store.create(Node("node-3", cpu_capacity=4000, mem_capacity=8192, zone="az-c", taints={"gpu": "NoSchedule"}))

    # Pod requiring disk=nvme must land on node-1; pod without gpu toleration skips node-3
    p_nvme = store.create(Pod("nvme-job", cpu_request=2000, mem_request=1024, node_selector={"disk": "nvme"}))
    assert isinstance(p_nvme, Pod)
    sched_bal = TwoPhaseScheduler(store, scoring_mode=ScoringMode.BALANCED)
    bound = sched_bal.schedule_once()
    assert len(bound) == 1 and bound[0].node_name == "node-1"

    # Low-priority pod without toleration -> cannot go to node-3; node-2 is emptier than node-1 -> goes to node-2
    store.create(Pod("low-pri", cpu_request=3000, mem_request=4096, priority=10))
    bound2 = sched_bal.schedule_once()
    assert bound2[0].node_name == "node-2"

    # High-priority pod (priority=1000) needs 3000m CPU on non-GPU nodes (node-1 has 2000m free, node-2 has 1000m free)
    # -> Preempts `low-pri` on node-2 and schedules `critical-pay`!
    store.create(Pod("critical-pay", cpu_request=3000, mem_request=2048, priority=1000))
    bound3 = sched_bal.schedule_once()
    assert len(bound3) == 1 and bound3[0].node_name == "node-2"
    assert store.get("Pod", "default/low-pri") is None  # Preempted!

    # Test BinPack scoring mode on fresh 2-node cluster
    pack_store = WatchableStateStore()
    pack_store.create(Node("nA", cpu_capacity=4000, mem_capacity=8192, zone="az-a"))
    pack_store.create(Node("nB", cpu_capacity=4000, mem_capacity=8192, zone="az-a"))
    pack_store.create(Pod("p1", cpu_request=1000, mem_request=1024))
    sched_pack = TwoPhaseScheduler(pack_store, scoring_mode=ScoringMode.BIN_PACK, topology_spread_weight=0.0)
    assert sched_pack.schedule_once()[0].node_name == "nA"
    pack_store.create(Pod("p2", cpu_request=1000, mem_request=1024))
    assert sched_pack.schedule_once()[0].node_name == "nA"  # Packed onto nA!

    # --- Test 3: Level-Triggered ReplicaSet, Deployment Rolling Update + Rollback & Node Eviction ---
    cstore = WatchableStateStore()
    for i, z in enumerate(["az-a", "az-b", "az-c"], start=1):
        cstore.create(Node(f"worker-{i}", cpu_capacity=4000, mem_capacity=8192, zone=z, last_heartbeat_sec=100.0))

    dep_ctrl = DeploymentController(cstore)
    rs_ctrl = ReplicaSetController(cstore)
    sched = TwoPhaseScheduler(cstore, scoring_mode=ScoringMode.BALANCED)
    node_ctrl = NodeLifecycleController(cstore, grace_period_sec=40.0)

    cstore.create(Deployment(name="api", replicas=3, image="api:v1", cpu_request=500, mem_request=512, max_surge=1, max_unavailable=0))

    def converge(steps: int = 6) -> None:
        for _ in range(steps):
            dep_ctrl.reconcile("default/api")
            rs_ctrl.reconcile_all()
            sched.schedule_once()

    converge()
    pods_v1, _ = cstore.list("Pod")
    assert len(pods_v1) == 3
    assert all(isinstance(p, Pod) and p.image == "api:v1" and p.phase == PodPhase.RUNNING for p in pods_v1)
    # Zone spread across 3 AZs: 1 pod per worker!
    assert len({p.node_name for p in pods_v1 if isinstance(p, Pod)}) == 3

    # Rolling update to api:v2 with maxSurge=1, maxUnavailable=0 -> never drops below 3 ready pods!
    dep_ctrl.update_image("default/api", "api:v2")
    dep_ctrl.reconcile("default/api")
    rs_ctrl.reconcile_all()
    mid_pods, _ = cstore.list("Pod")
    assert len(mid_pods) <= 4  # replicas(3) + maxSurge(1)
    converge(8)
    pods_v2, _ = cstore.list("Pod")
    assert len(pods_v2) == 3
    assert all(isinstance(p, Pod) and p.image == "api:v2" and p.ready for p in pods_v2)

    # Rollback to revision 1 (api:v1)
    dep_ctrl.rollback("default/api", target_revision=1)
    converge(8)
    pods_rb, _ = cstore.list("Pod")
    assert len(pods_rb) == 3
    assert all(isinstance(p, Pod) and p.image == "api:v1" for p in pods_rb)

    # Simulate worker-1 heartbeat timeout (at t=150s -> 150-100 > 40s) -> evicted & rescheduled onto worker-2/3
    evicted = node_ctrl.reconcile(now_sec=150.0)
    assert len(evicted) == 1
    converge(4)
    pods_after_fail, _ = cstore.list("Pod")
    assert len(pods_after_fail) == 3
    assert all(isinstance(p, Pod) and p.node_name in ("worker-2", "worker-3") and p.phase == PodPhase.RUNNING for p in pods_after_fail)

    print(
        "All Container Orchestration Platform LLD tests passed "
        "(CAS/Watch Store, Filter/Score/Preemption Scheduler, Rolling Update/Rollback, Failed-Node Eviction & Rescheduling)."
    )


if __name__ == "__main__":
    run_tests()
