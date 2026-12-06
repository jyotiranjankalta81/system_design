"""Low-Level Design (LLD) reference implementation for a Distributed Service Discovery System.

Demonstrates:
- Core Registry (`ServiceRegistry`) with Registration, Heartbeat/Lease renewal,
  Graceful `DRAINING` & Deregistration, and `incarnation` fencing against reordered RPCs.
- O(log N) Lazy-Deletion `ExpirationHeap` for lease reaping using a Monotonic Clock.
- `SelfPreservationGuard` (Eureka-style) sliding-window renewal rate monitor that
  halts automatic evictions during mass network partitions while still honoring explicit deregistrations.
- Revision-indexed `DeltaLog` ring buffer + `WatchManager` (long-poll / condition-based push)
  with automatic fallback to full snapshot when a slow watcher falls behind compaction.
- `ReplicatedRegistryCluster` demonstrating AP peer-to-peer async replication,
  conflict resolution via `(incarnation, lamport_ts)`, and anti-entropy repair.
- `DiscoveryClient` SDK with local cache, delta sync, fail-open empty-list/outage protection,
  zone-aware routing, Power-of-Two-Choices (P2C) load balancing, and passive outlier ejection.
"""

from __future__ import annotations

import heapq
import random
import threading
import time
import uuid
from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass, field, replace
from enum import Enum
from typing import Callable, Deque, Dict, Iterable, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Clock Abstraction (Monotonic Time Only)
# ---------------------------------------------------------------------------

class ClockSource(ABC):
    """Monotonic clock interface (immune to NTP wall-clock jumps)."""

    @abstractmethod
    def now_ms(self) -> int:
        raise NotImplementedError


class MonotonicClock(ClockSource):
    def now_ms(self) -> int:
        return time.monotonic_ns() // 1_000_000


class SimulatedMonotonicClock(ClockSource):
    """Deterministic clock for testing leases, self-preservation, and outlier backoff."""

    def __init__(self, initial_ms: int = 1_000_000) -> None:
        self._lock = threading.Lock()
        self._now_ms = initial_ms

    def now_ms(self) -> int:
        with self._lock:
            return self._now_ms

    def advance(self, delta_ms: int) -> int:
        if delta_ms < 0:
            raise ValueError("Monotonic clock cannot move backwards")
        with self._lock:
            self._now_ms += delta_ms
            return self._now_ms


# ---------------------------------------------------------------------------
# 2. Domain Models & Protocol DTOs
# ---------------------------------------------------------------------------

class InstanceStatus(Enum):
    STARTING = "STARTING"
    UP = "UP"
    DRAINING = "DRAINING"
    DOWN = "DOWN"


class DeltaEventType(Enum):
    ADDED = "ADDED"
    UPDATED = "UPDATED"
    REMOVED = "REMOVED"


@dataclass(frozen=True)
class ServiceInstance:
    """Immutable descriptor of a registered service endpoint."""

    service_name: str
    instance_id: str
    host: str
    port: int
    zone: str = "us-east-1a"
    status: InstanceStatus = InstanceStatus.UP
    metadata: Tuple[Tuple[str, str], ...] = ()
    weight: int = 1
    incarnation: int = 1
    revision: int = 0
    lamport_ts: int = 0

    @property
    def key(self) -> str:
        return f"{self.service_name}/{self.instance_id}"

    def metadata_dict(self) -> Dict[str, str]:
        return dict(self.metadata)


@dataclass
class Lease:
    """Server-side liveness lease tracked with monotonic deadlines."""

    lease_id: str
    service_name: str
    instance_id: str
    ttl_ms: int
    expires_at_mono_ms: int
    incarnation: int

    @property
    def key(self) -> str:
        return f"{self.service_name}/{self.instance_id}"


@dataclass(frozen=True)
class DeltaEvent:
    revision: int
    event_type: DeltaEventType
    service_name: str
    instance: ServiceInstance


@dataclass(frozen=True)
class RegisterResult:
    accepted: bool
    lease_id: str
    granted_ttl_ms: int
    heartbeat_interval_ms: int
    revision: int
    reason: str = "OK"


@dataclass(frozen=True)
class HeartbeatResult:
    renewed: bool
    expires_at_mono_ms: int
    server_revision: int
    self_preservation_active: bool
    reason: str = "OK"


@dataclass(frozen=True)
class DiscoverResult:
    service_name: str
    revision: int
    instances: List[ServiceInstance]
    self_preservation_active: bool


@dataclass(frozen=True)
class WatchResult:
    service_name: str
    from_revision: int
    to_revision: int
    is_full_snapshot: bool
    events: List[DeltaEvent]
    snapshot: List[ServiceInstance] = field(default_factory=list)


@dataclass(frozen=True)
class ReplicationMessage:
    """Async peer replication envelope (loop-free via origin_node_id)."""

    origin_node_id: str
    op_type: str  # "UPSERT" | "REMOVE"
    service_name: str
    instance_id: str
    instance: Optional[ServiceInstance]
    ttl_ms: int
    incarnation: int
    lamport_ts: int


# ---------------------------------------------------------------------------
# 3. Expiration Heap (O(log N) Lazy-Deletion Lease Reaper)
# ---------------------------------------------------------------------------

class ExpirationHeap:
    """Min-heap tracking (expires_at_mono_ms, instance_key, incarnation).

    Heartbeat renewals do NOT remove or push into the heap in O(N); instead,
    when the reaper pops an entry whose lease has a newer deadline, it re-pushes
    the updated deadline once. Heap size stays bounded to O(active leases).
    """

    def __init__(self) -> None:
        self._heap: List[Tuple[int, str, int]] = []

    def schedule(self, expires_at_mono_ms: int, key: str, incarnation: int) -> None:
        heapq.heappush(self._heap, (expires_at_mono_ms, key, incarnation))

    def pop_due(self, now_ms: int) -> List[Tuple[int, str, int]]:
        due: List[Tuple[int, str, int]] = []
        while self._heap and self._heap[0][0] <= now_ms:
            due.append(heapq.heappop(self._heap))
        return due

    def __len__(self) -> int:
        return len(self._heap)


# ---------------------------------------------------------------------------
# 4. Self-Preservation Guard (Eureka-Style Partition Circuit Breaker)
# ---------------------------------------------------------------------------

class SelfPreservationGuard:
    """Prevents catastrophic catalog wipeout during network partitions.

    Tracks actual heartbeat renewals over a sliding window (default 60s) and
    compares against expected renewals = active_count * (window / interval) * threshold.
    """

    def __init__(
        self,
        window_ms: int = 60_000,
        threshold_ratio: float = 0.85,
        min_instances_for_guard: int = 5,
    ) -> None:
        if not (0.0 < threshold_ratio <= 1.0):
            raise ValueError("threshold_ratio must be in (0, 1]")
        self._window_ms = window_ms
        self._threshold_ratio = threshold_ratio
        self._min_instances_for_guard = min_instances_for_guard
        self._renewals: Deque[int] = deque()

    def record_renewal(self, now_ms: int) -> None:
        self._renewals.append(now_ms)
        self._prune(now_ms)

    def _prune(self, now_ms: int) -> None:
        cutoff = now_ms - self._window_ms
        while self._renewals and self._renewals[0] < cutoff:
            self._renewals.popleft()

    def actual_renewals(self, now_ms: int) -> int:
        self._prune(now_ms)
        return len(self._renewals)

    def expected_min_renewals(self, active_count: int, heartbeat_interval_ms: int) -> float:
        if active_count <= 0 or heartbeat_interval_ms <= 0:
            return 0.0
        expected_per_instance = self._window_ms / float(heartbeat_interval_ms)
        return active_count * expected_per_instance * self._threshold_ratio

    def is_active(
        self,
        active_count: int,
        heartbeat_interval_ms: int,
        now_ms: int,
    ) -> bool:
        if active_count < self._min_instances_for_guard:
            return False
        self._prune(now_ms)
        expected_min = self.expected_min_renewals(active_count, heartbeat_interval_ms)
        return len(self._renewals) < expected_min


# ---------------------------------------------------------------------------
# 5. DeltaLog Ring Buffer & Long-Poll WatchManager
# ---------------------------------------------------------------------------

class DeltaLog:
    """Revision-indexed circular buffer for incremental Watch catch-up."""

    def __init__(self, max_events: int = 10_000) -> None:
        if max_events <= 0:
            raise ValueError("max_events must be >= 1")
        self._events: Deque[DeltaEvent] = deque(maxlen=max_events)
        self._revision: int = 0

    @property
    def current_revision(self) -> int:
        return self._revision

    @property
    def oldest_available_revision(self) -> int:
        if not self._events:
            return self._revision + 1
        return self._events[0].revision

    def append(
        self,
        event_type: DeltaEventType,
        instance: ServiceInstance,
    ) -> Tuple[int, DeltaEvent]:
        self._revision += 1
        versioned_instance = replace(instance, revision=self._revision)
        event = DeltaEvent(
            revision=self._revision,
            event_type=event_type,
            service_name=instance.service_name,
            instance=versioned_instance,
        )
        self._events.append(event)
        return self._revision, event

    def events_since(
        self,
        service_name: str,
        since_revision: int,
    ) -> Tuple[bool, int, List[DeltaEvent]]:
        """Return (needs_full_snapshot, current_revision, matching_events)."""
        if since_revision >= self._revision:
            return False, self._revision, []

        # If caller's cursor is older than the earliest retained event - 1, buffer wrapped.
        if not self._events or since_revision < (self._events[0].revision - 1):
            return True, self._revision, []

        matching = [
            ev
            for ev in self._events
            if ev.revision > since_revision and ev.service_name == service_name
        ]
        return False, self._revision, matching


class WatchManager:
    """Event-driven per-service long-poll notification dispatcher."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._conditions: Dict[str, threading.Condition] = {}

    def _get_condition(self, service_name: str) -> threading.Condition:
        with self._lock:
            cond = self._conditions.get(service_name)
            if cond is None:
                cond = threading.Condition()
                self._conditions[service_name] = cond
            return cond

    def notify(self, service_name: str) -> None:
        cond = self._get_condition(service_name)
        with cond:
            cond.notify_all()

    def wait_for_change(
        self,
        service_name: str,
        check_fn: Callable[[], Optional[WatchResult]],
        timeout_ms: int,
    ) -> Optional[WatchResult]:
        """Block up to timeout_ms until check_fn() returns a non-empty WatchResult."""
        cond = self._get_condition(service_name)
        deadline = time.monotonic() + (timeout_ms / 1000.0)
        with cond:
            while True:
                result = check_fn()
                if result is not None:
                    return result
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                cond.wait(timeout=remaining)


# ---------------------------------------------------------------------------
# 6. Core Service Registry
# ---------------------------------------------------------------------------

class RegistryUnavailableError(RuntimeError):
    """Raised when simulating a registry outage or network partition."""


class ServiceRegistry:
    """Thread-safe in-memory Service Registry with leases, self-preservation, and watches."""

    def __init__(
        self,
        node_id: str = "registry-1",
        clock: Optional[ClockSource] = None,
        default_ttl_ms: int = 30_000,
        heartbeat_interval_ms: int = 10_000,
        delta_log_capacity: int = 10_000,
        preservation_guard: Optional[SelfPreservationGuard] = None,
    ) -> None:
        self.node_id = node_id
        self._clock: ClockSource = clock or MonotonicClock()
        self._default_ttl_ms = default_ttl_ms
        self._heartbeat_interval_ms = heartbeat_interval_ms

        self._lock = threading.RLock()
        self._catalog: Dict[str, Dict[str, ServiceInstance]] = {}
        self._leases: Dict[str, Lease] = {}
        self._tombstones: Dict[str, Tuple[int, int]] = {}  # key -> (incarnation, lamport_ts)
        self._lamport_clock: int = 0

        self._exp_heap = ExpirationHeap()
        self._guard = preservation_guard or SelfPreservationGuard()
        self._delta_log = DeltaLog(max_events=delta_log_capacity)
        self._watch_mgr = WatchManager()
        self._replication_outbox: Deque[ReplicationMessage] = deque()

    def _next_lamport(self, observed: int = 0) -> int:
        self._lamport_clock = max(self._lamport_clock, observed) + 1
        return self._lamport_clock

    def _active_instance_count_locked(self) -> int:
        return len(self._leases)

    def is_self_preservation_active(self) -> bool:
        with self._lock:
            return self._guard.is_active(
                self._active_instance_count_locked(),
                self._heartbeat_interval_ms,
                self._clock.now_ms(),
            )

    def register(
        self,
        service_name: str,
        instance_id: str,
        host: str,
        port: int,
        zone: str = "us-east-1a",
        status: InstanceStatus = InstanceStatus.UP,
        metadata: Optional[Dict[str, str]] = None,
        weight: int = 1,
        ttl_ms: Optional[int] = None,
        incarnation: int = 1,
    ) -> RegisterResult:
        if port <= 0 or weight <= 0:
            raise ValueError("port and weight must be >= 1")

        granted_ttl = ttl_ms if ttl_ms is not None else self._default_ttl_ms
        key = f"{service_name}/{instance_id}"

        with self._lock:
            now_ms = self._clock.now_ms()
            svc_map = self._catalog.setdefault(service_name, {})
            existing = svc_map.get(instance_id)

            # Fence stale incarnations from delayed network retries
            if existing is not None and incarnation < existing.incarnation:
                return RegisterResult(
                    accepted=False,
                    lease_id="",
                    granted_ttl_ms=0,
                    heartbeat_interval_ms=self._heartbeat_interval_ms,
                    revision=self._delta_log.current_revision,
                    reason=f"STALE_INCARNATION ({incarnation} < {existing.incarnation})",
                )
            tomb = self._tombstones.get(key)
            if tomb is not None and incarnation < tomb[0]:
                return RegisterResult(
                    accepted=False,
                    lease_id="",
                    granted_ttl_ms=0,
                    heartbeat_interval_ms=self._heartbeat_interval_ms,
                    revision=self._delta_log.current_revision,
                    reason=f"STALE_INCARNATION_TOMBSTONE ({incarnation} < {tomb[0]})",
                )

            lamport = self._next_lamport()
            meta_tuple = tuple(sorted((metadata or {}).items()))
            instance = ServiceInstance(
                service_name=service_name,
                instance_id=instance_id,
                host=host,
                port=port,
                zone=zone,
                status=status,
                metadata=meta_tuple,
                weight=weight,
                incarnation=incarnation,
                lamport_ts=lamport,
            )

            event_type = DeltaEventType.ADDED if existing is None else DeltaEventType.UPDATED
            rev, delta_ev = self._delta_log.append(event_type, instance)
            svc_map[instance_id] = delta_ev.instance

            lease_id = f"lease-{uuid.uuid4().hex[:12]}"
            expires_at = now_ms + granted_ttl
            self._leases[key] = Lease(
                lease_id=lease_id,
                service_name=service_name,
                instance_id=instance_id,
                ttl_ms=granted_ttl,
                expires_at_mono_ms=expires_at,
                incarnation=incarnation,
            )
            self._exp_heap.schedule(expires_at, key, incarnation)
            self._guard.record_renewal(now_ms)

            self._replication_outbox.append(
                ReplicationMessage(
                    origin_node_id=self.node_id,
                    op_type="UPSERT",
                    service_name=service_name,
                    instance_id=instance_id,
                    instance=delta_ev.instance,
                    ttl_ms=granted_ttl,
                    incarnation=incarnation,
                    lamport_ts=lamport,
                )
            )

        self._watch_mgr.notify(service_name)
        return RegisterResult(
            accepted=True,
            lease_id=lease_id,
            granted_ttl_ms=granted_ttl,
            heartbeat_interval_ms=self._heartbeat_interval_ms,
            revision=rev,
        )

    def heartbeat(
        self,
        service_name: str,
        instance_id: str,
        lease_id: str,
        incarnation: Optional[int] = None,
        status_override: Optional[InstanceStatus] = None,
    ) -> HeartbeatResult:
        key = f"{service_name}/{instance_id}"
        notify_watchers = False

        with self._lock:
            now_ms = self._clock.now_ms()
            lease = self._leases.get(key)
            svc_map = self._catalog.get(service_name, {})
            instance = svc_map.get(instance_id)

            if lease is None or instance is None:
                return HeartbeatResult(
                    renewed=False,
                    expires_at_mono_ms=0,
                    server_revision=self._delta_log.current_revision,
                    self_preservation_active=self.is_self_preservation_active(),
                    reason="LEASE_NOT_FOUND",
                )

            if lease.lease_id != lease_id:
                return HeartbeatResult(
                    renewed=False,
                    expires_at_mono_ms=0,
                    server_revision=self._delta_log.current_revision,
                    self_preservation_active=self.is_self_preservation_active(),
                    reason="LEASE_ID_MISMATCH",
                )

            if incarnation is not None and incarnation < instance.incarnation:
                return HeartbeatResult(
                    renewed=False,
                    expires_at_mono_ms=0,
                    server_revision=self._delta_log.current_revision,
                    self_preservation_active=self.is_self_preservation_active(),
                    reason="STALE_INCARNATION",
                )

            # O(1) lease renewal; lazy-deletion heap re-schedules when old entry pops
            new_expiry = now_ms + lease.ttl_ms
            lease.expires_at_mono_ms = new_expiry
            self._guard.record_renewal(now_ms)

            if status_override is not None and status_override != instance.status:
                lamport = self._next_lamport()
                updated = replace(instance, status=status_override, lamport_ts=lamport)
                _, delta_ev = self._delta_log.append(DeltaEventType.UPDATED, updated)
                svc_map[instance_id] = delta_ev.instance
                notify_watchers = True
                self._replication_outbox.append(
                    ReplicationMessage(
                        origin_node_id=self.node_id,
                        op_type="UPSERT",
                        service_name=service_name,
                        instance_id=instance_id,
                        instance=delta_ev.instance,
                        ttl_ms=lease.ttl_ms,
                        incarnation=instance.incarnation,
                        lamport_ts=lamport,
                    )
                )

            rev = self._delta_log.current_revision
            sp_active = self._guard.is_active(
                self._active_instance_count_locked(),
                self._heartbeat_interval_ms,
                now_ms,
            )

        if notify_watchers:
            self._watch_mgr.notify(service_name)

        return HeartbeatResult(
            renewed=True,
            expires_at_mono_ms=new_expiry,
            server_revision=rev,
            self_preservation_active=sp_active,
        )

    def deregister(
        self,
        service_name: str,
        instance_id: str,
        lease_id: Optional[str] = None,
        incarnation: Optional[int] = None,
    ) -> bool:
        """Explicit deregistration (honored even during Self-Preservation Mode)."""
        key = f"{service_name}/{instance_id}"
        with self._lock:
            svc_map = self._catalog.get(service_name)
            if not svc_map or instance_id not in svc_map:
                return False

            existing = svc_map[instance_id]
            lease = self._leases.get(key)

            if incarnation is not None and incarnation < existing.incarnation:
                return False
            if lease_id is not None and lease is not None and lease.lease_id != lease_id:
                return False

            lamport = self._next_lamport()
            del svc_map[instance_id]
            if not svc_map:
                del self._catalog[service_name]
            self._leases.pop(key, None)
            self._tombstones[key] = (existing.incarnation, lamport)

            removed_inst = replace(existing, status=InstanceStatus.DOWN, lamport_ts=lamport)
            self._delta_log.append(DeltaEventType.REMOVED, removed_inst)
            self._replication_outbox.append(
                ReplicationMessage(
                    origin_node_id=self.node_id,
                    op_type="REMOVE",
                    service_name=service_name,
                    instance_id=instance_id,
                    instance=removed_inst,
                    ttl_ms=0,
                    incarnation=existing.incarnation,
                    lamport_ts=lamport,
                )
            )

        self._watch_mgr.notify(service_name)
        return True

    def reap_expired(self) -> int:
        """Evict expired leases in O(k log N), pausing if Self-Preservation is active."""
        evicted_services: Set[str] = set()
        evicted_count = 0

        with self._lock:
            now_ms = self._clock.now_ms()
            if self._guard.is_active(
                self._active_instance_count_locked(),
                self._heartbeat_interval_ms,
                now_ms,
            ):
                # Self-Preservation active: suspend automatic evictions!
                return 0

            due_entries = self._exp_heap.pop_due(now_ms)
            for exp_ms, key, inc in due_entries:
                lease = self._leases.get(key)
                if lease is None or lease.incarnation != inc:
                    # Already deregistered or replaced by newer incarnation
                    continue

                if lease.expires_at_mono_ms > now_ms:
                    # Renewed via O(1) heartbeat; re-schedule new deadline once
                    self._exp_heap.schedule(lease.expires_at_mono_ms, key, inc)
                    continue

                # Truly expired -> evict
                svc_map = self._catalog.get(lease.service_name)
                existing = svc_map.pop(lease.instance_id, None) if svc_map else None
                if svc_map is not None and not svc_map:
                    del self._catalog[lease.service_name]
                self._leases.pop(key, None)

                if existing is not None:
                    lamport = self._next_lamport()
                    self._tombstones[key] = (existing.incarnation, lamport)
                    removed_inst = replace(
                        existing, status=InstanceStatus.DOWN, lamport_ts=lamport
                    )
                    self._delta_log.append(DeltaEventType.REMOVED, removed_inst)
                    self._replication_outbox.append(
                        ReplicationMessage(
                            origin_node_id=self.node_id,
                            op_type="REMOVE",
                            service_name=lease.service_name,
                            instance_id=lease.instance_id,
                            instance=removed_inst,
                            ttl_ms=0,
                            incarnation=existing.incarnation,
                            lamport_ts=lamport,
                        )
                    )
                    evicted_services.add(lease.service_name)
                    evicted_count += 1

        for svc in evicted_services:
            self._watch_mgr.notify(svc)
        return evicted_count

    def discover(
        self,
        service_name: str,
        zone: Optional[str] = None,
        tags: Optional[Dict[str, str]] = None,
        include_non_up: bool = False,
    ) -> DiscoverResult:
        with self._lock:
            now_ms = self._clock.now_ms()
            svc_map = self._catalog.get(service_name, {})
            results: List[ServiceInstance] = []
            for inst in svc_map.values():
                if not include_non_up and inst.status != InstanceStatus.UP:
                    continue
                if zone is not None and inst.zone != zone:
                    continue
                if tags:
                    inst_meta = inst.metadata_dict()
                    if any(inst_meta.get(k) != v for k, v in tags.items()):
                        continue
                results.append(inst)

            results.sort(key=lambda i: i.instance_id)
            return DiscoverResult(
                service_name=service_name,
                revision=self._delta_log.current_revision,
                instances=results,
                self_preservation_active=self._guard.is_active(
                    self._active_instance_count_locked(),
                    self._heartbeat_interval_ms,
                    now_ms,
                ),
            )

    def watch(
        self,
        service_name: str,
        since_revision: int,
        timeout_ms: int = 0,
    ) -> WatchResult:
        """Incremental delta watch with optional long-poll blocking."""

        def _try_read() -> Optional[WatchResult]:
            with self._lock:
                needs_full, cur_rev, events = self._delta_log.events_since(
                    service_name, since_revision
                )
                if needs_full:
                    snap = sorted(
                        (
                            inst
                            for inst in self._catalog.get(service_name, {}).values()
                            if inst.status == InstanceStatus.UP
                        ),
                        key=lambda i: i.instance_id,
                    )
                    return WatchResult(
                        service_name=service_name,
                        from_revision=since_revision,
                        to_revision=cur_rev,
                        is_full_snapshot=True,
                        events=[],
                        snapshot=snap,
                    )
                if events:
                    return WatchResult(
                        service_name=service_name,
                        from_revision=since_revision,
                        to_revision=cur_rev,
                        is_full_snapshot=False,
                        events=events,
                    )
                return None

        immediate = _try_read()
        if immediate is not None:
            return immediate

        if timeout_ms > 0:
            waited = self._watch_mgr.wait_for_change(service_name, _try_read, timeout_ms)
            if waited is not None:
                return waited

        with self._lock:
            cur_rev = self._delta_log.current_revision
        return WatchResult(
            service_name=service_name,
            from_revision=since_revision,
            to_revision=cur_rev,
            is_full_snapshot=False,
            events=[],
        )

    # --- Peer Replication & Anti-Entropy Methods ---

    def drain_replication_outbox(self) -> List[ReplicationMessage]:
        with self._lock:
            msgs = list(self._replication_outbox)
            self._replication_outbox.clear()
            return msgs

    def apply_replicated_mutation(self, msg: ReplicationMessage) -> bool:
        """Apply a peer mutation idempotently without re-enqueuing to outbox."""
        if msg.origin_node_id == self.node_id:
            return False

        key = f"{msg.service_name}/{msg.instance_id}"
        applied = False

        with self._lock:
            now_ms = self._clock.now_ms()
            self._next_lamport(msg.lamport_ts)

            svc_map = self._catalog.get(msg.service_name, {})
            existing = svc_map.get(msg.instance_id)
            tomb = self._tombstones.get(key)

            incoming_ver = (msg.incarnation, msg.lamport_ts)
            if existing is not None and incoming_ver <= (existing.incarnation, existing.lamport_ts):
                return False
            if tomb is not None and incoming_ver <= tomb:
                return False

            if msg.op_type == "UPSERT" and msg.instance is not None:
                target_map = self._catalog.setdefault(msg.service_name, {})
                ev_type = DeltaEventType.ADDED if existing is None else DeltaEventType.UPDATED
                _, delta_ev = self._delta_log.append(ev_type, msg.instance)
                target_map[msg.instance_id] = delta_ev.instance

                expires_at = now_ms + msg.ttl_ms
                self._leases[key] = Lease(
                    lease_id=f"repl-{uuid.uuid4().hex[:8]}",
                    service_name=msg.service_name,
                    instance_id=msg.instance_id,
                    ttl_ms=msg.ttl_ms,
                    expires_at_mono_ms=expires_at,
                    incarnation=msg.incarnation,
                )
                self._exp_heap.schedule(expires_at, key, msg.incarnation)
                self._guard.record_renewal(now_ms)
                applied = True

            elif msg.op_type == "REMOVE":
                if existing is not None:
                    del svc_map[msg.instance_id]
                    if not svc_map:
                        del self._catalog[msg.service_name]
                    self._leases.pop(key, None)
                    removed_inst = replace(
                        existing,
                        status=InstanceStatus.DOWN,
                        lamport_ts=msg.lamport_ts,
                    )
                    self._delta_log.append(DeltaEventType.REMOVED, removed_inst)
                self._tombstones[key] = incoming_ver
                applied = True

        if applied:
            self._watch_mgr.notify(msg.service_name)
        return applied

    def export_full_state(self) -> Tuple[List[Tuple[ServiceInstance, int]], Dict[str, Tuple[int, int]]]:
        """Export live instances (with remaining TTL) and tombstones for anti-entropy."""
        with self._lock:
            now_ms = self._clock.now_ms()
            live: List[Tuple[ServiceInstance, int]] = []
            for svc_map in self._catalog.values():
                for inst in svc_map.values():
                    lease = self._leases.get(inst.key)
                    rem_ttl = max(1_000, (lease.expires_at_mono_ms - now_ms) if lease else self._default_ttl_ms)
                    live.append((inst, rem_ttl))
            return live, dict(self._tombstones)

    def anti_entropy_merge(
        self,
        peer_node_id: str,
        peer_live: List[Tuple[ServiceInstance, int]],
        peer_tombstones: Dict[str, Tuple[int, int]],
    ) -> int:
        """Reconcile divergent peer state via (incarnation, lamport_ts) ordering."""
        applied = 0
        for inst, rem_ttl in peer_live:
            msg = ReplicationMessage(
                origin_node_id=peer_node_id,
                op_type="UPSERT",
                service_name=inst.service_name,
                instance_id=inst.instance_id,
                instance=inst,
                ttl_ms=rem_ttl,
                incarnation=inst.incarnation,
                lamport_ts=inst.lamport_ts,
            )
            if self.apply_replicated_mutation(msg):
                applied += 1

        for key, (inc, lamport) in peer_tombstones.items():
            svc_name, inst_id = key.split("/", 1)
            msg = ReplicationMessage(
                origin_node_id=peer_node_id,
                op_type="REMOVE",
                service_name=svc_name,
                instance_id=inst_id,
                instance=None,
                ttl_ms=0,
                incarnation=inc,
                lamport_ts=lamport,
            )
            if self.apply_replicated_mutation(msg):
                applied += 1
        return applied


# ---------------------------------------------------------------------------
# 7. AP Replicated Registry Cluster
# ---------------------------------------------------------------------------

class ReplicatedRegistryCluster:
    """Simulates a multi-node AP peer-replicated Registry Cluster with partition simulation."""

    def __init__(self, nodes: List[ServiceRegistry]) -> None:
        if not nodes:
            raise ValueError("Cluster requires at least one node")
        self.nodes = nodes
        self._partitioned_nodes: Set[str] = set()

    def isolate_node(self, node_id: str) -> None:
        self._partitioned_nodes.add(node_id)

    def heal_node(self, node_id: str) -> None:
        self._partitioned_nodes.discard(node_id)

    def replicate_step(self) -> int:
        """Deliver queued async replication messages between reachable peers."""
        delivered = 0
        for src in self.nodes:
            if src.node_id in self._partitioned_nodes:
                # Partitioned node drops outbound replications (repaired later by anti-entropy)
                src.drain_replication_outbox()
                continue
            msgs = src.drain_replication_outbox()
            for dst in self.nodes:
                if dst.node_id == src.node_id or dst.node_id in self._partitioned_nodes:
                    continue
                for msg in msgs:
                    if dst.apply_replicated_mutation(msg):
                        delivered += 1
        return delivered

    def anti_entropy_round(self) -> int:
        """Full state digest reconciliation among all currently reachable nodes."""
        repaired = 0
        reachable = [n for n in self.nodes if n.node_id not in self._partitioned_nodes]
        for src in reachable:
            live, tombs = src.export_full_state()
            for dst in reachable:
                if dst.node_id != src.node_id:
                    repaired += dst.anti_entropy_merge(src.node_id, live, tombs)
        return repaired


# ---------------------------------------------------------------------------
# 8. Client-Side Discovery SDK (Cache, Delta Sync, Fail-Open, Zone-Aware P2C)
# ---------------------------------------------------------------------------

@dataclass
class _ClientEndpointState:
    active_requests: int = 0
    consecutive_errors: int = 0
    ejected_until_ms: int = 0
    consecutive_ejections: int = 0


@dataclass
class _CachedServicePool:
    revision: int
    instances: List[ServiceInstance]


class DiscoveryClient:
    """Consumer-side Discovery SDK with fail-open cache, zone affinity, and P2C LB."""

    def __init__(
        self,
        registry_provider: Callable[[], ServiceRegistry],
        local_zone: str = "us-east-1a",
        clock: Optional[ClockSource] = None,
        consecutive_errors_to_eject: int = 3,
        base_ejection_ms: int = 10_000,
        max_ejection_ms: int = 60_000,
        rng: Optional[random.Random] = None,
    ) -> None:
        self._registry_provider = registry_provider
        self._local_zone = local_zone
        self._clock: ClockSource = clock or MonotonicClock()
        self._consecutive_errors_to_eject = consecutive_errors_to_eject
        self._base_ejection_ms = base_ejection_ms
        self._max_ejection_ms = max_ejection_ms
        self._rng = rng or random.Random(42)

        self._lock = threading.RLock()
        self._cache: Dict[str, _CachedServicePool] = {}
        self._ep_state: Dict[str, _ClientEndpointState] = {}

    def sync_service(self, service_name: str, allow_empty: bool = False) -> bool:
        """Refresh local cache using Watch deltas (or Discover on cold start)."""
        with self._lock:
            existing_pool = self._cache.get(service_name)
            since_rev = existing_pool.revision if existing_pool else 0

        try:
            reg = self._registry_provider()
            if existing_pool is None:
                res = reg.discover(service_name)
                new_instances = list(res.instances)
                new_rev = res.revision
            else:
                w = reg.watch(service_name, since_revision=since_rev, timeout_ms=0)
                if w.is_full_snapshot:
                    new_instances = list(w.snapshot)
                    new_rev = w.to_revision
                elif w.events:
                    by_id = {inst.instance_id: inst for inst in existing_pool.instances}
                    for ev in w.events:
                        if ev.event_type == DeltaEventType.REMOVED or ev.instance.status != InstanceStatus.UP:
                            by_id.pop(ev.instance.instance_id, None)
                        else:
                            by_id[ev.instance.instance_id] = ev.instance
                    new_instances = sorted(by_id.values(), key=lambda i: i.instance_id)
                    new_rev = w.to_revision
                else:
                    # No changes; bump revision cursor only
                    with self._lock:
                        if service_name in self._cache:
                            self._cache[service_name] = _CachedServicePool(
                                revision=w.to_revision,
                                instances=self._cache[service_name].instances,
                            )
                    return True
        except RegistryUnavailableError:
            # Fail-open: retain existing cached endpoints when registry is unreachable!
            return False

        # Empty-list protection: never wipe a non-empty pool unless explicitly authorized
        if not new_instances and existing_pool and existing_pool.instances and not allow_empty:
            return False

        with self._lock:
            self._cache[service_name] = _CachedServicePool(
                revision=new_rev,
                instances=new_instances,
            )
        return True

    def get_cached_instances(self, service_name: str) -> List[ServiceInstance]:
        with self._lock:
            pool = self._cache.get(service_name)
            return list(pool.instances) if pool else []

    def select_endpoint(self, service_name: str) -> ServiceInstance:
        """Zone-aware P2C endpoint selection using only local cache (0 registry hops)."""
        with self._lock:
            pool = self._cache.get(service_name)
            if not pool or not pool.instances:
                raise LookupError(f"No cached instances for service '{service_name}'")

            now_ms = self._clock.now_ms()
            routable: List[ServiceInstance] = []
            for inst in pool.instances:
                st = self._ep_state.get(inst.key)
                if st is None or now_ms >= st.ejected_until_ms:
                    routable.append(inst)

            # Panic / fail-open fallback if all endpoints are locally ejected
            candidates = routable if routable else pool.instances

            # Zone affinity: prefer local AZ if at least one healthy candidate exists there
            local_candidates = [i for i in candidates if i.zone == self._local_zone]
            effective_pool = local_candidates if local_candidates else candidates

            if len(effective_pool) == 1:
                chosen = effective_pool[0]
            else:
                a, b = self._rng.sample(effective_pool, 2)
                st_a = self._ep_state.get(a.key)
                st_b = self._ep_state.get(b.key)
                load_a = (st_a.active_requests if st_a else 0) / max(1, a.weight)
                load_b = (st_b.active_requests if st_b else 0) / max(1, b.weight)
                chosen = a if load_a <= load_b else b

            st_chosen = self._ep_state.setdefault(chosen.key, _ClientEndpointState())
            st_chosen.active_requests += 1
            return chosen

    def record_outcome(self, instance: ServiceInstance, success: bool) -> None:
        """Passive outlier detection on live RPC responses."""
        with self._lock:
            now_ms = self._clock.now_ms()
            st = self._ep_state.setdefault(instance.key, _ClientEndpointState())
            st.active_requests = max(0, st.active_requests - 1)
            if success:
                st.consecutive_errors = 0
                st.consecutive_ejections = 0
                st.ejected_until_ms = 0
            else:
                st.consecutive_errors += 1
                if st.consecutive_errors >= self._consecutive_errors_to_eject:
                    st.consecutive_errors = 0
                    st.consecutive_ejections += 1
                    duration = min(
                        self._max_ejection_ms,
                        self._base_ejection_ms * (2 ** (st.consecutive_ejections - 1)),
                    )
                    st.ejected_until_ms = now_ms + duration


# ---------------------------------------------------------------------------
# 9. Verification & Interview Scenario Test Suite
# ---------------------------------------------------------------------------

def run_tests() -> None:
    clock = SimulatedMonotonicClock(1_000_000)

    # 1. Registration, Heartbeat, Discover, Graceful DRAINING -> Deregister
    reg = ServiceRegistry(
        node_id="reg-1",
        clock=clock,
        default_ttl_ms=30_000,
        heartbeat_interval_ms=10_000,
        preservation_guard=SelfPreservationGuard(
            window_ms=60_000, threshold_ratio=0.85, min_instances_for_guard=5
        ),
    )

    r1 = reg.register("payments", "pay-1", "10.0.1.1", 8080, zone="us-east-1a", incarnation=1)
    r2 = reg.register("payments", "pay-2", "10.0.1.2", 8080, zone="us-east-1b", incarnation=1)
    assert r1.accepted and r2.accepted

    disc = reg.discover("payments")
    assert [i.instance_id for i in disc.instances] == ["pay-1", "pay-2"]

    # Transition pay-2 to DRAINING via heartbeat before shutdown
    hb_drain = reg.heartbeat("payments", "pay-2", r2.lease_id, status_override=InstanceStatus.DRAINING)
    assert hb_drain.renewed
    assert [i.instance_id for i in reg.discover("payments").instances] == ["pay-1"]
    assert reg.deregister("payments", "pay-2", lease_id=r2.lease_id) is True

    # 2. Stale Incarnation Fencing (delayed deregister/register cannot clobber restarted pod)
    r1_new = reg.register("payments", "pay-1", "10.0.1.1", 8080, zone="us-east-1a", incarnation=2)
    assert r1_new.accepted
    assert reg.deregister("payments", "pay-1", incarnation=1) is False  # stale incarnation ignored!
    assert reg.register("payments", "pay-1", "10.0.1.1", 8080, incarnation=1).accepted is False
    assert len(reg.discover("payments").instances) == 1

    # 3. O(log N) Lazy-Deletion ExpirationHeap & Crash Eviction
    clock.advance(15_000)
    assert reg.heartbeat("payments", "pay-1", r1_new.lease_id, incarnation=2).renewed is True
    clock.advance(20_000)  # t = +35s since registration, +20s since renewal (< 30s TTL)
    assert reg.reap_expired() == 0
    assert len(reg.discover("payments").instances) == 1  # pay-1 survived via renewal!

    clock.advance(11_000)  # t = +31s since last renewal (> 30s TTL)
    assert reg.reap_expired() == 1
    assert reg.discover("payments").instances == []

    # 4. Self-Preservation Mode (Partition Protection)
    sp_clock = SimulatedMonotonicClock(2_000_000)
    sp_reg = ServiceRegistry(
        node_id="reg-sp",
        clock=sp_clock,
        default_ttl_ms=30_000,
        heartbeat_interval_ms=10_000,
        preservation_guard=SelfPreservationGuard(
            window_ms=60_000, threshold_ratio=0.85, min_instances_for_guard=5
        ),
    )
    leases = []
    for idx in range(10):
        res = sp_reg.register("orders", f"ord-{idx}", "10.0.2.1", 9000 + idx, incarnation=1)
        leases.append((f"ord-{idx}", res.lease_id))

    # Simulate steady-state heartbeats for 60s so sliding window is populated
    for _ in range(5):
        sp_clock.advance(10_000)
        for inst_id, lid in leases:
            assert sp_reg.heartbeat("orders", inst_id, lid).renewed
    assert not sp_reg.is_self_preservation_active()

    # Now simulate a network partition: 8 out of 10 instances stop reaching registry
    for _ in range(4):
        sp_clock.advance(10_000)
        for inst_id, lid in leases[:2]:
            sp_reg.heartbeat("orders", inst_id, lid)

    assert sp_reg.is_self_preservation_active() is True
    # Even though 8 instances are past 30s TTL, Self-Preservation halts automatic eviction!
    assert sp_reg.reap_expired() == 0
    assert len(sp_reg.discover("orders").instances) == 10

    # Explicit deregistration STILL succeeds during Self-Preservation
    assert sp_reg.deregister("orders", "ord-9", lease_id=leases[9][1]) is True
    assert len(sp_reg.discover("orders").instances) == 9

    # Heal partition: remaining 9 instances resume heartbeats -> preservation exits & settles
    for _ in range(6):
        sp_clock.advance(10_000)
        for inst_id, lid in leases[:9]:
            sp_reg.heartbeat("orders", inst_id, lid)
    assert sp_reg.is_self_preservation_active() is False

    # 5. DeltaLog Ring Buffer, Compaction Fallback & Long-Poll Watch
    watch_clock = SimulatedMonotonicClock(3_000_000)
    w_reg = ServiceRegistry(
        node_id="reg-watch",
        clock=watch_clock,
        delta_log_capacity=5,  # tiny ring buffer to test wrap/compaction fallback
    )
    a1 = w_reg.register("auth", "a-1", "10.0.3.1", 8080)
    w1 = w_reg.watch("auth", since_revision=0)
    assert not w1.is_full_snapshot
    assert len(w1.events) == 1 and w1.events[0].event_type == DeltaEventType.ADDED

    # Long-poll watch in background thread wakes immediately on new registration
    watch_box: List[WatchResult] = []

    def _watcher() -> None:
        watch_box.append(w_reg.watch("auth", since_revision=w1.to_revision, timeout_ms=2_000))

    wt = threading.Thread(target=_watcher)
    wt.start()
    time.sleep(0.05)  # ensure thread enters Condition.wait
    w_reg.register("auth", "a-2", "10.0.3.2", 8080)
    wt.join(timeout=2.0)
    assert len(watch_box) == 1
    assert len(watch_box[0].events) == 1 and watch_box[0].events[0].instance.instance_id == "a-2"

    # Overflow DeltaLog (capacity=5) -> old cursor triggers full snapshot fallback
    for i in range(6):
        w_reg.register("billing", f"b-{i}", "10.0.4.1", 7000 + i)
    w_stale = w_reg.watch("auth", since_revision=a1.revision)
    assert w_stale.is_full_snapshot is True
    assert [i.instance_id for i in w_stale.snapshot] == ["a-1", "a-2"]

    # 6. AP ReplicatedRegistryCluster + Partition + Anti-Entropy Reconciliation
    c_clock = SimulatedMonotonicClock(4_000_000)
    n1 = ServiceRegistry("n1", clock=c_clock)
    n2 = ServiceRegistry("n2", clock=c_clock)
    n3 = ServiceRegistry("n3", clock=c_clock)
    cluster = ReplicatedRegistryCluster([n1, n2, n3])

    n1.register("search", "s-1", "10.0.5.1", 9200, incarnation=1)
    assert cluster.replicate_step() == 2  # replicated to n2 and n3
    assert len(n3.discover("search").instances) == 1

    # Partition n3, register s-2 on n2, deregister s-1 on n1
    cluster.isolate_node("n3")
    n2.register("search", "s-2", "10.0.5.2", 9200, incarnation=1)
    n1.deregister("search", "s-1", incarnation=1)
    cluster.replicate_step()
    assert [i.instance_id for i in n2.discover("search").instances] == ["s-2"]
    assert [i.instance_id for i in n3.discover("search").instances] == ["s-1"]  # stale while isolated

    # Heal n3 and run anti-entropy -> all 3 nodes converge to ["s-2"]
    cluster.heal_node("n3")
    cluster.anti_entropy_round()
    assert [i.instance_id for i in n3.discover("search").instances] == ["s-2"]

    # 7. DiscoveryClient: Zone Affinity, P2C, Passive Outlier Ejection & Fail-Open Cache
    cli_clock = SimulatedMonotonicClock(5_000_000)
    cli_reg = ServiceRegistry("reg-cli", clock=cli_clock)
    cli_reg.register("cart", "cart-a1", "10.1.0.1", 8080, zone="us-east-1a")
    cli_reg.register("cart", "cart-b1", "10.1.1.1", 8080, zone="us-east-1b")

    registry_up = True

    def _provider() -> ServiceRegistry:
        if not registry_up:
            raise RegistryUnavailableError("Registry down!")
        return cli_reg

    client = DiscoveryClient(
        registry_provider=_provider,
        local_zone="us-east-1a",
        clock=cli_clock,
        consecutive_errors_to_eject=2,
        base_ejection_ms=10_000,
    )
    assert client.sync_service("cart") is True

    # Zone affinity routes strictly to us-east-1a while healthy
    ep = client.select_endpoint("cart")
    assert ep.instance_id == "cart-a1"
    client.record_outcome(ep, success=False)
    ep2 = client.select_endpoint("cart")
    client.record_outcome(ep2, success=False)  # 2 consecutive errors -> eject cart-a1 locally!

    # Now zone affinity spills over to us-east-1b seamlessly
    fallback_ep = client.select_endpoint("cart")
    assert fallback_ep.instance_id == "cart-b1"
    client.record_outcome(fallback_ep, success=True)

    # Registry goes down -> client fails open using cached endpoints
    registry_up = False
    assert client.sync_service("cart") is False
    assert len(client.get_cached_instances("cart")) == 2
    assert client.select_endpoint("cart").instance_id == "cart-b1"

    # Empty-list protection: registry comes back wiped empty -> client refuses to clear pool unless allowed
    registry_up = True
    cli_reg.deregister("cart", "cart-a1")
    cli_reg.deregister("cart", "cart-b1")
    assert client.sync_service("cart", allow_empty=False) is False
    assert len(client.get_cached_instances("cart")) == 2
    assert client.sync_service("cart", allow_empty=True) is True
    assert client.get_cached_instances("cart") == []

    # 8. Multi-threaded Concurrency Stress Test
    conc_reg = ServiceRegistry("reg-conc", clock=MonotonicClock(), default_ttl_ms=5_000)

    def _worker(tid: int) -> None:
        for j in range(40):
            iid = f"inst-{tid}-{j}"
            res = conc_reg.register("feed", iid, "10.9.0.1", 8000 + j, incarnation=1)
            assert res.accepted
            assert conc_reg.heartbeat("feed", iid, res.lease_id).renewed
            _ = conc_reg.discover("feed")
            if j % 2 == 0:
                assert conc_reg.deregister("feed", iid, lease_id=res.lease_id)

    threads = [threading.Thread(target=_worker, args=(t,)) for t in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(conc_reg.discover("feed").instances) == 200  # 10 threads * 20 remaining instances
    print(
        "All Service Discovery LLD tests passed "
        "(Leases, Incarnation Fencing, O(log N) Reaper, Self-Preservation, "
        "DeltaLog & Long-Poll Watch, AP Replication/Anti-Entropy, Zone-Aware P2C Client, 400-instance Concurrency)."
    )


if __name__ == "__main__":
    run_tests()
