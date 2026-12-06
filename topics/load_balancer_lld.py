"""Low-Level Design (LLD) reference implementation for a Distributed Load Balancer.

Demonstrates:
- Strategy pattern (`RoutingStrategy`):
  - RoundRobinStrategy
  - SmoothWeightedRoundRobinStrategy (Nginx-style interleaving)
  - P2CLeastConnectionsStrategy (Power of Two Choices, O(1))
  - PeakEWMAStrategy (Latency + active connection aware, catches gray failures)
  - ConsistentHashStrategy (Virtual nodes + optional Bounded Load)
- Copy-on-Write `PoolSnapshot` for lock-free hot-path routing
- Active Health Checker with hysteresis (`unhealthy_threshold` / `healthy_threshold`)
- Passive Outlier Detector with exponential-backoff ejection
- Panic Mode safety valve (`min_healthy_ratio = 0.50`)
- Backend lifecycle: `WARMING_UP` (Slow Start), `HEALTHY`, `UNHEALTHY`, `DRAINING`, `REMOVED`
"""

from __future__ import annotations

import bisect
import hashlib
import math
import random
import threading
import time
from abc import ABC, abstractmethod
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Dict, Iterator, List, Optional, Sequence, Tuple


# ---------------------------------------------------------------------------
# 1. Domain Models & Lifecycle States
# ---------------------------------------------------------------------------

class HealthState(Enum):
    WARMING_UP = "WARMING_UP"
    HEALTHY = "HEALTHY"
    UNHEALTHY = "UNHEALTHY"
    DRAINING = "DRAINING"
    REMOVED = "REMOVED"


class NoHealthyBackendError(RuntimeError):
    """Raised when the pool has zero routable backends."""


@dataclass(frozen=True)
class RequestContext:
    """Metadata inspected by L4/L7 routing strategies."""

    request_id: str
    client_ip: str = "0.0.0.0"
    routing_key: Optional[str] = None  # e.g., user_id, session_id, or cache_key


def _stable_hash64(value: str) -> int:
    digest = hashlib.blake2b(value.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big")


class BackendNode:
    """Represents a single upstream server with atomic load and EWMA latency state."""

    def __init__(
        self,
        node_id: str,
        host: str,
        port: int,
        base_weight: int = 1,
        state: HealthState = HealthState.HEALTHY,
        warmup_duration_ms: int = 0,
        now_ms: Optional[int] = None,
    ) -> None:
        if base_weight <= 0:
            raise ValueError("base_weight must be >= 1")
        self.node_id = node_id
        self.host = host
        self.port = port
        self.base_weight = base_weight
        self.warmup_duration_ms = warmup_duration_ms

        self._lock = threading.Lock()
        self._state = state
        self._warmup_started_ms: Optional[int] = (
            (now_ms if now_ms is not None else int(time.monotonic() * 1000))
            if state == HealthState.WARMING_UP
            else None
        )
        self._active_connections = 0
        self._ewma_latency_ms = 10.0  # optimistic initial latency estimate
        self._ejected_until_ms = 0
        self._consecutive_ejections = 0

    @property
    def active_connections(self) -> int:
        with self._lock:
            return self._active_connections

    @property
    def ewma_latency_ms(self) -> float:
        with self._lock:
            return self._ewma_latency_ms

    @property
    def state(self) -> HealthState:
        with self._lock:
            return self._state

    def is_routable(self, now_ms: int) -> bool:
        with self._lock:
            if self._state in (HealthState.UNHEALTHY, HealthState.DRAINING, HealthState.REMOVED):
                return False
            return now_ms >= self._ejected_until_ms

    def effective_weight(self, now_ms: int) -> int:
        """Compute current weight, ramping linearly during WARMING_UP slow start."""
        with self._lock:
            if self._state != HealthState.WARMING_UP or self.warmup_duration_ms <= 0:
                return self.base_weight
            started = self._warmup_started_ms if self._warmup_started_ms is not None else now_ms
            elapsed = max(0, now_ms - started)
            if elapsed >= self.warmup_duration_ms:
                self._state = HealthState.HEALTHY
                return self.base_weight
            ratio = max(0.1, elapsed / self.warmup_duration_ms)
            return max(1, int(round(self.base_weight * ratio)))

    def acquire_connection(self) -> int:
        with self._lock:
            self._active_connections += 1
            return self._active_connections

    def release_connection(self, latency_ms: Optional[float] = None, alpha: float = 0.3) -> int:
        with self._lock:
            self._active_connections = max(0, self._active_connections - 1)
            if latency_ms is not None and latency_ms >= 0:
                self._ewma_latency_ms = alpha * latency_ms + (1.0 - alpha) * self._ewma_latency_ms
            return self._active_connections

    def transition_state(self, new_state: HealthState, now_ms: int) -> bool:
        with self._lock:
            if self._state == new_state:
                return False
            # DRAINING/REMOVED nodes cannot be revived directly by health probes.
            if self._state in (HealthState.DRAINING, HealthState.REMOVED) and new_state in (
                HealthState.HEALTHY,
                HealthState.WARMING_UP,
            ):
                return False
            self._state = new_state
            if new_state == HealthState.WARMING_UP:
                self._warmup_started_ms = now_ms
            return True

    def eject(self, base_ejection_ms: int, max_ejection_ms: int, now_ms: int) -> int:
        with self._lock:
            self._consecutive_ejections += 1
            duration = min(max_ejection_ms, base_ejection_ms * self._consecutive_ejections)
            self._ejected_until_ms = max(self._ejected_until_ms, now_ms + duration)
            return self._ejected_until_ms

    def clear_ejection_if_expired(self, now_ms: int) -> bool:
        with self._lock:
            if self._ejected_until_ms > 0 and now_ms >= self._ejected_until_ms:
                self._ejected_until_ms = 0
                return True
            return False

    def reset_ejection_backoff(self) -> None:
        with self._lock:
            self._consecutive_ejections = 0
            self._ejected_until_ms = 0


# ---------------------------------------------------------------------------
# 2. Consistent Hash Ring & Immutable Pool Snapshot (Copy-on-Write)
# ---------------------------------------------------------------------------

class ConsistentHashRing:
    """Consistent hash ring with virtual nodes for uniform distribution."""

    def __init__(self, nodes: Sequence[BackendNode], virtual_nodes: int = 150) -> None:
        self._keys: List[int] = []
        self._ring_nodes: List[BackendNode] = []
        entries: List[Tuple[int, BackendNode]] = []
        for node in nodes:
            vnodes = max(1, virtual_nodes * node.base_weight)
            for idx in range(vnodes):
                h = _stable_hash64(f"{node.node_id}#vn{idx}")
                entries.append((h, node))
        entries.sort(key=lambda pair: pair[0])
        self._keys = [pair[0] for pair in entries]
        self._ring_nodes = [pair[1] for pair in entries]

    def candidates(self, routing_key: str) -> Iterator[BackendNode]:
        """Yield nodes clockwise around the ring starting at hash(routing_key)."""
        if not self._keys:
            return
        target = _stable_hash64(routing_key)
        start = bisect.bisect_left(self._keys, target) % len(self._keys)
        seen: set[str] = set()
        total = len(self._keys)
        for offset in range(total):
            node = self._ring_nodes[(start + offset) % total]
            if node.node_id not in seen:
                seen.add(node.node_id)
                yield node


@dataclass(frozen=True)
class PoolSnapshot:
    """Immutable view of backend pool swapped atomically on control-plane changes."""

    all_active_nodes: Tuple[BackendNode, ...]
    routable_nodes: Tuple[BackendNode, ...]
    panic_mode: bool
    ring: ConsistentHashRing
    created_ms: int

    @classmethod
    def build(
        cls,
        nodes: Sequence[BackendNode],
        now_ms: int,
        min_healthy_ratio: float = 0.5,
        virtual_nodes: int = 150,
    ) -> "PoolSnapshot":
        # Exclude REMOVED and DRAINING from total healthy-ratio calculation
        live_candidates = tuple(
            n for n in nodes if n.state not in (HealthState.REMOVED, HealthState.DRAINING)
        )
        healthy = tuple(n for n in live_candidates if n.is_routable(now_ms))

        panic_mode = False
        if live_candidates:
            ratio = len(healthy) / len(live_candidates)
            if ratio < min_healthy_ratio:
                panic_mode = True
                routable = live_candidates
            else:
                routable = healthy
        else:
            routable = ()

        return cls(
            all_active_nodes=live_candidates,
            routable_nodes=routable,
            panic_mode=panic_mode,
            ring=ConsistentHashRing(routable, virtual_nodes=virtual_nodes),
            created_ms=now_ms,
        )


# ---------------------------------------------------------------------------
# 3. Routing Strategies (Strategy Pattern)
# ---------------------------------------------------------------------------

class RoutingStrategy(ABC):
    @abstractmethod
    def select(self, snapshot: PoolSnapshot, ctx: RequestContext, now_ms: int) -> BackendNode:
        """Select a backend node from `snapshot.routable_nodes`."""


class RoundRobinStrategy(RoutingStrategy):
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cursor = 0

    def select(self, snapshot: PoolSnapshot, ctx: RequestContext, now_ms: int) -> BackendNode:
        nodes = snapshot.routable_nodes
        if not nodes:
            raise NoHealthyBackendError("No routable backends available")
        with self._lock:
            idx = self._cursor % len(nodes)
            self._cursor += 1
        return nodes[idx]


class SmoothWeightedRoundRobinStrategy(RoutingStrategy):
    """Nginx Smooth WRR: interleaves requests proportionally without bursts."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._current_weights: Dict[str, int] = {}

    def select(self, snapshot: PoolSnapshot, ctx: RequestContext, now_ms: int) -> BackendNode:
        nodes = snapshot.routable_nodes
        if not nodes:
            raise NoHealthyBackendError("No routable backends available")

        with self._lock:
            # Prune removed nodes so map stays bounded
            active_ids = {n.node_id for n in nodes}
            for stale_id in list(self._current_weights.keys()):
                if stale_id not in active_ids:
                    del self._current_weights[stale_id]

            total_weight = 0
            best_node: Optional[BackendNode] = None
            best_weight = -10**18

            for node in nodes:
                eff = node.effective_weight(now_ms)
                total_weight += eff
                curr = self._current_weights.get(node.node_id, 0) + eff
                self._current_weights[node.node_id] = curr
                if curr > best_weight:
                    best_weight = curr
                    best_node = node

            assert best_node is not None
            self._current_weights[best_node.node_id] -= total_weight
            return best_node


class P2CLeastConnectionsStrategy(RoutingStrategy):
    """Power of Two Choices (O(1)) comparing active_connections / effective_weight."""

    def __init__(self, rng: Optional[random.Random] = None) -> None:
        self._rng = rng or random.Random()
        self._lock = threading.Lock()

    def _score(self, node: BackendNode, now_ms: int) -> float:
        return node.active_connections / max(1, node.effective_weight(now_ms))

    def select(self, snapshot: PoolSnapshot, ctx: RequestContext, now_ms: int) -> BackendNode:
        nodes = snapshot.routable_nodes
        if not nodes:
            raise NoHealthyBackendError("No routable backends available")
        if len(nodes) == 1:
            return nodes[0]
        with self._lock:
            a, b = self._rng.sample(nodes, 2)
        return a if self._score(a, now_ms) <= self._score(b, now_ms) else b


class PeakEWMAStrategy(RoutingStrategy):
    """P2C scored by (active_connections + 1) * ewma_latency_ms / effective_weight."""

    def __init__(self, rng: Optional[random.Random] = None) -> None:
        self._rng = rng or random.Random()
        self._lock = threading.Lock()

    def _score(self, node: BackendNode, now_ms: int) -> float:
        return ((node.active_connections + 1) * node.ewma_latency_ms) / max(
            1, node.effective_weight(now_ms)
        )

    def select(self, snapshot: PoolSnapshot, ctx: RequestContext, now_ms: int) -> BackendNode:
        nodes = snapshot.routable_nodes
        if not nodes:
            raise NoHealthyBackendError("No routable backends available")
        if len(nodes) == 1:
            return nodes[0]
        with self._lock:
            a, b = self._rng.sample(nodes, 2)
        return a if self._score(a, now_ms) <= self._score(b, now_ms) else b


class ConsistentHashStrategy(RoutingStrategy):
    """Consistent hashing with optional Bounded-Load cap (`load_bound_factor >= 1.0`)."""

    def __init__(self, load_bound_factor: Optional[float] = 1.25) -> None:
        if load_bound_factor is not None and load_bound_factor < 1.0:
            raise ValueError("load_bound_factor must be >= 1.0")
        self._load_bound_factor = load_bound_factor

    def select(self, snapshot: PoolSnapshot, ctx: RequestContext, now_ms: int) -> BackendNode:
        nodes = snapshot.routable_nodes
        if not nodes:
            raise NoHealthyBackendError("No routable backends available")

        key = ctx.routing_key or ctx.client_ip or ctx.request_id
        if self._load_bound_factor is None:
            return next(snapshot.ring.candidates(key))

        total_active = sum(n.active_connections for n in nodes) + 1
        avg_load = total_active / len(nodes)
        cap = math.ceil(avg_load * self._load_bound_factor)

        first: Optional[BackendNode] = None
        for candidate in snapshot.ring.candidates(key):
            if first is None:
                first = candidate
            if candidate.active_connections < cap:
                return candidate
        assert first is not None
        return first


# ---------------------------------------------------------------------------
# 4. Active & Passive Health Checking
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ActiveHealthConfig:
    unhealthy_threshold: int = 3
    healthy_threshold: int = 2
    warmup_duration_ms: int = 0


@dataclass
class _NodeProbeCounters:
    consecutive_successes: int = 0
    consecutive_failures: int = 0


class ActiveHealthChecker:
    """Runs periodic probes with hysteresis thresholds to prevent flapping."""

    def __init__(
        self,
        probe_fn: Callable[[BackendNode], bool],
        config: ActiveHealthConfig = ActiveHealthConfig(),
        clock_ms: Callable[[], int] = lambda: int(time.monotonic() * 1000),
    ) -> None:
        self._probe_fn = probe_fn
        self._config = config
        self._clock_ms = clock_ms
        self._counters: Dict[str, _NodeProbeCounters] = {}
        self._lock = threading.Lock()

    def run_cycle(self, nodes: Sequence[BackendNode]) -> bool:
        """Probe all live nodes; returns True if any node changed health state."""
        now_ms = self._clock_ms()
        changed = False
        for node in nodes:
            if node.state in (HealthState.DRAINING, HealthState.REMOVED):
                continue
            ok = False
            try:
                ok = self._probe_fn(node)
            except Exception:
                ok = False

            with self._lock:
                c = self._counters.setdefault(node.node_id, _NodeProbeCounters())
                if ok:
                    c.consecutive_successes += 1
                    c.consecutive_failures = 0
                    if (
                        node.state == HealthState.UNHEALTHY
                        and c.consecutive_successes >= self._config.healthy_threshold
                    ):
                        target = (
                            HealthState.WARMING_UP
                            if self._config.warmup_duration_ms > 0
                            else HealthState.HEALTHY
                        )
                        if node.transition_state(target, now_ms):
                            node.reset_ejection_backoff()
                            changed = True
                else:
                    c.consecutive_failures += 1
                    c.consecutive_successes = 0
                    if (
                        node.state in (HealthState.HEALTHY, HealthState.WARMING_UP)
                        and c.consecutive_failures >= self._config.unhealthy_threshold
                    ):
                        if node.transition_state(HealthState.UNHEALTHY, now_ms):
                            changed = True
        return changed


@dataclass(frozen=True)
class PassiveOutlierConfig:
    consecutive_errors_to_eject: int = 5
    base_ejection_ms: int = 30_000
    max_ejection_ms: int = 300_000


class PassiveOutlierDetector:
    """Detects gray failures from live response errors and ejects outliers."""

    def __init__(self, config: PassiveOutlierConfig = PassiveOutlierConfig()) -> None:
        self._config = config
        self._consecutive_errors: Dict[str, int] = {}
        self._lock = threading.Lock()

    def record_outcome(self, node: BackendNode, success: bool, now_ms: int) -> bool:
        """Record live request outcome; returns True if ejection state changed."""
        with self._lock:
            if success:
                self._consecutive_errors[node.node_id] = 0
                node.reset_ejection_backoff()
                return False

            count = self._consecutive_errors.get(node.node_id, 0) + 1
            self._consecutive_errors[node.node_id] = count
            if count >= self._config.consecutive_errors_to_eject:
                self._consecutive_errors[node.node_id] = 0
                node.eject(
                    base_ejection_ms=self._config.base_ejection_ms,
                    max_ejection_ms=self._config.max_ejection_ms,
                    now_ms=now_ms,
                )
                return True
            return False


# ---------------------------------------------------------------------------
# 5. Load Balancer Facade (Data Plane + Control Plane Coordination)
# ---------------------------------------------------------------------------

class LoadBalancer:
    """Thread-safe L4/L7 Load Balancer with Copy-on-Write snapshots."""

    def __init__(
        self,
        strategy: RoutingStrategy,
        nodes: Sequence[BackendNode] = (),
        min_healthy_ratio: float = 0.5,
        virtual_nodes: int = 150,
        passive_detector: Optional[PassiveOutlierDetector] = None,
        clock_ms: Callable[[], int] = lambda: int(time.monotonic() * 1000),
    ) -> None:
        self._strategy = strategy
        self._min_healthy_ratio = min_healthy_ratio
        self._virtual_nodes = virtual_nodes
        self._passive_detector = passive_detector or PassiveOutlierDetector()
        self._clock_ms = clock_ms

        self._control_lock = threading.Lock()
        self._nodes: Dict[str, BackendNode] = {n.node_id: n for n in nodes}
        self._snapshot = PoolSnapshot.build(
            list(self._nodes.values()),
            now_ms=self._clock_ms(),
            min_healthy_ratio=self._min_healthy_ratio,
            virtual_nodes=self._virtual_nodes,
        )

    @property
    def snapshot(self) -> PoolSnapshot:
        return self._snapshot

    def refresh_snapshot(self) -> PoolSnapshot:
        now_ms = self._clock_ms()
        with self._control_lock:
            for node in self._nodes.values():
                node.clear_ejection_if_expired(now_ms)
            self._snapshot = PoolSnapshot.build(
                list(self._nodes.values()),
                now_ms=now_ms,
                min_healthy_ratio=self._min_healthy_ratio,
                virtual_nodes=self._virtual_nodes,
            )
            return self._snapshot

    def add_node(self, node: BackendNode) -> None:
        with self._control_lock:
            self._nodes[node.node_id] = node
        self.refresh_snapshot()

    def begin_drain(self, node_id: str) -> None:
        """Transition node to DRAINING: stops new requests while preserving in-flight ones."""
        now_ms = self._clock_ms()
        with self._control_lock:
            node = self._nodes.get(node_id)
            if node is not None:
                node.transition_state(HealthState.DRAINING, now_ms)
        self.refresh_snapshot()

    def finalize_drain(self, node_id: str, force: bool = False) -> bool:
        """Remove a draining node once active connections reach 0 (or timeout forces it)."""
        now_ms = self._clock_ms()
        with self._control_lock:
            node = self._nodes.get(node_id)
            if node is None:
                return True
            if not force and node.active_connections > 0:
                return False
            node.transition_state(HealthState.REMOVED, now_ms)
            del self._nodes[node_id]
        self.refresh_snapshot()
        return True

    def acquire(self, ctx: RequestContext) -> BackendNode:
        snap = self._snapshot  # Lock-free read of immutable snapshot
        node = self._strategy.select(snap, ctx, self._clock_ms())
        node.acquire_connection()
        return node

    def release(self, node: BackendNode, success: bool, latency_ms: float) -> None:
        node.release_connection(latency_ms=latency_ms)
        if self._passive_detector.record_outcome(node, success=success, now_ms=self._clock_ms()):
            self.refresh_snapshot()

    @contextmanager
    def route(self, ctx: RequestContext) -> Iterator[BackendNode]:
        """Context manager ensuring connection release even on upstream exceptions."""
        node = self.acquire(ctx)
        start = self._clock_ms()
        success = True
        try:
            yield node
        except Exception:
            success = False
            raise
        finally:
            elapsed = max(0, self._clock_ms() - start)
            self.release(node, success=success, latency_ms=float(elapsed))


# ---------------------------------------------------------------------------
# 6. Deterministic Unit & Concurrency Self-Tests
# ---------------------------------------------------------------------------

class _FakeClock:
    def __init__(self, start_ms: int = 1_000) -> None:
        self._now = start_ms

    def __call__(self) -> int:
        return self._now

    def advance(self, delta_ms: int) -> None:
        self._now += delta_ms


def run_tests() -> None:
    clock = _FakeClock()

    # 1. Smooth Weighted Round Robin interleaving (5, 1, 1 -> A, A, B, A, C, A, A)
    s1 = BackendNode("A", "10.0.0.1", 8080, base_weight=5)
    s2 = BackendNode("B", "10.0.0.2", 8080, base_weight=1)
    s3 = BackendNode("C", "10.0.0.3", 8080, base_weight=1)
    swrr_lb = LoadBalancer(SmoothWeightedRoundRobinStrategy(), [s1, s2, s3], clock_ms=clock)
    seq = [swrr_lb.acquire(RequestContext(f"r{i}")).node_id for i in range(7)]
    assert seq == ["A", "A", "B", "A", "C", "A", "A"], f"Unexpected SWRR sequence: {seq}"

    # 2. Power of Two Choices (P2C) balances uneven active connections
    n1 = BackendNode("n1", "10.0.0.1", 8080)
    n2 = BackendNode("n2", "10.0.0.2", 8080)
    for _ in range(20):
        n1.acquire_connection()
    p2c_lb = LoadBalancer(P2CLeastConnectionsStrategy(rng=random.Random(42)), [n1, n2], clock_ms=clock)
    picked = [p2c_lb.acquire(RequestContext(f"p{i}")).node_id for i in range(5)]
    assert all(pid == "n2" for pid in picked), f"Expected all P2C picks to favor idle n2, got {picked}"

    # 3. Peak EWMA avoids slow gray-failure backend
    fast = BackendNode("fast", "10.0.1.1", 8080)
    slow = BackendNode("slow", "10.0.1.2", 8080)
    for _ in range(10):
        fast.acquire_connection()
        fast.release_connection(latency_ms=5.0)
        slow.acquire_connection()
        slow.release_connection(latency_ms=500.0)
    ewma_lb = LoadBalancer(PeakEWMAStrategy(rng=random.Random(7)), [fast, slow], clock_ms=clock)
    assert ewma_lb.acquire(RequestContext("ewma")).node_id == "fast"

    # 4. Consistent Hashing + Bounded Load prevents hot-key overload
    ch_nodes = [BackendNode(f"c{i}", f"10.0.2.{i}", 8080) for i in range(4)]
    ch_lb = LoadBalancer(ConsistentHashStrategy(load_bound_factor=1.25), ch_nodes, clock_ms=clock)
    first_choice = ch_lb.acquire(RequestContext("k1", routing_key="viral_user")).node_id
    # Load up `first_choice` so average is ~2.5 and cap is ceil(2.5*1.25)=4 -> next overflows!
    target_node = next(n for n in ch_nodes if n.node_id == first_choice)
    for _ in range(4):
        target_node.acquire_connection()
    spillover = ch_lb.acquire(RequestContext("k2", routing_key="viral_user")).node_id
    assert spillover != first_choice, "Bounded load should spill viral key to next ring node"

    # 5. Active Health Check Hysteresis + Slow Start + Panic Threshold
    probe_results = {"h1": True, "h2": True, "h3": True}
    hc_nodes = [
        BackendNode("h1", "10.0.3.1", 8080, base_weight=10, warmup_duration_ms=10_000),
        BackendNode("h2", "10.0.3.2", 8080, base_weight=10, warmup_duration_ms=10_000),
        BackendNode("h3", "10.0.3.3", 8080, base_weight=10, warmup_duration_ms=10_000),
    ]
    hc_lb = LoadBalancer(RoundRobinStrategy(), hc_nodes, min_healthy_ratio=0.5, clock_ms=clock)
    checker = ActiveHealthChecker(
        probe_fn=lambda n: probe_results[n.node_id],
        config=ActiveHealthConfig(unhealthy_threshold=3, healthy_threshold=2, warmup_duration_ms=10_000),
        clock_ms=clock,
    )

    # Single failure on h1 does NOT eject (hysteresis)
    probe_results["h1"] = False
    assert checker.run_cycle(hc_nodes) is False
    assert hc_nodes[0].state == HealthState.HEALTHY

    # Two more failures eject h1 -> 2/3 (66%) healthy -> NOT panic mode
    assert checker.run_cycle(hc_nodes) is False
    assert checker.run_cycle(hc_nodes) is True
    hc_lb.refresh_snapshot()
    assert hc_nodes[0].state == HealthState.UNHEALTHY
    assert len(hc_lb.snapshot.routable_nodes) == 2
    assert hc_lb.snapshot.panic_mode is False

    # Fail h2 as well -> only 1/3 (33% < 50%) healthy -> PANIC MODE routes across all 3!
    probe_results["h2"] = False
    for _ in range(3):
        checker.run_cycle(hc_nodes)
    hc_lb.refresh_snapshot()
    assert hc_lb.snapshot.panic_mode is True
    assert len(hc_lb.snapshot.routable_nodes) == 3

    # Recover h1 after 2 successes -> enters WARMING_UP with ramped weight (10% -> 100%)
    probe_results["h1"] = True
    probe_results["h2"] = True
    for _ in range(2):
        checker.run_cycle(hc_nodes)
    hc_lb.refresh_snapshot()
    assert hc_lb.snapshot.panic_mode is False
    assert hc_nodes[0].state == HealthState.WARMING_UP
    assert hc_nodes[0].effective_weight(clock()) == 1  # 10% of base_weight=10
    clock.advance(5_000)
    assert hc_nodes[0].effective_weight(clock()) == 5  # 50% at halfway
    clock.advance(5_000)
    assert hc_nodes[0].effective_weight(clock()) == 10
    assert hc_nodes[0].state == HealthState.HEALTHY

    # 6. Passive Outlier Detection + Exponential Backoff Ejection
    p_a = BackendNode("pa", "10.0.4.1", 8080)
    p_b = BackendNode("pb", "10.0.4.2", 8080)
    p_c = BackendNode("pc", "10.0.4.3", 8080)
    passive_lb = LoadBalancer(
        RoundRobinStrategy(),
        [p_a, p_b, p_c],
        passive_detector=PassiveOutlierDetector(
            PassiveOutlierConfig(consecutive_errors_to_eject=3, base_ejection_ms=10_000)
        ),
        clock_ms=clock,
    )
    for _ in range(3):
        p_a.acquire_connection()
        passive_lb.release(p_a, success=False, latency_ms=12.0)
    assert not p_a.is_routable(clock())
    assert len(passive_lb.snapshot.routable_nodes) == 2
    clock.advance(10_001)
    passive_lb.refresh_snapshot()
    assert p_a.is_routable(clock())

    # 7. Graceful Connection Draining
    assert passive_lb.finalize_drain("pb") is True  # 0 active -> immediate remove
    conn_node = BackendNode("pc_live", "10.0.4.4", 8080)
    passive_lb.add_node(conn_node)
    conn_node.acquire_connection()
    passive_lb.begin_drain("pc_live")
    assert conn_node not in passive_lb.snapshot.routable_nodes
    assert passive_lb.finalize_drain("pc_live") is False  # in-flight connection still open
    conn_node.release_connection(latency_ms=5.0)
    assert passive_lb.finalize_drain("pc_live") is True

    # 8. Multi-threaded Concurrency Safety (20 threads x 100 requests)
    conc_nodes = [BackendNode(f"t{i}", f"10.0.5.{i}", 8080, base_weight=i + 1) for i in range(4)]
    conc_lb = LoadBalancer(P2CLeastConnectionsStrategy(), conc_nodes)

    def worker(tid: int) -> None:
        for j in range(100):
            with conc_lb.route(RequestContext(f"{tid}-{j}", routing_key=f"u{j}")):
                pass

    threads = [threading.Thread(target=worker, args=(t,)) for t in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert all(n.active_connections == 0 for n in conc_nodes), "Connection counter leak detected!"
    print(
        "All Load Balancer LLD tests passed "
        "(Smooth WRR, P2C, Peak EWMA, Bounded Consistent Hash, Hysteresis, Panic Mode, Passive Ejection, Draining, 2000 concurrent requests)."
    )


if __name__ == "__main__":
    run_tests()
