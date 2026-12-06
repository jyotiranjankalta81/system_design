"""Low-Level Design (LLD) reference implementation for a Global Multi-Region Application.

Covers the core architectural pillars using Python stdlib only:
1. GeoRouter (`GeoRouter`):
   - Routes requests using regional health, network latency RTT, and GDPR
     data-residency pinning (`EU_STRICT` restricted to EU regions only).
2. Hybrid Logical Clock (`HybridLogicalClock`, `HlcTimestamp`):
   - Maintains causal ordering (`A -> B => hlc(A) < hlc(B)`) across regions
     even when physical wall clocks skew backwards.
3. CRDTs & LWW (`GCounter`, `LwwElementSet`):
   - Deterministic, commutative, idempotent multi-leader conflict resolution.
4. Read-Your-Writes & Multi-Region Replication (`MultiRegionStore`):
   - Returns causal session tokens `(origin_region, seq)` on writes.
   - Serves reads locally when replica `applied_seq >= token.seq`, or transparently
     falls back to the causal origin region when the local replica lags.
   - Enforces GDPR boundary filtering so `EU_STRICT` rows never replicate outside EU.
5. Witness-Backed Split-Brain Prevention (`WitnessCoordinator`):
   - Issues monotonic `fencing_epoch` leases; rejects writes from isolated/zombie
     primaries carrying stale fencing epochs after failover.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Residency Policy, Health & GeoRouter
# ---------------------------------------------------------------------------


class ResidencyPolicy(Enum):
    GLOBAL = "GLOBAL"
    EU_STRICT = "EU_STRICT"


EU_REGIONS: Set[str] = {"eu-central", "eu-west"}


@dataclass
class RegionStatus:
    region_id: str
    healthy: bool = True
    is_eu: bool = False
    rtt_ms_by_client_region: Dict[str, float] = field(default_factory=dict)


@dataclass
class UserRoutingRecord:
    user_id: str
    home_region: str
    residency: ResidencyPolicy = ResidencyPolicy.GLOBAL


@dataclass(frozen=True)
class RouteDecision:
    target_region: str
    reason: str


class GeoRouter:
    """Selects optimal healthy region while strictly enforcing GDPR residency."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._regions: Dict[str, RegionStatus] = {}
        self._users: Dict[str, UserRoutingRecord] = {}

    def register_region(self, status: RegionStatus) -> None:
        with self._lock:
            self._regions[status.region_id] = status

    def set_region_health(self, region_id: str, healthy: bool) -> None:
        with self._lock:
            if region_id not in self._regions:
                raise KeyError(f"Unknown region: {region_id}")
            self._regions[region_id].healthy = healthy

    def register_user(self, record: UserRoutingRecord) -> None:
        with self._lock:
            self._users[record.user_id] = record

    def route(self, user_id: str, client_region: str) -> RouteDecision:
        with self._lock:
            user = self._users.get(user_id)
            candidates = [r for r in self._regions.values() if r.healthy]
            if not candidates:
                raise RuntimeError("No healthy regions available")

            if user is not None and user.residency == ResidencyPolicy.EU_STRICT:
                eu_candidates = [r for r in candidates if r.is_eu or r.region_id in EU_REGIONS]
                if not eu_candidates:
                    raise RuntimeError("No healthy EU region available for EU_STRICT user")
                # Prefer pinned home region if healthy
                for r in eu_candidates:
                    if r.region_id == user.home_region:
                        return RouteDecision(r.region_id, "gdpr_home_pinned")
                best_eu = min(
                    eu_candidates,
                    key=lambda r: r.rtt_ms_by_client_region.get(client_region, 9999.0),
                )
                return RouteDecision(best_eu.region_id, "gdpr_eu_failover")

            best = min(
                candidates,
                key=lambda r: (
                    r.rtt_ms_by_client_region.get(client_region, 9999.0),
                    0 if (user and r.region_id == user.home_region) else 1,
                ),
            )
            return RouteDecision(best.region_id, "lowest_latency_healthy")


# ---------------------------------------------------------------------------
# 2. Hybrid Logical Clock (HLC)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, order=True)
class HlcTimestamp:
    wall_ms: int
    logical: int
    node_id: str


class HybridLogicalClock:
    """Thread-safe Hybrid Logical Clock guaranteeing monotonic causal ordering."""

    def __init__(self, node_id: str, physical_ms_fn: Callable[[], int]):
        self._node_id = node_id
        self._physical_ms = physical_ms_fn
        self._lock = threading.Lock()
        self._last_wall = physical_ms_fn()
        self._logical = 0

    def tick(self) -> HlcTimestamp:
        pt = self._physical_ms()
        with self._lock:
            if pt > self._last_wall:
                self._last_wall = pt
                self._logical = 0
            else:
                self._logical += 1
            return HlcTimestamp(self._last_wall, self._logical, self._node_id)

    def receive(self, remote: HlcTimestamp) -> HlcTimestamp:
        pt = self._physical_ms()
        with self._lock:
            prev_wall = self._last_wall
            new_wall = max(prev_wall, remote.wall_ms, pt)
            if new_wall == prev_wall and new_wall == remote.wall_ms:
                self._logical = max(self._logical, remote.logical) + 1
            elif new_wall == prev_wall:
                self._logical += 1
            elif new_wall == remote.wall_ms:
                self._logical = remote.logical + 1
            else:
                self._logical = 0
            self._last_wall = new_wall
            return HlcTimestamp(self._last_wall, self._logical, self._node_id)


# ---------------------------------------------------------------------------
# 3. CRDTs: G-Counter & LWW-Element-Set
# ---------------------------------------------------------------------------


class GCounter:
    """State-based Grow-Only Counter CRDT (per-region vector)."""

    def __init__(self) -> None:
        self.counts: Dict[str, int] = {}

    def increment(self, region_id: str, delta: int = 1) -> None:
        if delta < 0:
            raise ValueError("G-Counter only supports non-negative increments")
        self.counts[region_id] = self.counts.get(region_id, 0) + delta

    def value(self) -> int:
        return sum(self.counts.values())

    def merge(self, other: GCounter) -> None:
        for region, val in other.counts.items():
            if val > self.counts.get(region, 0):
                self.counts[region] = val

    def clone(self) -> GCounter:
        c = GCounter()
        c.counts = dict(self.counts)
        return c


class LwwElementSet:
    """State-based LWW-Element-Set CRDT with HLC timestamps (add wins on equal HLC)."""

    def __init__(self) -> None:
        self.adds: Dict[str, HlcTimestamp] = {}
        self.removes: Dict[str, HlcTimestamp] = {}

    def add(self, element: str, ts: HlcTimestamp) -> None:
        prev = self.adds.get(element)
        if prev is None or ts > prev:
            self.adds[element] = ts

    def remove(self, element: str, ts: HlcTimestamp) -> None:
        prev = self.removes.get(element)
        if prev is None or ts > prev:
            self.removes[element] = ts

    def merge(self, other: LwwElementSet) -> None:
        for elem, ts in other.adds.items():
            self.add(elem, ts)
        for elem, ts in other.removes.items():
            self.remove(elem, ts)

    def elements(self) -> Set[str]:
        result: Set[str] = set()
        for elem, add_ts in self.adds.items():
            rem_ts = self.removes.get(elem)
            if rem_ts is None or add_ts >= rem_ts:
                result.add(elem)
        return result

    def clone(self) -> LwwElementSet:
        s = LwwElementSet()
        s.adds = dict(self.adds)
        s.removes = dict(self.removes)
        return s


# ---------------------------------------------------------------------------
# 4. Witness Coordinator & Split-Brain Fencing
# ---------------------------------------------------------------------------


class StaleFencingTokenError(Exception):
    pass


@dataclass(frozen=True)
class LeaseResult:
    granted: bool
    primary_region: str
    fencing_epoch: int
    lease_expires_at: float


class WitnessCoordinator:
    """External neutral witness issuing leases with monotonic fencing epochs."""

    def __init__(self, lease_ttl_sec: float = 15.0, clock_fn: Callable[[], float] = lambda: 0.0):
        self._lease_ttl_sec = lease_ttl_sec
        self._clock = clock_fn
        self._lock = threading.Lock()
        self._epoch = 0
        self._primary_region: Optional[str] = None
        self._lease_expires_at = 0.0

    def acquire_or_renew_lease(self, region_id: str) -> LeaseResult:
        now = self._clock()
        with self._lock:
            if self._primary_region is None or now > self._lease_expires_at:
                self._epoch += 1
                self._primary_region = region_id
                self._lease_expires_at = now + self._lease_ttl_sec
                return LeaseResult(True, region_id, self._epoch, self._lease_expires_at)
            if self._primary_region == region_id:
                self._lease_expires_at = now + self._lease_ttl_sec
                return LeaseResult(True, region_id, self._epoch, self._lease_expires_at)
            return LeaseResult(False, self._primary_region, self._epoch, self._lease_expires_at)

    def force_failover(self, new_region_id: str) -> LeaseResult:
        """Promote a new primary and bump epoch to fence off isolated zombie primary."""
        now = self._clock()
        with self._lock:
            self._epoch += 1
            self._primary_region = new_region_id
            self._lease_expires_at = now + self._lease_ttl_sec
            return LeaseResult(True, new_region_id, self._epoch, self._lease_expires_at)

    @property
    def current_epoch(self) -> int:
        with self._lock:
            return self._epoch


# ---------------------------------------------------------------------------
# 5. Multi-Region Store (RYW Session Tokens, CDC Replication, CRDT Merge, Fencing)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CausalToken:
    origin_region: str
    seq: int


@dataclass(frozen=True)
class ReplicationEvent:
    origin_region: str
    seq: int
    key: str
    residency: ResidencyPolicy
    fencing_epoch: int
    hlc: Optional[HlcTimestamp] = None
    lww_value: Optional[object] = None
    crdt_set: Optional[LwwElementSet] = None
    crdt_counter: Optional[GCounter] = None


@dataclass(frozen=True)
class WriteResult:
    key: str
    region: str
    causal_token: CausalToken
    fencing_epoch: int


@dataclass(frozen=True)
class ReadResult:
    key: str
    value: object
    served_by_region: str
    ryw_fallback_used: bool


class RegionReplica:
    """Single regional database node enforcing fencing epochs & RYW sequence tracking."""

    def __init__(self, region_id: str, is_eu: bool, physical_ms_fn: Callable[[], int]):
        self.region_id = region_id
        self.is_eu = is_eu
        self.hlc = HybridLogicalClock(region_id, physical_ms_fn)
        self._lock = threading.Lock()
        self.local_seq: int = 0
        self.applied_seq: Dict[str, int] = {region_id: 0}
        self.highest_fencing_epoch: int = 0

        # Storage maps
        self.lww_kv: Dict[str, Tuple[object, HlcTimestamp]] = {}
        self.crdt_sets: Dict[str, LwwElementSet] = {}
        self.crdt_counters: Dict[str, GCounter] = {}
        self.outbox: List[ReplicationEvent] = []

    def advance_epoch(self, epoch: int) -> None:
        with self._lock:
            if epoch > self.highest_fencing_epoch:
                self.highest_fencing_epoch = epoch

    def _check_epoch(self, epoch: int) -> None:
        if epoch < self.highest_fencing_epoch:
            raise StaleFencingTokenError(
                f"Region {self.region_id} fenced: epoch {epoch} < {self.highest_fencing_epoch}"
            )
        if epoch > self.highest_fencing_epoch:
            self.highest_fencing_epoch = epoch

    def write_lww(
        self, key: str, value: object, fencing_epoch: int, residency: ResidencyPolicy
    ) -> CausalToken:
        with self._lock:
            self._check_epoch(fencing_epoch)
            ts = self.hlc.tick()
            existing = self.lww_kv.get(key)
            if existing is None or ts > existing[1]:
                self.lww_kv[key] = (value, ts)
            self.local_seq += 1
            self.applied_seq[self.region_id] = self.local_seq
            self.outbox.append(
                ReplicationEvent(
                    origin_region=self.region_id,
                    seq=self.local_seq,
                    key=key,
                    residency=residency,
                    fencing_epoch=fencing_epoch,
                    hlc=ts,
                    lww_value=value,
                )
            )
            return CausalToken(self.region_id, self.local_seq)

    def crdt_set_op(
        self, key: str, element: str, op: str, fencing_epoch: int, residency: ResidencyPolicy
    ) -> CausalToken:
        with self._lock:
            self._check_epoch(fencing_epoch)
            ts = self.hlc.tick()
            s = self.crdt_sets.setdefault(key, LwwElementSet())
            if op == "add":
                s.add(element, ts)
            elif op == "remove":
                s.remove(element, ts)
            else:
                raise ValueError(f"Unsupported set op: {op}")
            self.local_seq += 1
            self.applied_seq[self.region_id] = self.local_seq
            self.outbox.append(
                ReplicationEvent(
                    origin_region=self.region_id,
                    seq=self.local_seq,
                    key=key,
                    residency=residency,
                    fencing_epoch=fencing_epoch,
                    hlc=ts,
                    crdt_set=s.clone(),
                )
            )
            return CausalToken(self.region_id, self.local_seq)

    def crdt_counter_inc(
        self, key: str, delta: int, fencing_epoch: int, residency: ResidencyPolicy
    ) -> CausalToken:
        with self._lock:
            self._check_epoch(fencing_epoch)
            self.hlc.tick()
            c = self.crdt_counters.setdefault(key, GCounter())
            c.increment(self.region_id, delta)
            self.local_seq += 1
            self.applied_seq[self.region_id] = self.local_seq
            self.outbox.append(
                ReplicationEvent(
                    origin_region=self.region_id,
                    seq=self.local_seq,
                    key=key,
                    residency=residency,
                    fencing_epoch=fencing_epoch,
                    crdt_counter=c.clone(),
                )
            )
            return CausalToken(self.region_id, self.local_seq)

    def apply_replicated(self, ev: ReplicationEvent) -> bool:
        """Apply incoming CDC event; returns False if GDPR policy or fencing blocks it."""
        if ev.residency == ResidencyPolicy.EU_STRICT and not self.is_eu:
            return False
        with self._lock:
            if ev.fencing_epoch < self.highest_fencing_epoch:
                return False
            if ev.fencing_epoch > self.highest_fencing_epoch:
                self.highest_fencing_epoch = ev.fencing_epoch
            if ev.hlc is not None:
                self.hlc.receive(ev.hlc)
            if ev.hlc is not None and ev.lww_value is not None:
                existing = self.lww_kv.get(ev.key)
                if existing is None or ev.hlc > existing[1]:
                    self.lww_kv[ev.key] = (ev.lww_value, ev.hlc)
            if ev.crdt_set is not None:
                target_set = self.crdt_sets.setdefault(ev.key, LwwElementSet())
                target_set.merge(ev.crdt_set)
            if ev.crdt_counter is not None:
                target_cnt = self.crdt_counters.setdefault(ev.key, GCounter())
                target_cnt.merge(ev.crdt_counter)

            prev_seq = self.applied_seq.get(ev.origin_region, 0)
            if ev.seq > prev_seq:
                self.applied_seq[ev.origin_region] = ev.seq
            return True

    def has_caught_up(self, token: Optional[CausalToken]) -> bool:
        if token is None:
            return True
        with self._lock:
            return self.applied_seq.get(token.origin_region, 0) >= token.seq

    def read_value(self, key: str) -> object:
        with self._lock:
            if key in self.lww_kv:
                return self.lww_kv[key][0]
            if key in self.crdt_sets:
                return self.crdt_sets[key].elements()
            if key in self.crdt_counters:
                return self.crdt_counters[key].value()
            return None


class MultiRegionStore:
    """Coordinates writes, RYW reads, CDC replication, and witness-fenced failover."""

    def __init__(self, witness: WitnessCoordinator):
        self.witness = witness
        self.replicas: Dict[str, RegionReplica] = {}
        self._outbox_cursors: Dict[str, int] = {}
        self._partitioned_links: Set[Tuple[str, str]] = set()

    def add_replica(self, replica: RegionReplica) -> None:
        self.replicas[replica.region_id] = replica
        self._outbox_cursors[replica.region_id] = 0

    def set_link_partition(self, reg_a: str, reg_b: str, partitioned: bool) -> None:
        pair_ab = (reg_a, reg_b)
        pair_ba = (reg_b, reg_a)
        if partitioned:
            self._partitioned_links.add(pair_ab)
            self._partitioned_links.add(pair_ba)
        else:
            self._partitioned_links.discard(pair_ab)
            self._partitioned_links.discard(pair_ba)

    def _authorize_fenced_write(self, region_id: str, claimed_epoch: int) -> None:
        # Storage / Witness check: if cluster epoch advanced past claimed_epoch, reject zombie!
        current = self.witness.current_epoch
        if claimed_epoch < current:
            self.replicas[region_id].advance_epoch(current)
            raise StaleFencingTokenError(
                f"Zombie primary write rejected on {region_id}: epoch {claimed_epoch} < witness {current}"
            )

    def write_lww(
        self,
        region_id: str,
        key: str,
        value: object,
        fencing_epoch: int,
        residency: ResidencyPolicy = ResidencyPolicy.GLOBAL,
    ) -> WriteResult:
        self._authorize_fenced_write(region_id, fencing_epoch)
        tok = self.replicas[region_id].write_lww(key, value, fencing_epoch, residency)
        return WriteResult(key, region_id, tok, fencing_epoch)

    def crdt_set_op(
        self,
        region_id: str,
        key: str,
        element: str,
        op: str,
        fencing_epoch: int,
        residency: ResidencyPolicy = ResidencyPolicy.GLOBAL,
    ) -> WriteResult:
        self._authorize_fenced_write(region_id, fencing_epoch)
        tok = self.replicas[region_id].crdt_set_op(key, element, op, fencing_epoch, residency)
        return WriteResult(key, region_id, tok, fencing_epoch)

    def crdt_counter_inc(
        self,
        region_id: str,
        key: str,
        delta: int,
        fencing_epoch: int,
        residency: ResidencyPolicy = ResidencyPolicy.GLOBAL,
    ) -> WriteResult:
        self._authorize_fenced_write(region_id, fencing_epoch)
        tok = self.replicas[region_id].crdt_counter_inc(key, delta, fencing_epoch, residency)
        return WriteResult(key, region_id, tok, fencing_epoch)

    def read_with_ryw(
        self, preferred_region: str, key: str, causal_token: Optional[CausalToken] = None
    ) -> ReadResult:
        local = self.replicas[preferred_region]
        if local.has_caught_up(causal_token):
            return ReadResult(key, local.read_value(key), preferred_region, ryw_fallback_used=False)

        # Replica lagging behind caller's causal token -> fallback to origin region!
        assert causal_token is not None
        origin = self.replicas[causal_token.origin_region]
        return ReadResult(key, origin.read_value(key), origin.region_id, ryw_fallback_used=True)

    def replicate_all(self) -> int:
        """Pump pending CDC events across non-partitioned links (GDPR-filtered)."""
        delivered = 0
        for src_id, src_rep in self.replicas.items():
            cursor = self._outbox_cursors[src_id]
            pending = src_rep.outbox[cursor:]
            for ev in pending:
                for dst_id, dst_rep in self.replicas.items():
                    if dst_id == src_id:
                        continue
                    if (src_id, dst_id) in self._partitioned_links:
                        continue
                    if dst_rep.apply_replicated(ev):
                        delivered += 1
            self._outbox_cursors[src_id] = len(src_rep.outbox)
        return delivered


# ---------------------------------------------------------------------------
# 6. Runnable Self-Tests
# ---------------------------------------------------------------------------


def run_tests() -> None:
    now_sec = [1_700_000_000.0]
    clock_skew_ms = {"us-east": 0, "eu-central": -250, "ap-south": 40}

    def sec_clock() -> float:
        return now_sec[0]

    def make_ms_clock(region: str) -> Callable[[], int]:
        return lambda: int(now_sec[0] * 1000) + clock_skew_ms[region]

    # 1. GeoRouter tests (Latency + Health + GDPR EU_STRICT pinning)
    router = GeoRouter()
    router.register_region(
        RegionStatus("us-east", healthy=True, is_eu=False, rtt_ms_by_client_region={"us": 15, "eu": 85, "ap": 190})
    )
    router.register_region(
        RegionStatus("eu-central", healthy=True, is_eu=True, rtt_ms_by_client_region={"us": 85, "eu": 12, "ap": 135})
    )
    router.register_region(
        RegionStatus("eu-west", healthy=True, is_eu=True, rtt_ms_by_client_region={"us": 78, "eu": 22, "ap": 145})
    )
    router.register_region(
        RegionStatus("ap-south", healthy=True, is_eu=False, rtt_ms_by_client_region={"us": 190, "eu": 135, "ap": 18})
    )
    router.register_user(UserRoutingRecord("usr_global", home_region="us-east", residency=ResidencyPolicy.GLOBAL))
    router.register_user(UserRoutingRecord("usr_eu", home_region="eu-central", residency=ResidencyPolicy.EU_STRICT))

    # Global user routes to nearest healthy region
    assert router.route("usr_global", "ap").target_region == "ap-south"
    # EU_STRICT user traveling in US stays pinned to EU!
    eu_dec = router.route("usr_eu", "us")
    assert eu_dec.target_region == "eu-central" and eu_dec.reason == "gdpr_home_pinned"
    # If eu-central dies, EU_STRICT user fails over ONLY to eu-west (never us-east!)
    router.set_region_health("eu-central", False)
    eu_failover = router.route("usr_eu", "us")
    assert eu_failover.target_region == "eu-west" and eu_failover.reason == "gdpr_eu_failover"
    router.set_region_health("eu-central", True)

    # 2. MultiRegionStore + Read-Your-Writes + GDPR CDC Isolation
    witness = WitnessCoordinator(lease_ttl_sec=15.0, clock_fn=sec_clock)
    lease_us = witness.acquire_or_renew_lease("us-east")
    assert lease_us.granted and lease_us.fencing_epoch == 1

    store = MultiRegionStore(witness)
    for rid, is_eu in [("us-east", False), ("eu-central", True), ("eu-west", True), ("ap-south", False)]:
        store.add_replica(RegionReplica(rid, is_eu=is_eu, physical_ms_fn=make_ms_clock(rid)))

    # Write in us-east -> read in ap-south BEFORE replication runs -> RYW falls back to us-east!
    w1 = store.write_lww("us-east", "profile:usr_global", {"bio": "Staff Eng"}, fencing_epoch=lease_us.fencing_epoch)
    stale_avoided = store.read_with_ryw("ap-south", "profile:usr_global", causal_token=w1.causal_token)
    assert stale_avoided.value == {"bio": "Staff Eng"}
    assert stale_avoided.served_by_region == "us-east"
    assert stale_avoided.ryw_fallback_used is True

    # Run CDC replication -> ap-south now serves locally!
    store.replicate_all()
    local_read = store.read_with_ryw("ap-south", "profile:usr_global", causal_token=w1.causal_token)
    assert local_read.value == {"bio": "Staff Eng"}
    assert local_read.served_by_region == "ap-south"
    assert local_read.ryw_fallback_used is False

    # GDPR EU_STRICT write in eu-central replicates to eu-west, NEVER to us-east or ap-south
    store.write_lww(
        "eu-central",
        "pii:usr_eu",
        {"email": "hans@eu.example"},
        fencing_epoch=lease_us.fencing_epoch,
        residency=ResidencyPolicy.EU_STRICT,
    )
    store.replicate_all()
    assert store.replicas["eu-west"].read_value("pii:usr_eu") == {"email": "hans@eu.example"}
    assert store.replicas["us-east"].read_value("pii:usr_eu") is None
    assert store.replicas["ap-south"].read_value("pii:usr_eu") is None

    # 3. HLC Causal Ordering (Even with -250ms clock skew!) + Multi-Leader CRDT Convergence
    now_sec[0] += 1.0
    # us-east writes first, then eu-central (whose physical clock is 250ms behind!) receives causal state & updates
    r_us = store.write_lww("us-east", "doc:title", "v1", fencing_epoch=lease_us.fencing_epoch)
    store.replicate_all()
    r_eu = store.write_lww("eu-central", "doc:title", "v2_newer_causal", fencing_epoch=lease_us.fencing_epoch)
    store.replicate_all()
    # Even though eu-central physical clock is -250ms behind, HLC guarantees v2 > v1!
    assert store.replicas["us-east"].read_value("doc:title") == "v2_newer_causal"
    assert store.replicas["ap-south"].read_value("doc:title") == "v2_newer_causal"
    assert r_us.causal_token.seq >= 1 and r_eu.causal_token.seq >= 1

    # Concurrent multi-leader CRDT Cart & Counter updates converge identically in all regions
    store.crdt_set_op("us-east", "cart:42", "sku_laptop", "add", fencing_epoch=lease_us.fencing_epoch)
    store.crdt_set_op("ap-south", "cart:42", "sku_mouse", "add", fencing_epoch=lease_us.fencing_epoch)
    store.crdt_counter_inc("us-east", "likes:post_9", 5, fencing_epoch=lease_us.fencing_epoch)
    store.crdt_counter_inc("ap-south", "likes:post_9", 3, fencing_epoch=lease_us.fencing_epoch)
    store.replicate_all()

    for rid in ["us-east", "eu-central", "ap-south"]:
        assert store.replicas[rid].read_value("cart:42") == {"sku_laptop", "sku_mouse"}
        assert store.replicas[rid].read_value("likes:post_9") == 8

    # 4. Split-Brain Prevention: Network Partition + Witness Failover + Zombie Primary Fenced!
    store.set_link_partition("us-east", "ap-south", True)
    store.set_link_partition("us-east", "eu-central", True)

    # Witness promotes ap-south with bumped fencing epoch = 2
    lease_ap = witness.force_failover("ap-south")
    assert lease_ap.fencing_epoch == 2 and lease_ap.primary_region == "ap-south"

    # Isolated zombie primary in us-east tries to accept a write with stale epoch 1 -> REJECTED!
    try:
        store.write_lww("us-east", "order:999", "zombie_write", fencing_epoch=lease_us.fencing_epoch)
        raise AssertionError("Expected StaleFencingTokenError on zombie primary")
    except StaleFencingTokenError:
        pass

    # New primary in ap-south writes cleanly with epoch 2
    store.write_lww("ap-south", "order:999", "valid_failover_write", fencing_epoch=lease_ap.fencing_epoch)

    # Partition heals -> failback reconciliation replicates epoch 2 state to us-east and fences us-east
    store.set_link_partition("us-east", "ap-south", False)
    store.set_link_partition("us-east", "eu-central", False)
    store.replicate_all()
    assert store.replicas["us-east"].read_value("order:999") == "valid_failover_write"
    assert store.replicas["us-east"].highest_fencing_epoch == 2

    print(
        "All Global Multi-Region Application LLD tests passed "
        "(GeoRouter + GDPR Pinning, RYW Causal Token Fallback, HLC Clock-Skew Immunity, "
        "CRDT Multi-Leader Merge, and Witness-Fenced Split-Brain Prevention)."
    )


if __name__ == "__main__":
    run_tests()
