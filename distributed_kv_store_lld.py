"""Low-Level Design (LLD) reference implementation for a Distributed Key-Value Store.

Demonstrates Dynamo / Cassandra-style distributed architecture:
- Consistent Hashing Ring with Virtual Nodes (vnodes) & AZ-aware replica placement
- Vector Clocks (causal ordering + concurrent sibling detection) & LWW ConflictResolver Strategy
- LSM-inspired local StorageEngine (WAL + MemTable + SSTable flush & compaction + Tombstones)
- Tunable Quorum Coordinator (N, W, R) with concurrent replica fan-out
- Sloppy Quorum + Hinted Handoff for high write availability during node outages
- Read Repair (opportunistic healing) & Merkle Tree Anti-Entropy (background cold-key sync)
- Striped locking (64 stripes) for contention-free per-key thread safety
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
from abc import ABC, abstractmethod
from bisect import bisect_left
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Domain Models, Exceptions & Causal Versioning (Vector Clock)
# ---------------------------------------------------------------------------

class CausalOrder(Enum):
    BEFORE = "BEFORE"          # self strictly precedes other
    AFTER = "AFTER"            # self strictly dominates other
    EQUAL = "EQUAL"            # identical clocks
    CONCURRENT = "CONCURRENT"  # conflict: neither dominates


class NodeStatus(Enum):
    ALIVE = "ALIVE"
    SUSPECT = "SUSPECT"
    DEAD = "DEAD"


class QuorumNotMetError(RuntimeError):
    """Raised when fewer than W (or R) healthy replicas respond."""


class VectorClock:
    """Immutable logical vector clock tracking causal history per coordinator/node."""

    def __init__(self, entries: Optional[Dict[str, int]] = None) -> None:
        self._entries: Dict[str, int] = dict(entries) if entries else {}

    @property
    def entries(self) -> Dict[str, int]:
        return dict(self._entries)

    def increment(self, node_id: str) -> VectorClock:
        updated = dict(self._entries)
        updated[node_id] = updated.get(node_id, 0) + 1
        return VectorClock(updated)

    def merge(self, other: VectorClock) -> VectorClock:
        merged = dict(self._entries)
        for node_id, counter in other._entries.items():
            merged[node_id] = max(merged.get(node_id, 0), counter)
        return VectorClock(merged)

    def compare(self, other: VectorClock) -> CausalOrder:
        all_keys = set(self._entries.keys()) | set(other._entries.keys())
        self_greater = False
        other_greater = False
        for k in all_keys:
            v1 = self._entries.get(k, 0)
            v2 = other._entries.get(k, 0)
            if v1 > v2:
                self_greater = True
            elif v2 > v1:
                other_greater = True

        if not self_greater and not other_greater:
            return CausalOrder.EQUAL
        if self_greater and not other_greater:
            return CausalOrder.AFTER
        if other_greater and not self_greater:
            return CausalOrder.BEFORE
        return CausalOrder.CONCURRENT

    def canonical(self) -> str:
        return json.dumps(self._entries, sort_keys=True)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, VectorClock):
            return False
        return self.compare(other) == CausalOrder.EQUAL

    def __repr__(self) -> str:
        return f"VectorClock({self._entries})"


@dataclass(frozen=True)
class VersionedValue:
    """Stored record supporting values, tombstones, causal clock, and wall-clock ts."""

    value: Any
    clock: VectorClock
    timestamp_ms: int
    tombstone: bool = False

    def digest(self) -> str:
        payload = {
            "value": None if self.tombstone else self.value,
            "tombstone": self.tombstone,
            "clock": self.clock.entries,
            "ts": self.timestamp_ms,
        }
        return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


@dataclass(frozen=True)
class GetResult:
    key: str
    values: Tuple[Any, ...]
    context: VectorClock
    is_deleted: bool
    repaired_nodes: Tuple[str, ...] = ()


@dataclass(frozen=True)
class PutResult:
    key: str
    context: VectorClock
    acked_nodes: Tuple[str, ...]
    hinted_nodes: Tuple[str, ...] = ()


# ---------------------------------------------------------------------------
# 2. Conflict Resolution Strategy (Vector Clock Siblings vs LWW)
# ---------------------------------------------------------------------------

class ConflictResolver(ABC):
    """Strategy interface for reconciling multiple versions of the same key."""

    @abstractmethod
    def resolve(self, versions: Iterable[VersionedValue]) -> List[VersionedValue]:
        """Return minimal list of winning/non-dominated versions."""


class VectorClockResolver(ConflictResolver):
    """Drops causally dominated versions and preserves concurrent siblings."""

    def resolve(self, versions: Iterable[VersionedValue]) -> List[VersionedValue]:
        survivors: List[VersionedValue] = []
        for candidate in versions:
            dominated = False
            next_survivors: List[VersionedValue] = []
            for existing in survivors:
                order = candidate.clock.compare(existing.clock)
                if order == CausalOrder.BEFORE:
                    dominated = True
                    next_survivors.append(existing)
                elif order == CausalOrder.EQUAL:
                    # Identical clock: break tie deterministically by timestamp/tombstone
                    if (candidate.timestamp_ms, candidate.tombstone) <= (
                        existing.timestamp_ms,
                        existing.tombstone,
                    ):
                        dominated = True
                        next_survivors.append(existing)
                elif order == CausalOrder.AFTER:
                    # candidate dominates existing -> drop existing
                    continue
                else:
                    # CONCURRENT -> keep both as siblings
                    next_survivors.append(existing)
            if not dominated:
                next_survivors.append(candidate)
            survivors = next_survivors
        return survivors


class LWWResolver(ConflictResolver):
    """Last-Write-Wins strategy using timestamp_ms (simpler, risks clock-skew loss)."""

    def resolve(self, versions: Iterable[VersionedValue]) -> List[VersionedValue]:
        best: Optional[VersionedValue] = None
        for v in versions:
            if best is None or (v.timestamp_ms, v.clock.canonical()) > (
                best.timestamp_ms,
                best.clock.canonical(),
            ):
                best = v
        return [best] if best is not None else []


# ---------------------------------------------------------------------------
# 3. Partitioning: Consistent Hashing Ring with Vnodes & AZ Awareness
# ---------------------------------------------------------------------------

def _hash64(value: str) -> int:
    digest = hashlib.md5(value.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], byteorder="big", signed=False)


@dataclass(frozen=True)
class _RingSnapshot:
    positions: Tuple[int, ...]
    owners: Tuple[str, ...]


class ConsistentHashRing:
    """Thread-safe Consistent Hash Ring with virtual nodes and AZ-aware replica selection."""

    def __init__(self, vnodes_per_node: int = 64) -> None:
        if vnodes_per_node <= 0:
            raise ValueError("vnodes_per_node must be positive")
        self._vnodes_per_node = vnodes_per_node
        self._lock = threading.Lock()
        self._nodes_az: Dict[str, str] = {}
        self._node_weights: Dict[str, int] = {}
        self._snapshot = _RingSnapshot(positions=(), owners=())

    def add_node(self, node_id: str, az: str = "az-1", weight: int = 1) -> None:
        with self._lock:
            self._nodes_az[node_id] = az
            self._node_weights[node_id] = max(1, weight)
            self._rebuild_snapshot()

    def remove_node(self, node_id: str) -> None:
        with self._lock:
            self._nodes_az.pop(node_id, None)
            self._node_weights.pop(node_id, None)
            self._rebuild_snapshot()

    def _rebuild_snapshot(self) -> None:
        points: List[Tuple[int, str]] = []
        for node_id, weight in self._node_weights.items():
            total_vnodes = self._vnodes_per_node * weight
            for idx in range(total_vnodes):
                pos = _hash64(f"{node_id}#vn{idx}")
                points.append((pos, node_id))
        points.sort(key=lambda item: item[0])
        self._snapshot = _RingSnapshot(
            positions=tuple(p for p, _ in points),
            owners=tuple(o for _, o in points),
        )

    def get_preference_list(
        self,
        key: str,
        n: int,
        eligible_nodes: Optional[Set[str]] = None,
        prefer_distinct_az: bool = True,
    ) -> List[str]:
        """Walk clockwise from hash(key) to return up to `n` distinct physical nodes."""
        snap = self._snapshot
        if not snap.positions or n <= 0:
            return []

        key_hash = _hash64(key)
        start_idx = bisect_left(snap.positions, key_hash)
        total = len(snap.positions)

        selected: List[str] = []
        seen_nodes: Set[str] = set()
        seen_azs: Set[str] = set()
        fallback_same_az: List[str] = []

        for offset in range(total):
            node_id = snap.owners[(start_idx + offset) % total]
            if eligible_nodes is not None and node_id not in eligible_nodes:
                continue
            if node_id in seen_nodes:
                continue

            az = self._nodes_az.get(node_id, "default")
            if prefer_distinct_az and az in seen_azs:
                seen_nodes.add(node_id)
                fallback_same_az.append(node_id)
                continue

            seen_nodes.add(node_id)
            seen_azs.add(az)
            selected.append(node_id)
            if len(selected) == n:
                return selected

        # If fewer than `n` distinct AZs exist, top up with distinct physical nodes
        for node_id in fallback_same_az:
            if len(selected) == n:
                break
            selected.append(node_id)
        return selected


# ---------------------------------------------------------------------------
# 4. Anti-Entropy: Merkle Tree for O(log K) Replica Diffing
# ---------------------------------------------------------------------------

class _MerkleNode:
    def __init__(
        self,
        digest: str,
        left: Optional[_MerkleNode] = None,
        right: Optional[_MerkleNode] = None,
        key: Optional[str] = None,
    ) -> None:
        self.digest = digest
        self.left = left
        self.right = right
        self.key = key


class MerkleTree:
    """Binary hash tree over sorted keys to quickly detect divergent keys between replicas."""

    def __init__(self, key_digests: Dict[str, str]) -> None:
        self._key_digests = dict(sorted(key_digests.items()))
        self._root = self._build(list(self._key_digests.items()))

    @property
    def root_hash(self) -> str:
        return self._root.digest if self._root else ""

    def _build(self, items: List[Tuple[str, str]]) -> Optional[_MerkleNode]:
        if not items:
            return None
        if len(items) == 1:
            k, val_hash = items[0]
            leaf_digest = hashlib.sha256(f"{k}:{val_hash}".encode()).hexdigest()
            return _MerkleNode(digest=leaf_digest, key=k)

        mid = len(items) // 2
        left = self._build(items[:mid])
        right = self._build(items[mid:])
        left_d = left.digest if left else ""
        right_d = right.digest if right else ""
        parent_digest = hashlib.sha256(f"{left_d}|{right_d}".encode()).hexdigest()
        return _MerkleNode(digest=parent_digest, left=left, right=right)

    def diff(self, other: MerkleTree) -> Set[str]:
        """Return set of keys that differ between two Merkle trees."""
        if self.root_hash == other.root_hash:
            return set()

        # If key sets differ structurally, traverse & also compare leaf key sets
        divergent: Set[str] = set()
        self._diff_nodes(self._root, other._root, divergent)
        return divergent

    def _diff_nodes(
        self,
        n1: Optional[_MerkleNode],
        n2: Optional[_MerkleNode],
        out: Set[str],
    ) -> None:
        if n1 is None and n2 is None:
            return
        if n1 is None:
            self._collect_keys(n2, out)
            return
        if n2 is None:
            self._collect_keys(n1, out)
            return
        if n1.digest == n2.digest:
            return

        # Leaf mismatch or mismatched leaf vs internal subtree
        if n1.key is not None or n2.key is not None:
            self._collect_keys(n1, out)
            self._collect_keys(n2, out)
            return

        self._diff_nodes(n1.left, n2.left, out)
        self._diff_nodes(n1.right, n2.right, out)

    def _collect_keys(self, node: Optional[_MerkleNode], out: Set[str]) -> None:
        if node is None:
            return
        if node.key is not None:
            out.add(node.key)
            return
        self._collect_keys(node.left, out)
        self._collect_keys(node.right, out)


# ---------------------------------------------------------------------------
# 5. Local Storage Engine (LSM-Inspired: WAL + MemTable + SSTables)
# ---------------------------------------------------------------------------

class _StripedLock:
    def __init__(self, stripes: int = 64) -> None:
        self._locks = [threading.Lock() for _ in range(stripes)]

    def lock_for(self, key: str) -> threading.Lock:
        return self._locks[_hash64(key) % len(self._locks)]


class StorageEngine(ABC):
    @abstractmethod
    def get(self, key: str) -> List[VersionedValue]:
        """Return all stored surviving versions (values or tombstones) for `key`."""

    @abstractmethod
    def put(self, key: str, record: VersionedValue) -> None:
        """Persist `record` durably and reconcile against existing versions for `key`."""

    @abstractmethod
    def snapshot_digests(self, keys: Optional[Iterable[str]] = None) -> Dict[str, str]:
        """Return {key: combined_versions_digest} for Merkle tree anti-entropy."""


class LsmStorageEngine(StorageEngine):
    """Thread-safe LSM-inspired local engine: WAL -> MemTable -> Immutable SSTables."""

    def __init__(self, resolver: ConflictResolver, memtable_flush_limit: int = 32) -> None:
        self._resolver = resolver
        self._memtable_flush_limit = memtable_flush_limit
        self._striped_lock = _StripedLock(stripes=64)
        self._flush_lock = threading.Lock()
        self._wal: List[Tuple[str, VersionedValue]] = []
        self._memtable: Dict[str, List[VersionedValue]] = {}
        self._sstables: List[Dict[str, List[VersionedValue]]] = []  # newest last

    def get(self, key: str) -> List[VersionedValue]:
        with self._striped_lock.lock_for(key):
            collected: List[VersionedValue] = []
            with self._flush_lock:
                if key in self._memtable:
                    collected.extend(self._memtable[key])
                for sst in reversed(self._sstables):
                    if key in sst:
                        collected.extend(sst[key])
            return self._resolver.resolve(collected)

    def put(self, key: str, record: VersionedValue) -> None:
        with self._striped_lock.lock_for(key):
            with self._flush_lock:
                # 1. Append to WAL for crash durability
                self._wal.append((key, record))

                # 2. Merge with existing versions in MemTable + SSTables
                existing = list(self._memtable.get(key, ()))
                for sst in reversed(self._sstables):
                    if key in sst:
                        existing.extend(sst[key])
                existing.append(record)
                self._memtable[key] = self._resolver.resolve(existing)

                # 3. Flush MemTable -> SSTable when capacity threshold reached
                if len(self._memtable) >= self._memtable_flush_limit:
                    self._flush_locked()

    def _flush_locked(self) -> None:
        if not self._memtable:
            return
        frozen = {k: list(v) for k, v in sorted(self._memtable.items())}
        self._sstables.append(frozen)
        self._memtable.clear()
        self._wal.clear()
        if len(self._sstables) >= 4:
            self._compact_locked()

    def _compact_locked(self) -> None:
        merged: Dict[str, List[VersionedValue]] = defaultdict(list)
        for sst in self._sstables:
            for k, versions in sst.items():
                merged[k].extend(versions)
        compacted = {k: self._resolver.resolve(vs) for k, vs in sorted(merged.items())}
        self._sstables = [compacted]

    def snapshot_digests(self, keys: Optional[Iterable[str]] = None) -> Dict[str, str]:
        with self._flush_lock:
            all_keys: Set[str] = set(self._memtable.keys())
            for sst in self._sstables:
                all_keys.update(sst.keys())
            if keys is not None:
                all_keys &= set(keys)

            digests: Dict[str, str] = {}
            for k in sorted(all_keys):
                collected: List[VersionedValue] = list(self._memtable.get(k, ()))
                for sst in self._sstables:
                    if k in sst:
                        collected.extend(sst[k])
                resolved = self._resolver.resolve(collected)
                combined = "|".join(sorted(v.digest() for v in resolved))
                digests[k] = hashlib.sha256(combined.encode()).hexdigest()
            return digests

    @property
    def sstable_count(self) -> int:
        with self._flush_lock:
            return len(self._sstables)


# ---------------------------------------------------------------------------
# 6. Membership / Gossip Status & StorageNode (with Hinted Handoff Queue)
# ---------------------------------------------------------------------------

class MembershipService:
    """Tracks cluster node health (simulating Gossip + Phi Accrual Failure Detector)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._statuses: Dict[str, NodeStatus] = {}

    def register(self, node_id: str, status: NodeStatus = NodeStatus.ALIVE) -> None:
        with self._lock:
            self._statuses[node_id] = status

    def set_status(self, node_id: str, status: NodeStatus) -> None:
        with self._lock:
            self._statuses[node_id] = status

    def is_alive(self, node_id: str) -> bool:
        with self._lock:
            return self._statuses.get(node_id) == NodeStatus.ALIVE

    def alive_nodes(self) -> Set[str]:
        with self._lock:
            return {nid for nid, st in self._statuses.items() if st == NodeStatus.ALIVE}


class StorageNode:
    """Physical storage node owning an LSM engine and a Hinted Handoff queue."""

    def __init__(
        self,
        node_id: str,
        az: str,
        engine: StorageEngine,
    ) -> None:
        self.node_id = node_id
        self.az = az
        self.engine = engine
        self._hint_lock = threading.Lock()
        self._hints: Dict[str, List[Tuple[str, VersionedValue]]] = defaultdict(list)

    def local_get(self, key: str) -> List[VersionedValue]:
        return self.engine.get(key)

    def local_put(self, key: str, record: VersionedValue) -> None:
        self.engine.put(key, record)

    def store_hint(self, target_node_id: str, key: str, record: VersionedValue) -> None:
        with self._hint_lock:
            self._hints[target_node_id].append((key, record))

    def drain_hints_for(self, target_node_id: str) -> List[Tuple[str, VersionedValue]]:
        with self._hint_lock:
            return self._hints.pop(target_node_id, [])

    def pending_hint_targets(self) -> List[str]:
        with self._hint_lock:
            return [nid for nid, items in self._hints.items() if items]


# ---------------------------------------------------------------------------
# 7. Coordinator & Distributed KV Cluster Facade
# ---------------------------------------------------------------------------

class Coordinator:
    """Stateless request coordinator implementing Quorum, Sloppy Quorum, and Read Repair."""

    def __init__(
        self,
        coordinator_id: str,
        ring: ConsistentHashRing,
        nodes: Dict[str, StorageNode],
        membership: MembershipService,
        resolver: ConflictResolver,
        clock_ms: Callable[[], int] = lambda: int(time.time() * 1000),
    ) -> None:
        self.coordinator_id = coordinator_id
        self._ring = ring
        self._nodes = nodes
        self._membership = membership
        self._resolver = resolver
        self._clock_ms = clock_ms
        self._executor = ThreadPoolExecutor(max_workers=16)

    def put(
        self,
        key: str,
        value: Any,
        context: Optional[VectorClock] = None,
        w: int = 2,
        n: int = 3,
        sloppy_quorum: bool = True,
        tombstone: bool = False,
    ) -> PutResult:
        if w <= 0 or w > n:
            raise ValueError(f"Invalid quorum w={w} for n={n}")

        base_clock = context if context is not None else VectorClock()
        new_clock = base_clock.increment(self.coordinator_id)
        record = VersionedValue(
            value=None if tombstone else value,
            clock=new_clock,
            timestamp_ms=self._clock_ms(),
            tombstone=tombstone,
        )

        # Primary preference list of N nodes
        primary_targets = self._ring.get_preference_list(key, n=n)
        if len(primary_targets) < w:
            raise QuorumNotMetError(f"Only {len(primary_targets)} nodes in ring, need W={w}")

        alive = self._membership.alive_nodes()
        acked: List[str] = []
        hinted: List[str] = []
        down_targets: List[str] = []

        # Submit writes to alive primary replicas in parallel
        futures = {}
        for target_id in primary_targets:
            if target_id in alive:
                node = self._nodes[target_id]
                futures[self._executor.submit(node.local_put, key, record)] = target_id
            else:
                down_targets.append(target_id)

        for fut in as_completed(futures):
            target_id = futures[fut]
            try:
                fut.result()
                acked.append(target_id)
            except Exception:
                down_targets.append(target_id)

        # Sloppy Quorum: route missed replicas to next healthy fallback nodes with hints
        if len(acked) < w and sloppy_quorum and down_targets:
            fallback_candidates = self._ring.get_preference_list(
                key, n=len(self._nodes), eligible_nodes=alive, prefer_distinct_az=False
            )
            primary_set = set(primary_targets)
            fallbacks = [nid for nid in fallback_candidates if nid not in primary_set]

            for missing_target, fallback_id in zip(down_targets, fallbacks):
                if len(acked) + len(hinted) >= w:
                    break
                self._nodes[fallback_id].store_hint(missing_target, key, record)
                hinted.append(fallback_id)

        if len(acked) + len(hinted) < w:
            raise QuorumNotMetError(
                f"PUT({key}) failed quorum: acked={len(acked)}, hinted={len(hinted)}, needed W={w}"
            )

        return PutResult(
            key=key,
            context=new_clock,
            acked_nodes=tuple(acked),
            hinted_nodes=tuple(hinted),
        )

    def get(
        self,
        key: str,
        r: int = 2,
        n: int = 3,
        read_repair: bool = True,
    ) -> GetResult:
        if r <= 0 or r > n:
            raise ValueError(f"Invalid quorum r={r} for n={n}")

        targets = self._ring.get_preference_list(key, n=n)
        alive = self._membership.alive_nodes()
        alive_targets = [nid for nid in targets if nid in alive]

        if len(alive_targets) < r:
            raise QuorumNotMetError(
                f"GET({key}) failed quorum: alive={len(alive_targets)}, needed R={r}"
            )

        # Query alive replicas concurrently; stop early once R responses arrive unless repairing all
        query_targets = alive_targets if read_repair else alive_targets[:r]
        futures = {
            self._executor.submit(self._nodes[nid].local_get, key): nid
            for nid in query_targets
        }

        responses: Dict[str, List[VersionedValue]] = {}
        for fut in as_completed(futures):
            nid = futures[fut]
            try:
                responses[nid] = fut.result()
            except Exception:
                continue
            if not read_repair and len(responses) >= r:
                break

        if len(responses) < r:
            raise QuorumNotMetError(
                f"GET({key}) failed quorum: got {len(responses)} responses, needed R={r}"
            )

        all_versions = [v for vs in responses.values() for v in vs]
        winning = self._resolver.resolve(all_versions)

        # Opportunistic Read Repair for any queried node missing a winning version
        repaired: List[str] = []
        if read_repair and winning:
            winning_digests = {v.digest() for v in winning}
            for nid, node_versions in responses.items():
                node_digests = {v.digest() for v in node_versions}
                if node_digests != winning_digests:
                    for wv in winning:
                        self._nodes[nid].local_put(key, wv)
                    repaired.append(nid)

        merged_ctx = VectorClock()
        for wv in winning:
            merged_ctx = merged_ctx.merge(wv.clock)

        live_values = tuple(wv.value for wv in winning if not wv.tombstone)
        is_deleted = bool(winning) and all(wv.tombstone for wv in winning)

        return GetResult(
            key=key,
            values=live_values,
            context=merged_ctx,
            is_deleted=is_deleted,
            repaired_nodes=tuple(repaired),
        )

    def shutdown(self) -> None:
        self._executor.shutdown(wait=True)


class DistributedKVCluster:
    """Cluster manager wiring Ring, Nodes, Coordinators, Hinted Handoff, and Anti-Entropy."""

    def __init__(
        self,
        resolver_factory: Callable[[], ConflictResolver] = VectorClockResolver,
        vnodes_per_node: int = 64,
        memtable_flush_limit: int = 32,
        clock_ms: Callable[[], int] = lambda: int(time.time() * 1000),
    ) -> None:
        self.ring = ConsistentHashRing(vnodes_per_node=vnodes_per_node)
        self.membership = MembershipService()
        self.nodes: Dict[str, StorageNode] = {}
        self.coordinators: Dict[str, Coordinator] = {}
        self._resolver_factory = resolver_factory
        self._memtable_flush_limit = memtable_flush_limit
        self._clock_ms = clock_ms

    def add_node(self, node_id: str, az: str = "az-1", weight: int = 1) -> StorageNode:
        resolver = self._resolver_factory()
        engine = LsmStorageEngine(
            resolver=resolver,
            memtable_flush_limit=self._memtable_flush_limit,
        )
        node = StorageNode(node_id=node_id, az=az, engine=engine)
        self.nodes[node_id] = node
        self.membership.register(node_id, NodeStatus.ALIVE)
        self.ring.add_node(node_id, az=az, weight=weight)
        self.coordinators[node_id] = Coordinator(
            coordinator_id=node_id,
            ring=self.ring,
            nodes=self.nodes,
            membership=self.membership,
            resolver=resolver,
            clock_ms=self._clock_ms,
        )
        return node

    def mark_node_down(self, node_id: str) -> None:
        self.membership.set_status(node_id, NodeStatus.DEAD)

    def mark_node_up(self, node_id: str) -> None:
        self.membership.set_status(node_id, NodeStatus.ALIVE)

    def put(
        self,
        key: str,
        value: Any,
        context: Optional[VectorClock] = None,
        coordinator_id: Optional[str] = None,
        w: int = 2,
        n: int = 3,
        sloppy_quorum: bool = True,
    ) -> PutResult:
        coord = self._pick_coordinator(coordinator_id)
        return coord.put(key, value, context=context, w=w, n=n, sloppy_quorum=sloppy_quorum)

    def delete(
        self,
        key: str,
        context: Optional[VectorClock] = None,
        coordinator_id: Optional[str] = None,
        w: int = 2,
        n: int = 3,
        sloppy_quorum: bool = True,
    ) -> PutResult:
        coord = self._pick_coordinator(coordinator_id)
        return coord.put(
            key,
            value=None,
            context=context,
            w=w,
            n=n,
            sloppy_quorum=sloppy_quorum,
            tombstone=True,
        )

    def get(
        self,
        key: str,
        coordinator_id: Optional[str] = None,
        r: int = 2,
        n: int = 3,
        read_repair: bool = True,
    ) -> GetResult:
        coord = self._pick_coordinator(coordinator_id)
        return coord.get(key, r=r, n=n, read_repair=read_repair)

    def deliver_all_hints(self) -> int:
        """Background Hinted Handoff delivery loop for recovered nodes."""
        delivered = 0
        for node in self.nodes.values():
            if not self.membership.is_alive(node.node_id):
                continue
            for target_id in node.pending_hint_targets():
                if not self.membership.is_alive(target_id):
                    continue
                hints = node.drain_hints_for(target_id)
                target = self.nodes[target_id]
                for key, record in hints:
                    target.local_put(key, record)
                    delivered += 1
        return delivered

    def run_anti_entropy(self, node_a_id: str, node_b_id: str, keys: Iterable[str]) -> Set[str]:
        """Use Merkle Trees over shared key range to detect and heal divergent keys."""
        if not (self.membership.is_alive(node_a_id) and self.membership.is_alive(node_b_id)):
            return set()
        node_a = self.nodes[node_a_id]
        node_b = self.nodes[node_b_id]
        key_list = list(keys)

        tree_a = MerkleTree(node_a.engine.snapshot_digests(key_list))
        tree_b = MerkleTree(node_b.engine.snapshot_digests(key_list))
        divergent_keys = tree_a.diff(tree_b)

        resolver = self._resolver_factory()
        for k in divergent_keys:
            merged = resolver.resolve(node_a.local_get(k) + node_b.local_get(k))
            for v in merged:
                node_a.local_put(k, v)
                node_b.local_put(k, v)
        return divergent_keys

    def _pick_coordinator(self, coordinator_id: Optional[str]) -> Coordinator:
        if coordinator_id is not None:
            if not self.membership.is_alive(coordinator_id):
                raise RuntimeError(f"Coordinator {coordinator_id} is not alive")
            return self.coordinators[coordinator_id]
        alive = sorted(self.membership.alive_nodes())
        if not alive:
            raise RuntimeError("No alive coordinators in cluster")
        return self.coordinators[alive[0]]

    def shutdown(self) -> None:
        for coord in self.coordinators.values():
            coord.shutdown()


# ---------------------------------------------------------------------------
# 8. Deterministic Tests & Verification Suite
# ---------------------------------------------------------------------------

class _FakeClock:
    def __init__(self, start_ms: int = 1_700_000_000_000) -> None:
        self.now_ms = start_ms

    def __call__(self) -> int:
        return self.now_ms

    def advance(self, delta_ms: int) -> int:
        self.now_ms += delta_ms
        return self.now_ms


def run_tests() -> None:
    # 1. Consistent Hashing: Balance, AZ-aware replicas, and minimal movement on scaling
    ring = ConsistentHashRing(vnodes_per_node=64)
    ring.add_node("n1", az="us-east-1a")
    ring.add_node("n2", az="us-east-1b")
    ring.add_node("n3", az="us-east-1c")
    ring.add_node("n4", az="us-east-1a")

    prefs = ring.get_preference_list("user:42:profile", n=3)
    assert len(prefs) == 3 and len(set(prefs)) == 3
    azs = {
        {"n1": "us-east-1a", "n2": "us-east-1b", "n3": "us-east-1c", "n4": "us-east-1a"}[nid]
        for nid in prefs
    }
    assert len(azs) == 3, f"Expected 3 distinct AZs for replicas, got {azs}"

    keys = [f"k:{i}" for i in range(1000)]
    before_owners = {k: ring.get_preference_list(k, n=1)[0] for k in keys}
    ring.add_node("n5", az="us-east-1b")
    after_owners = {k: ring.get_preference_list(k, n=1)[0] for k in keys}
    moved = sum(1 for k in keys if before_owners[k] != after_owners[k])
    assert 100 <= moved <= 350, f"Expected ~20% (~200/1000) keys moved, got {moved}"

    # 2. Quorum W+R > N & Read Repair
    clock = _FakeClock()
    cluster = DistributedKVCluster(vnodes_per_node=32, memtable_flush_limit=8, clock_ms=clock)
    try:
        cluster.add_node("n1", az="az-1")
        cluster.add_node("n2", az="az-2")
        cluster.add_node("n3", az="az-3")
        cluster.add_node("n4", az="az-1")

        # Write with W=2, N=3
        put1 = cluster.put("cart:u1", ["apple"], coordinator_id="n1", w=2, n=3)
        clock.advance(100)
        put2 = cluster.put("cart:u1", ["apple", "banana"], context=put1.context, coordinator_id="n1", w=2, n=3)
        assert put2.context.entries["n1"] == 2

        # Simulate one replica having stale older data, verify Read Repair heals it
        replicas = cluster.ring.get_preference_list("cart:u1", n=3)
        stale_node = replicas[-1]
        stale_record = VersionedValue(
            value=["old"], clock=VectorClock({"n1": 0}), timestamp_ms=clock() - 5000
        )
        # Force stale version directly only if missing -> overwrite local engine cleanly for test
        cluster.nodes[stale_node].engine._memtable["cart:u1"] = [stale_record]  # noqa: SLF001

        res = cluster.get("cart:u1", r=2, n=3, read_repair=True)
        assert res.values == (["apple", "banana"],)
        assert stale_node in res.repaired_nodes
        assert cluster.nodes[stale_node].local_get("cart:u1")[0].value == ["apple", "banana"]

        # 3. Concurrent Writes -> Vector Clock preserves siblings, next write resolves
        base = cluster.put("doc:1", "v0", coordinator_id="n1", w=3, n=3)
        clock.advance(50)
        # Client A and Client B concurrently read `base.context` and write via different coordinators
        _ = cluster.put("doc:1", "vA", context=base.context, coordinator_id="n2", w=3, n=3)
        clock.advance(50)
        _ = cluster.put("doc:1", "vB", context=base.context, coordinator_id="n3", w=3, n=3)

        conflict_read = cluster.get("doc:1", r=2, n=3)
        assert set(conflict_read.values) == {"vA", "vB"}, f"Expected siblings, got {conflict_read.values}"

        # Client resolves conflict by passing merged context
        clock.advance(50)
        cluster.put("doc:1", "vA+vB", context=conflict_read.context, coordinator_id="n1", w=3, n=3)
        resolved_read = cluster.get("doc:1", r=2, n=3)
        assert resolved_read.values == ("vA+vB",)

        # 4. Tombstone Deletion prevents zombie resurrection
        clock.advance(50)
        cluster.delete("doc:1", context=resolved_read.context, coordinator_id="n1", w=2, n=3)
        del_read = cluster.get("doc:1", r=2, n=3)
        assert del_read.is_deleted is True and del_read.values == ()

        # 5. Strict Quorum failure vs Sloppy Quorum + Hinted Handoff
        prefs_k = cluster.ring.get_preference_list("order:99", n=3)
        down_a, down_b = prefs_k[1], prefs_k[2]
        cluster.mark_node_down(down_a)
        cluster.mark_node_down(down_b)

        strict_failed = False
        try:
            cluster.put("order:99", {"total": 50}, coordinator_id=prefs_k[0], w=2, n=3, sloppy_quorum=False)
        except QuorumNotMetError:
            strict_failed = True
        assert strict_failed, "Strict quorum should fail when 2 of 3 replicas are down"

        sloppy_ok = cluster.put("order:99", {"total": 50}, coordinator_id=prefs_k[0], w=2, n=3, sloppy_quorum=True)
        assert len(sloppy_ok.hinted_nodes) == 1

        # Bring down nodes back UP and replay hints
        cluster.mark_node_up(down_a)
        cluster.mark_node_up(down_b)
        delivered = cluster.deliver_all_hints()
        assert delivered == 1
        assert cluster.nodes[down_a].local_get("order:99")[0].value == {"total": 50}

        # 6. Merkle Tree Anti-Entropy heals cold key missing on one replica
        cold_prefs = cluster.ring.get_preference_list("cold:key", n=3)
        cluster.put("cold:key", "cold_val", coordinator_id=cold_prefs[0], w=3, n=3)
        # Simulate silent corruption / missing cold key on cold_prefs[2]
        cluster.nodes[cold_prefs[2]].engine._memtable.pop("cold:key", None)  # noqa: SLF001
        for sst in cluster.nodes[cold_prefs[2]].engine._sstables:  # noqa: SLF001
            sst.pop("cold:key", None)

        diff_keys = cluster.run_anti_entropy(cold_prefs[0], cold_prefs[2], ["cold:key", "order:99"])
        assert "cold:key" in diff_keys
        assert cluster.nodes[cold_prefs[2]].local_get("cold:key")[0].value == "cold_val"

        # 7. LWW Strategy check
        lww = LWWResolver()
        older = VersionedValue("old", VectorClock({"n1": 1}), timestamp_ms=100)
        newer = VersionedValue("new", VectorClock({"n2": 1}), timestamp_ms=200)
        assert lww.resolve([older, newer]) == [newer]

        # 8. Multi-threaded Concurrency + LSM MemTable Flush & Compaction
        def worker(tid: int) -> None:
            for i in range(15):
                k = f"conc:{tid}:{i}"
                res_p = cluster.put(k, f"val-{tid}-{i}", coordinator_id="n1", w=2, n=3)
                got = cluster.get(k, coordinator_id="n2", r=2, n=3)
                assert got.values == (f"val-{tid}-{i}",)
                assert res_p.context.entries["n1"] >= 1

        threads = [threading.Thread(target=worker, args=(t,)) for t in range(12)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert any(node.engine.sstable_count >= 1 for node in cluster.nodes.values())
        print(
            "All Distributed KV Store LLD tests passed "
            "(Consistent Hashing + Vnodes/AZ, Quorum W+R>N, Read Repair, "
            "Vector Clocks + LWW, Tombstones, Sloppy Quorum + Hinted Handoff, "
            "Merkle Tree Anti-Entropy, LSM Flush/Compaction, 180 concurrent ops)."
        )
    finally:
        cluster.shutdown()


if __name__ == "__main__":
    run_tests()
