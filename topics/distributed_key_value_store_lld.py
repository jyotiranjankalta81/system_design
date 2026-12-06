"""Low-Level Design (LLD) reference implementation for a Distributed Key-Value Store.

Demonstrates Dynamo / Cassandra-inspired core primitives:
- Consistent Hashing Ring (`ConsistentHashRing`) with Virtual Nodes & AZ-aware replica selection
- Vector Clocks (`VectorClock`) for causal ordering, concurrent sibling detection & merge
- LSM-style `StorageEngine` (`LSMStyleStorageEngine`): WAL + MemTable + SSTable flush & compaction + striped locking
- Quorum Coordinator (`KVCoordinator`): Tunable (N, W, R), parallel scatter-gather RPCs, Read Repair, Delete tombstones
- Sloppy Quorum & `HintStore` (Hinted Handoff replay upon node recovery)
- `MerkleTree` anti-entropy diffing to pinpoint divergent keys in O(log M) comparisons
"""

from __future__ import annotations

import bisect
import hashlib
import threading
import time
from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from enum import Enum
from typing import Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Causality & Versioning (Vector Clocks + Value Objects)
# ---------------------------------------------------------------------------

class ClockOrder(Enum):
    EQUAL = "EQUAL"
    BEFORE = "BEFORE"        # self is an ancestor of other
    AFTER = "AFTER"          # self dominates other
    CONCURRENT = "CONCURRENT"  # conflict! neither dominates


class VectorClock:
    """Immutable vector clock mapping `node_id -> logical counter`."""

    def __init__(self, entries: Optional[Mapping[str, int]] = None) -> None:
        cleaned = {k: int(v) for k, v in (entries or {}).items() if v > 0}
        self._entries: Tuple[Tuple[str, int], ...] = tuple(sorted(cleaned.items()))
        self._map: Dict[str, int] = dict(self._entries)

    @property
    def entries(self) -> Dict[str, int]:
        return dict(self._map)

    def increment(self, node_id: str) -> VectorClock:
        updated = dict(self._map)
        updated[node_id] = updated.get(node_id, 0) + 1
        return VectorClock(updated)

    def merge(self, other: VectorClock) -> VectorClock:
        merged = dict(self._map)
        for node_id, count in other._map.items():
            merged[node_id] = max(merged.get(node_id, 0), count)
        return VectorClock(merged)

    def compare(self, other: VectorClock) -> ClockOrder:
        keys = set(self._map.keys()) | set(other._map.keys())
        self_less = False
        other_less = False

        for k in keys:
            a = self._map.get(k, 0)
            b = other._map.get(k, 0)
            if a < b:
                self_less = True
            elif a > b:
                other_less = True

        if not self_less and not other_less:
            return ClockOrder.EQUAL
        if self_less and not other_less:
            return ClockOrder.BEFORE
        if other_less and not self_less:
            return ClockOrder.AFTER
        return ClockOrder.CONCURRENT

    def digest(self) -> str:
        raw = ",".join(f"{k}:{v}" for k, v in self._entries)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]

    def __eq__(self, other: object) -> bool:
        return isinstance(other, VectorClock) and self._entries == other._entries

    def __hash__(self) -> int:
        return hash(self._entries)

    def __repr__(self) -> str:
        return f"VectorClock({dict(self._entries)})"


@dataclass(frozen=True)
class VersionedValue:
    value: Optional[str]
    vclock: VectorClock
    is_tombstone: bool = False
    timestamp_ms: int = 0

    def digest(self) -> str:
        payload = f"{self.value!r}|{self.is_tombstone}|{self.vclock.digest()}"
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def reconcile_versions(versions: Iterable[VersionedValue]) -> List[VersionedValue]:
    """Keep only non-dominated (maximal) versions; identical clocks are deduplicated."""
    frontier: List[VersionedValue] = []
    for candidate in versions:
        dominated = False
        next_frontier: List[VersionedValue] = []
        for existing in frontier:
            order = existing.vclock.compare(candidate.vclock)
            if order == ClockOrder.EQUAL:
                # Prefer identical version once (or keep existing if identical value)
                dominated = True
                next_frontier.append(existing)
            elif order == ClockOrder.AFTER:
                dominated = True
                next_frontier.append(existing)
            elif order == ClockOrder.BEFORE:
                # Candidate dominates existing -> drop existing
                continue
            else:
                next_frontier.append(existing)

        if not dominated:
            next_frontier.append(candidate)
        frontier = next_frontier
    return frontier


# ---------------------------------------------------------------------------
# 2. Consistent Hashing Ring (Virtual Nodes + AZ-Aware Preference List)
# ---------------------------------------------------------------------------

def _hash64(value: str) -> int:
    digest = hashlib.sha256(value.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big", signed=False)


@dataclass(frozen=True)
class NodeDescriptor:
    node_id: str
    az: str = "az-1"
    weight: int = 1  # Supports heterogeneous capacity via vnode multiplier


class ConsistentHashRing:
    """Thread-safe Consistent Hash Ring with virtual nodes and fault-domain awareness."""

    def __init__(self, virtual_nodes_per_unit: int = 64) -> None:
        self._vnodes_per_unit = virtual_nodes_per_unit
        self._lock = threading.RLock()
        self._nodes: Dict[str, NodeDescriptor] = {}
        self._ring_keys: List[int] = []
        self._ring_map: Dict[int, str] = {}

    def add_node(self, node: NodeDescriptor) -> None:
        with self._lock:
            if node.node_id in self._nodes:
                return
            self._nodes[node.node_id] = node
            total_vnodes = self._vnodes_per_unit * max(1, node.weight)
            for i in range(total_vnodes):
                token = _hash64(f"{node.node_id}#vn{i}")
                while token in self._ring_map:
                    token = (token + 1) & ((1 << 64) - 1)
                self._ring_map[token] = node.node_id
                bisect.insort(self._ring_keys, token)

    def remove_node(self, node_id: str) -> None:
        with self._lock:
            if node_id not in self._nodes:
                return
            del self._nodes[node_id]
            self._ring_keys = [t for t in self._ring_keys if self._ring_map[t] != node_id]
            self._ring_map = {t: nid for t, nid in self._ring_map.items() if nid != node_id}

    def get_preference_list(
        self,
        key: str,
        count: int,
        is_healthy: Optional[Callable[[str], bool]] = None,
        prefer_distinct_az: bool = True,
    ) -> List[str]:
        """Walk clockwise from `hash(key)` to return up to `count` distinct physical nodes.

        When `prefer_distinct_az=True`, prioritizes nodes in distinct AZs first and
        falls back to additional distinct physical nodes if fewer than `count` AZs exist.
        """
        with self._lock:
            if not self._ring_keys or count <= 0:
                return []

            key_hash = _hash64(key)
            start_idx = bisect.bisect_left(self._ring_keys, key_hash)
            total = len(self._ring_keys)

            selected: List[str] = []
            seen_nodes: Set[str] = set()
            seen_azs: Set[str] = set()
            fallback_nodes: List[str] = []

            for offset in range(total):
                token = self._ring_keys[(start_idx + offset) % total]
                node_id = self._ring_map[token]
                if node_id in seen_nodes:
                    continue
                if is_healthy is not None and not is_healthy(node_id):
                    continue

                seen_nodes.add(node_id)
                az = self._nodes[node_id].az
                if prefer_distinct_az and az in seen_azs:
                    fallback_nodes.append(node_id)
                    continue

                seen_azs.add(az)
                selected.append(node_id)
                if len(selected) == count:
                    return selected

            for nid in fallback_nodes:
                selected.append(nid)
                if len(selected) == count:
                    break
            return selected

    def all_nodes(self) -> List[str]:
        with self._lock:
            return list(self._nodes.keys())


# ---------------------------------------------------------------------------
# 3. Local Storage Engine (WAL + MemTable + SSTable Compaction + Striped Lock)
# ---------------------------------------------------------------------------

class _StripedLock:
    def __init__(self, stripes: int = 64) -> None:
        self._locks = [threading.Lock() for _ in range(stripes)]

    def for_key(self, key: str) -> threading.Lock:
        return self._locks[_hash64(key) % len(self._locks)]


@dataclass(frozen=True)
class WALRecord:
    seq: int
    key: str
    version: VersionedValue


class SSTable:
    """Immutable sorted key-value segment with a lightweight bloom-like key set."""

    def __init__(self, level: int, data: Mapping[str, List[VersionedValue]]) -> None:
        self.level = level
        self._keys: List[str] = sorted(data.keys())
        self._data: Dict[str, List[VersionedValue]] = {k: list(data[k]) for k in self._keys}
        self._bloom_keys: Set[str] = set(self._keys)  # Simulates O(1) Bloom filter check

    def maybe_contains(self, key: str) -> bool:
        return key in self._bloom_keys

    def get(self, key: str) -> List[VersionedValue]:
        if not self.maybe_contains(key):
            return []
        return list(self._data.get(key, ()))

    def items(self) -> Iterable[Tuple[str, List[VersionedValue]]]:
        for k in self._keys:
            yield k, list(self._data[k])


class StorageEngine(ABC):
    @abstractmethod
    def get(self, key: str) -> List[VersionedValue]:
        """Return all non-dominated versions stored locally for `key`."""

    @abstractmethod
    def put(self, key: str, version: VersionedValue) -> None:
        """Persist `version` for `key`, pruning causally dominated ancestors."""

    @abstractmethod
    def scan_all(self) -> Dict[str, List[VersionedValue]]:
        """Return a snapshot of all keys and their current versions (for anti-entropy)."""


class LSMStyleStorageEngine(StorageEngine):
    """Thread-safe LSM-tree simulation: WAL -> MemTable -> Immutable SSTables -> Compaction."""

    def __init__(
        self,
        memtable_flush_threshold: int = 128,
        clock_ms: Callable[[], int] = lambda: int(time.time() * 1000),
    ) -> None:
        self._flush_threshold = memtable_flush_threshold
        self._clock_ms = clock_ms
        self._striped_locks = _StripedLock(stripes=64)
        self._table_lock = threading.RLock()
        self._wal: List[WALRecord] = []
        self._seq = 0
        self._memtable: Dict[str, List[VersionedValue]] = {}
        self._sstables: List[SSTable] = []  # Newest appended at end

    @property
    def wal_size(self) -> int:
        with self._table_lock:
            return len(self._wal)

    @property
    def sstable_count(self) -> int:
        with self._table_lock:
            return len(self._sstables)

    def get(self, key: str) -> List[VersionedValue]:
        with self._striped_locks.for_key(key):
            with self._table_lock:
                collected: List[VersionedValue] = list(self._memtable.get(key, ()))
                for sst in reversed(self._sstables):
                    collected.extend(sst.get(key))
            return reconcile_versions(collected)

    def put(self, key: str, version: VersionedValue) -> None:
        with self._striped_locks.for_key(key):
            with self._table_lock:
                # 1. Append sequentially to WAL for crash durability
                self._seq += 1
                self._wal.append(WALRecord(seq=self._seq, key=key, version=version))

                # 2. Merge against MemTable (and known versions if present)
                existing = list(self._memtable.get(key, ()))
                if not existing:
                    for sst in reversed(self._sstables):
                        existing.extend(sst.get(key))
                self._memtable[key] = reconcile_versions([*existing, version])

                # 3. Flush MemTable -> immutable SSTable when threshold reached
                if len(self._memtable) >= self._flush_threshold:
                    self._flush_locked()

    def flush(self) -> None:
        with self._table_lock:
            self._flush_locked()

    def _flush_locked(self) -> None:
        if not self._memtable:
            return
        self._sstables.append(SSTable(level=0, data=self._memtable))
        self._memtable.clear()
        self._wal.clear()

    def compact(self, gc_grace_ms: int = 864_000_000) -> int:
        """Merge all SSTables + MemTable, pruning dominated versions & expired tombstones."""
        with self._table_lock:
            now_ms = self._clock_ms()
            merged: Dict[str, List[VersionedValue]] = {}
            for sst in self._sstables:
                for k, vs in sst.items():
                    merged.setdefault(k, []).extend(vs)
            for k, vs in self._memtable.items():
                merged.setdefault(k, []).extend(vs)

            compacted: Dict[str, List[VersionedValue]] = {}
            purged_tombstones = 0
            for k, vs in merged.items():
                reconciled = reconcile_versions(vs)
                kept: List[VersionedValue] = []
                for v in reconciled:
                    if v.is_tombstone and (now_ms - v.timestamp_ms) >= gc_grace_ms:
                        purged_tombstones += 1
                        continue
                    kept.append(v)
                if kept:
                    compacted[k] = kept

            self._memtable.clear()
            self._wal.clear()
            self._sstables = [SSTable(level=1, data=compacted)] if compacted else []
            return purged_tombstones

    def scan_all(self) -> Dict[str, List[VersionedValue]]:
        with self._table_lock:
            keys: Set[str] = set(self._memtable.keys())
            for sst in self._sstables:
                for k, _ in sst.items():
                    keys.add(k)
        return {k: self.get(k) for k in sorted(keys)}


# ---------------------------------------------------------------------------
# 4. Anti-Entropy Merkle Tree
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class MerkleNode:
    hash_hex: str
    bucket_range: Tuple[int, int]
    left: Optional[MerkleNode] = None
    right: Optional[MerkleNode] = None
    bucket_entries: Optional[Tuple[Tuple[str, str], ...]] = None  # (key, combined_digest)


class MerkleTree:
    """Fixed-bucket binary Merkle Tree over hash space to pinpoint divergent keys in O(log B)."""

    def __init__(self, root: MerkleNode, num_buckets: int = 64) -> None:
        self.root = root
        self.num_buckets = num_buckets

    @property
    def root_hash(self) -> str:
        return self.root.hash_hex

    @classmethod
    def from_snapshot(
        cls,
        snapshot: Mapping[str, Sequence[VersionedValue]],
        num_buckets: int = 64,
    ) -> MerkleTree:
        if num_buckets <= 0 or (num_buckets & (num_buckets - 1)) != 0:
            raise ValueError("num_buckets must be a positive power of 2")

        buckets: List[List[Tuple[str, str]]] = [[] for _ in range(num_buckets)]
        for key in sorted(snapshot.keys()):
            versions = sorted(snapshot[key], key=lambda v: v.digest())
            combined = "|".join(v.digest() for v in versions)
            key_digest = hashlib.sha256(f"{key}:{combined}".encode("utf-8")).hexdigest()
            bucket_idx = _hash64(key) % num_buckets
            buckets[bucket_idx].append((key, key_digest))

        level: List[MerkleNode] = []
        for idx, entries in enumerate(buckets):
            entries_tuple = tuple(sorted(entries))
            payload = "|".join(f"{k}={d}" for k, d in entries_tuple)
            leaf_hash = hashlib.sha256(f"bucket:{idx}:{payload}".encode("utf-8")).hexdigest()
            level.append(
                MerkleNode(
                    hash_hex=leaf_hash,
                    bucket_range=(idx, idx),
                    bucket_entries=entries_tuple,
                )
            )

        while len(level) > 1:
            next_level: List[MerkleNode] = []
            for i in range(0, len(level), 2):
                left, right = level[i], level[i + 1]
                parent_hash = hashlib.sha256(
                    f"{left.hash_hex}:{right.hash_hex}".encode("utf-8")
                ).hexdigest()
                next_level.append(
                    MerkleNode(
                        hash_hex=parent_hash,
                        bucket_range=(left.bucket_range[0], right.bucket_range[1]),
                        left=left,
                        right=right,
                    )
                )
            level = next_level

        return cls(level[0], num_buckets=num_buckets)

    @staticmethod
    def diff_keys(a: MerkleTree, b: MerkleTree) -> Set[str]:
        """Traverse only mismatched subtrees and return exact keys differing between `a` and `b`."""
        if a.num_buckets != b.num_buckets:
            raise ValueError("Cannot diff MerkleTrees with different bucket counts")

        diffs: Set[str] = set()

        def _walk(n1: MerkleNode, n2: MerkleNode) -> None:
            if n1.hash_hex == n2.hash_hex:
                return  # Subtrees identical! Prune entire branch.
            if n1.bucket_entries is not None and n2.bucket_entries is not None:
                map_a = dict(n1.bucket_entries)
                map_b = dict(n2.bucket_entries)
                for key in set(map_a.keys()) | set(map_b.keys()):
                    if map_a.get(key) != map_b.get(key):
                        diffs.add(key)
                return
            assert n1.left is not None and n1.right is not None
            assert n2.left is not None and n2.right is not None
            _walk(n1.left, n2.left)
            _walk(n1.right, n2.right)

        _walk(a.root, b.root)
        return diffs


# ---------------------------------------------------------------------------
# 5. Storage Node, Hinted Handoff & Quorum Coordinator
# ---------------------------------------------------------------------------

class NodeUnavailableError(RuntimeError):
    """Raised when a storage node cannot be reached (simulated crash/partition)."""


class QuorumNotMetError(RuntimeError):
    """Raised when fewer than W or R replicas acknowledge within timeout."""


class StorageNode:
    def __init__(self, descriptor: NodeDescriptor, engine: Optional[StorageEngine] = None) -> None:
        self.descriptor = descriptor
        self.node_id = descriptor.node_id
        self.engine: StorageEngine = engine or LSMStyleStorageEngine()
        self._alive = True
        self._lock = threading.Lock()

    @property
    def is_alive(self) -> bool:
        with self._lock:
            return self._alive

    def set_alive(self, alive: bool) -> None:
        with self._lock:
            self._alive = alive

    def rpc_get(self, key: str) -> List[VersionedValue]:
        if not self.is_alive:
            raise NodeUnavailableError(f"Node {self.node_id} is unreachable")
        return self.engine.get(key)

    def rpc_put(self, key: str, version: VersionedValue) -> None:
        if not self.is_alive:
            raise NodeUnavailableError(f"Node {self.node_id} is unreachable")
        self.engine.put(key, version)

    def build_merkle_tree(self) -> MerkleTree:
        return MerkleTree.from_snapshot(self.engine.scan_all())


@dataclass(frozen=True)
class HintRecord:
    target_node_id: str
    key: str
    version: VersionedValue


class HintStore:
    """Thread-safe local hint buffer for Hinted Handoff during temporary outages."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._hints: Dict[str, List[HintRecord]] = {}

    def add_hint(self, target_node_id: str, key: str, version: VersionedValue) -> None:
        with self._lock:
            self._hints.setdefault(target_node_id, []).append(
                HintRecord(target_node_id=target_node_id, key=key, version=version)
            )

    def pending_count(self, target_node_id: Optional[str] = None) -> int:
        with self._lock:
            if target_node_id is not None:
                return len(self._hints.get(target_node_id, ()))
            return sum(len(v) for v in self._hints.values())

    def replay_for(self, target_node: StorageNode) -> int:
        if not target_node.is_alive:
            return 0
        with self._lock:
            records = self._hints.pop(target_node.node_id, [])

        delivered = 0
        failed: List[HintRecord] = []
        for rec in records:
            try:
                target_node.rpc_put(rec.key, rec.version)
                delivered += 1
            except NodeUnavailableError:
                failed.append(rec)

        if failed:
            with self._lock:
                self._hints.setdefault(target_node.node_id, []).extend(failed)
        return delivered


@dataclass(frozen=True)
class GetResult:
    key: str
    values: List[str]                  # Empty if missing/deleted; >1 means concurrent conflict!
    context: Optional[VectorClock]     # Merged vector clock for client's next write
    repaired_replicas: int = 0

    @property
    def has_conflict(self) -> bool:
        return len(self.values) > 1


@dataclass(frozen=True)
class PutResult:
    key: str
    context: VectorClock
    acks: int
    hints_recorded: int = 0


class KVCoordinator:
    """Dynamo-style Coordinator performing consistent hashing, quorum R/W, Read Repair & Hinted Handoff."""

    def __init__(
        self,
        coordinator_id: str,
        ring: ConsistentHashRing,
        nodes: Mapping[str, StorageNode],
        replication_factor: int = 3,
        max_workers: int = 16,
        clock_ms: Callable[[], int] = lambda: int(time.time() * 1000),
    ) -> None:
        self.coordinator_id = coordinator_id
        self.ring = ring
        self.nodes = dict(nodes)
        self.replication_factor = replication_factor
        self.hint_store = HintStore()
        self._clock_ms = clock_ms
        self._executor = ThreadPoolExecutor(max_workers=max_workers)

    def close(self) -> None:
        self._executor.shutdown(wait=True)

    def put(
        self,
        key: str,
        value: str,
        context: Optional[VectorClock] = None,
        w: int = 2,
        sloppy_quorum: bool = False,
    ) -> PutResult:
        return self._write(
            key=key,
            value=value,
            context=context,
            w=w,
            is_tombstone=False,
            sloppy_quorum=sloppy_quorum,
        )

    def delete(
        self,
        key: str,
        context: Optional[VectorClock] = None,
        w: int = 2,
        sloppy_quorum: bool = False,
    ) -> PutResult:
        return self._write(
            key=key,
            value=None,
            context=context,
            w=w,
            is_tombstone=True,
            sloppy_quorum=sloppy_quorum,
        )

    def _write(
        self,
        key: str,
        value: Optional[str],
        context: Optional[VectorClock],
        w: int,
        is_tombstone: bool,
        sloppy_quorum: bool,
    ) -> PutResult:
        if w < 1 or w > self.replication_factor:
            raise ValueError(f"Write quorum W={w} must be in [1, N={self.replication_factor}]")

        base_clock = context or VectorClock()
        new_clock = base_clock.increment(self.coordinator_id)
        version = VersionedValue(
            value=value,
            vclock=new_clock,
            is_tombstone=is_tombstone,
            timestamp_ms=self._clock_ms(),
        )

        primary_ids = self.ring.get_preference_list(key, self.replication_factor)
        if len(primary_ids) < w:
            raise QuorumNotMetError(f"Only {len(primary_ids)} nodes in ring for W={w}")

        acks = 0
        failed_primaries: List[str] = []
        futures = {
            self._executor.submit(self.nodes[nid].rpc_put, key, version): nid
            for nid in primary_ids
        }

        for fut in as_completed(futures):
            nid = futures[fut]
            try:
                fut.result()
                acks += 1
            except NodeUnavailableError:
                failed_primaries.append(nid)

        hints_recorded = 0
        if sloppy_quorum and failed_primaries:
            # Find healthy fallback nodes outside the primary preference list
            extended_list = self.ring.get_preference_list(
                key,
                len(self.nodes),
                is_healthy=lambda nid: self.nodes[nid].is_alive,
            )
            fallback_candidates = [nid for nid in extended_list if nid not in primary_ids]
            for missing_nid, fallback_nid in zip(failed_primaries, fallback_candidates):
                try:
                    self.nodes[fallback_nid].rpc_put(key, version)
                    self.hint_store.add_hint(missing_nid, key, version)
                    hints_recorded += 1
                    acks += 1
                except NodeUnavailableError:
                    continue

        if acks < w:
            raise QuorumNotMetError(
                f"PUT({key}) failed: got {acks} ACKs, required W={w} (failed={failed_primaries})"
            )

        return PutResult(key=key, context=new_clock, acks=acks, hints_recorded=hints_recorded)

    def get(self, key: str, r: int = 2, read_repair: bool = True) -> GetResult:
        if r < 1 or r > self.replication_factor:
            raise ValueError(f"Read quorum R={r} must be in [1, N={self.replication_factor}]")

        replica_ids = self.ring.get_preference_list(key, self.replication_factor)
        if len(replica_ids) < r:
            raise QuorumNotMetError(f"Only {len(replica_ids)} nodes in ring for R={r}")

        responses: Dict[str, List[VersionedValue]] = {}
        futures = {
            self._executor.submit(self.nodes[nid].rpc_get, key): nid
            for nid in replica_ids
        }

        for fut in as_completed(futures):
            nid = futures[fut]
            try:
                responses[nid] = fut.result()
            except NodeUnavailableError:
                continue

        if len(responses) < r:
            raise QuorumNotMetError(
                f"GET({key}) failed: got {len(responses)} responses, required R={r}"
            )

        all_versions = [v for vs in responses.values() for v in vs]
        frontier = reconcile_versions(all_versions)

        # Read Repair: push any missing frontier versions back to stale reachable replicas
        repaired = 0
        if read_repair and frontier:
            for nid, local_vs in responses.items():
                local_digests = {v.digest() for v in local_vs}
                missing = [v for v in frontier if v.digest() not in local_digests]
                if missing:
                    for v in missing:
                        try:
                            self.nodes[nid].rpc_put(key, v)
                        except NodeUnavailableError:
                            pass
                    repaired += 1

        if not frontier:
            return GetResult(key=key, values=[], context=None, repaired_replicas=repaired)

        merged_clock = frontier[0].vclock
        for v in frontier[1:]:
            merged_clock = merged_clock.merge(v.vclock)

        live_values = [v.value for v in frontier if not v.is_tombstone and v.value is not None]
        return GetResult(
            key=key,
            values=live_values,
            context=merged_clock,
            repaired_replicas=repaired,
        )

    def deliver_pending_hints(self, target_node_id: str) -> int:
        return self.hint_store.replay_for(self.nodes[target_node_id])


# ---------------------------------------------------------------------------
# 6. Verification Suite (Tests Ring, Quorums, Vector Clocks, Repair, Hints, Concurrency)
# ---------------------------------------------------------------------------

class _FakeClock:
    def __init__(self, now_ms: int = 1_000_000) -> None:
        self._now_ms = now_ms

    def __call__(self) -> int:
        return self._now_ms

    def advance(self, delta_ms: int) -> None:
        self._now_ms += delta_ms


def _build_cluster(
    node_count: int = 5,
    clock_ms: Callable[[], int] = lambda: int(time.time() * 1000),
) -> Tuple[ConsistentHashRing, Dict[str, StorageNode]]:
    ring = ConsistentHashRing(virtual_nodes_per_unit=64)
    nodes: Dict[str, StorageNode] = {}
    azs = ["az-1", "az-2", "az-3"]
    for i in range(node_count):
        nid = f"node-{i}"
        desc = NodeDescriptor(node_id=nid, az=azs[i % len(azs)])
        ring.add_node(desc)
        nodes[nid] = StorageNode(desc, LSMStyleStorageEngine(memtable_flush_threshold=8, clock_ms=clock_ms))
    return ring, nodes


def run_tests() -> None:
    # 1. Consistent Hashing: AZ-distinct preference list & minimal key movement
    ring, _ = _build_cluster(node_count=6)
    prefs = ring.get_preference_list("user:42", count=3, prefer_distinct_az=True)
    assert len(prefs) == 3 and len(set(prefs)) == 3

    sample_keys = [f"k:{i}" for i in range(1000)]
    before_primary = {k: ring.get_preference_list(k, 1)[0] for k in sample_keys}
    ring.add_node(NodeDescriptor("node-6", az="az-1"))
    after_primary = {k: ring.get_preference_list(k, 1)[0] for k in sample_keys}
    moved = sum(1 for k in sample_keys if before_primary[k] != after_primary[k])
    assert 50 <= moved <= 260, f"Expected ~1/7 (~143) keys moved, got {moved}"

    # 2. Vector Clock causality & conflict (sibling) resolution
    vc_a = VectorClock({"c1": 1})
    vc_b = vc_a.increment("c1")
    assert vc_a.compare(vc_b) == ClockOrder.BEFORE
    assert vc_b.compare(vc_a) == ClockOrder.AFTER
    vc_c = vc_a.increment("c2")
    assert vc_b.compare(vc_c) == ClockOrder.CONCURRENT

    # Simulate concurrent writes from two coordinators sharing the same nodes
    clock = _FakeClock()
    ring2, nodes2 = _build_cluster(node_count=4, clock_ms=clock)
    coord1 = KVCoordinator("coord-1", ring2, nodes2, replication_factor=3, clock_ms=clock)
    coord2 = KVCoordinator("coord-2", ring2, nodes2, replication_factor=3, clock_ms=clock)

    p0 = coord1.put("cart:99", "apples", w=2)
    # Two clients concurrently read p0.context and update via different coordinators
    coord1.put("cart:99", "apples,bananas", context=p0.context, w=2)
    coord2.put("cart:99", "apples,oranges", context=p0.context, w=2)

    conflict_res = coord1.get("cart:99", r=2)
    assert conflict_res.has_conflict
    assert set(conflict_res.values) == {"apples,bananas", "apples,oranges"}
    # Client merges siblings and writes back using merged context
    coord1.put("cart:99", "apples,bananas,oranges", context=conflict_res.context, w=2)
    resolved = coord1.get("cart:99", r=2)
    assert not resolved.has_conflict and resolved.values == ["apples,bananas,oranges"]

    # 3. Quorum survival (1 node down with N=3, W=2, R=2) + Read Repair
    pref_nodes = ring2.get_preference_list("session:7", 3)
    victim = pref_nodes[2]
    nodes2[victim].set_alive(False)
    coord1.put("session:7", "v1", w=2)
    assert coord1.get("session:7", r=2).values == ["v1"]

    # Bring victim back online (it missed v1!) -> Read Repair heals it on GET
    nodes2[victim].set_alive(True)
    assert nodes2[victim].rpc_get("session:7") == []
    repaired_get = coord1.get("session:7", r=2, read_repair=True)
    assert repaired_get.repaired_replicas == 1
    assert nodes2[victim].rpc_get("session:7")[0].value == "v1"

    # 4. Sloppy Quorum + Hinted Handoff when 2 of 3 primaries are down
    pref_hh = ring2.get_preference_list("order:55", 3)
    down1, down2 = pref_hh[1], pref_hh[2]
    nodes2[down1].set_alive(False)
    nodes2[down2].set_alive(False)

    # Strict quorum fails when W=2 and 2 primaries are down
    strict_failed = False
    try:
        coord1.put("order:55", "paid", w=2, sloppy_quorum=False)
    except QuorumNotMetError:
        strict_failed = True
    assert strict_failed

    # Sloppy quorum succeeds using fallback node + records hint
    sloppy_res = coord1.put("order:55", "paid", w=2, sloppy_quorum=True)
    assert sloppy_res.acks >= 2 and sloppy_res.hints_recorded >= 1
    assert coord1.hint_store.pending_count(down1) == 1

    # Recover nodes and deliver hints
    nodes2[down1].set_alive(True)
    nodes2[down2].set_alive(True)
    assert coord1.deliver_pending_hints(down1) == 1
    assert nodes2[down1].rpc_get("order:55")[0].value == "paid"

    # 5. Tombstone deletion & SSTable compaction with gc_grace_ms
    del_ctx = coord1.get("order:55", r=2).context
    coord1.delete("order:55", context=del_ctx, w=2)
    after_del = coord1.get("order:55", r=2)
    assert after_del.values == [] and after_del.context is not None

    # Force flush + compact before gc_grace -> tombstone preserved; after gc_grace -> purged
    target_engine = nodes2[pref_hh[0]].engine
    assert isinstance(target_engine, LSMStyleStorageEngine)
    target_engine.flush()
    assert target_engine.compact(gc_grace_ms=10_000) == 0
    clock.advance(20_000)
    assert target_engine.compact(gc_grace_ms=10_000) >= 1

    # 6. Merkle Tree anti-entropy detects exact divergent key
    snap_a = nodes2[pref_nodes[0]].engine.scan_all()
    snap_b = dict(snap_a)
    snap_b["divergent:key"] = [VersionedValue("only-in-b", VectorClock({"c": 1}), False, 100)]
    tree_a = MerkleTree.from_snapshot(snap_a)
    tree_b = MerkleTree.from_snapshot(snap_b)
    assert tree_a.root_hash != tree_b.root_hash
    assert MerkleTree.diff_keys(tree_a, tree_b) == {"divergent:key"}

    # 7. Concurrent multi-threaded writes & reads across 16 threads
    errors: List[Exception] = []

    def worker(tid: int) -> None:
        try:
            for j in range(15):
                k = f"conc:{tid}:{j}"
                res = coord1.put(k, f"val-{tid}-{j}", w=2)
                got = coord1.get(k, r=2)
                assert got.values == [f"val-{tid}-{j}"]
                assert got.context == res.context
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors, f"Concurrency errors: {errors}"

    coord1.close()
    coord2.close()
    print(
        "All Distributed Key-Value Store LLD tests passed "
        "(Consistent Hashing, Vector Clocks, Quorum R/W, Read Repair, "
        "Sloppy Quorum + Hinted Handoff, Tombstone Compaction, Merkle Diff, Concurrency)."
    )


if __name__ == "__main__":
    run_tests()
