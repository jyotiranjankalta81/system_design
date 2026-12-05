"""Low-Level Design (LLD) reference implementation for a Distributed Cache.

Demonstrates:
- Consistent Hashing Ring (`ConsistentHashRing`) with Virtual Nodes, node weights,
  deterministic BLAKE2b hashing, and distinct-host replication preference lists
- Strategy Pattern (`EvictionPolicy`): true O(1) `LRUEvictionPolicy` (custom doubly linked list)
  and true O(1) `LFUEvictionPolicy` (`freq -> DLL` + `min_freq` pointer)
- Thread-Safe `CacheNode` with internal Segmented/Striped Locking (`_CacheSegment`),
  lazy TTL expiration, and Redis-style active probabilistic TTL expiration
- Stampede Protection (`SingleflightGroup`) to coalesce concurrent cache misses
- Facade/Coordinator (`DistributedCacheCluster`) with primary-replica failover,
  TTL jitter (anti-avalanche), and graceful key migration on node scale-out
"""

from __future__ import annotations

import bisect
import hashlib
import random
import threading
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Deterministic Hashing & Domain Models
# ---------------------------------------------------------------------------

def deterministic_hash64(value: str) -> int:
    """Return a deterministic 64-bit unsigned integer hash across processes."""
    digest = hashlib.blake2b(value.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, byteorder="big", signed=False)


class EvictionType(Enum):
    LRU = "LRU"
    LFU = "LFU"


@dataclass
class CacheEntry:
    key: str
    value: Any
    expires_at_ms: Optional[int] = None  # None means no TTL

    def is_expired(self, now_ms: int) -> bool:
        return self.expires_at_ms is not None and now_ms >= self.expires_at_ms


@dataclass(frozen=True)
class CacheStats:
    hits: int
    misses: int
    sets: int
    deletes: int
    evictions: int
    expirations: int
    size: int
    capacity: int

    @property
    def hit_ratio(self) -> float:
        total = self.hits + self.misses
        return (self.hits / total) if total > 0 else 0.0


# ---------------------------------------------------------------------------
# 2. Consistent Hashing Ring (Virtual Nodes + Replication Preference List)
# ---------------------------------------------------------------------------

class ConsistentHashRing:
    """Consistent hash ring with virtual nodes and weighted physical nodes."""

    def __init__(self, vnodes_per_weight: int = 150) -> None:
        if vnodes_per_weight <= 0:
            raise ValueError("vnodes_per_weight must be positive")
        self._vnodes_per_weight = vnodes_per_weight
        self._lock = threading.RLock()
        self._sorted_hashes: List[int] = []
        self._ring: Dict[int, str] = {}
        self._node_tokens: Dict[str, List[int]] = {}

    def add_node(self, node_id: str, weight: int = 1) -> None:
        if weight <= 0:
            raise ValueError("weight must be positive")
        with self._lock:
            if node_id in self._node_tokens:
                raise ValueError(f"Node '{node_id}' is already on the ring")
            tokens: List[int] = []
            total_vnodes = weight * self._vnodes_per_weight
            salt = 0
            while len(tokens) < total_vnodes:
                token = deterministic_hash64(f"{node_id}#{salt}")
                salt += 1
                if token in self._ring:
                    continue  # Extremely rare 64-bit collision guard
                self._ring[token] = node_id
                bisect.insort(self._sorted_hashes, token)
                tokens.append(token)
            self._node_tokens[node_id] = tokens

    def remove_node(self, node_id: str) -> None:
        with self._lock:
            tokens = self._node_tokens.pop(node_id, None)
            if tokens is None:
                return
            token_set = set(tokens)
            for token in tokens:
                self._ring.pop(token, None)
            self._sorted_hashes = [h for h in self._sorted_hashes if h not in token_set]

    def get_node(self, key: str) -> Optional[str]:
        with self._lock:
            if not self._sorted_hashes:
                return None
            key_hash = deterministic_hash64(key)
            idx = bisect.bisect_left(self._sorted_hashes, key_hash)
            if idx == len(self._sorted_hashes):
                idx = 0
            return self._ring[self._sorted_hashes[idx]]

    def get_preference_list(self, key: str, count: int) -> List[str]:
        """Return up to `count` distinct physical nodes walking clockwise."""
        if count <= 0:
            return []
        with self._lock:
            if not self._sorted_hashes:
                return []
            target_count = min(count, len(self._node_tokens))
            key_hash = deterministic_hash64(key)
            start_idx = bisect.bisect_left(self._sorted_hashes, key_hash)
            n = len(self._sorted_hashes)

            result: List[str] = []
            seen: Set[str] = set()
            for offset in range(n):
                node_id = self._ring[self._sorted_hashes[(start_idx + offset) % n]]
                if node_id not in seen:
                    seen.add(node_id)
                    result.append(node_id)
                    if len(result) == target_count:
                        break
            return result

    def node_ids(self) -> List[str]:
        with self._lock:
            return list(self._node_tokens.keys())

    def get_ring_distribution(self, keys: Iterable[str]) -> Dict[str, int]:
        counts: Dict[str, int] = {node_id: 0 for node_id in self.node_ids()}
        for key in keys:
            owner = self.get_node(key)
            if owner is not None:
                counts[owner] = counts.get(owner, 0) + 1
        return counts


# ---------------------------------------------------------------------------
# 3. O(1) Eviction Policies (Strategy Pattern — No OrderedDict Shortcuts)
# ---------------------------------------------------------------------------

class EvictionPolicy(ABC):
    """Strategy interface for O(1) cache eviction tracking."""

    @abstractmethod
    def on_access(self, key: str) -> None:
        """Record a cache hit on an existing key."""

    @abstractmethod
    def on_insert(self, key: str) -> None:
        """Record a new key insertion (or update if already present)."""

    @abstractmethod
    def on_remove(self, key: str) -> None:
        """Remove a key from eviction tracking (e.g., explicit delete or TTL expiry)."""

    @abstractmethod
    def pop_eviction_candidate(self) -> Optional[str]:
        """Select, unlink, and return the next key to evict, or None if empty."""

    @abstractmethod
    def clear(self) -> None:
        """Reset policy state."""


class _LRUNode:
    __slots__ = ("key", "prev", "next")

    def __init__(self, key: Optional[str] = None) -> None:
        self.key = key
        self.prev: Optional[_LRUNode] = None
        self.next: Optional[_LRUNode] = None


class LRUEvictionPolicy(EvictionPolicy):
    """Strict O(1) LRU implemented with a HashMap + Doubly Linked List."""

    def __init__(self) -> None:
        self._nodes: Dict[str, _LRUNode] = {}
        self._head = _LRUNode()  # Sentinel: head.next is Most Recently Used (MRU)
        self._tail = _LRUNode()  # Sentinel: tail.prev is Least Recently Used (LRU)
        self._head.next = self._tail
        self._tail.prev = self._head

    def _add_to_front(self, node: _LRUNode) -> None:
        first = self._head.next
        assert first is not None
        node.prev = self._head
        node.next = first
        self._head.next = node
        first.prev = node

    def _unlink(self, node: _LRUNode) -> None:
        prev_node = node.prev
        next_node = node.next
        assert prev_node is not None and next_node is not None
        prev_node.next = next_node
        next_node.prev = prev_node
        node.prev = None
        node.next = None

    def on_access(self, key: str) -> None:
        node = self._nodes.get(key)
        if node is None:
            return
        self._unlink(node)
        self._add_to_front(node)

    def on_insert(self, key: str) -> None:
        if key in self._nodes:
            self.on_access(key)
            return
        node = _LRUNode(key)
        self._nodes[key] = node
        self._add_to_front(node)

    def on_remove(self, key: str) -> None:
        node = self._nodes.pop(key, None)
        if node is not None:
            self._unlink(node)

    def pop_eviction_candidate(self) -> Optional[str]:
        lru_node = self._tail.prev
        if lru_node is None or lru_node is self._head or lru_node.key is None:
            return None
        key = lru_node.key
        self._unlink(lru_node)
        self._nodes.pop(key, None)
        return key

    def clear(self) -> None:
        self._nodes.clear()
        self._head.next = self._tail
        self._tail.prev = self._head


class _LFUNode:
    __slots__ = ("key", "freq", "prev", "next")

    def __init__(self, key: Optional[str] = None, freq: int = 1) -> None:
        self.key = key
        self.freq = freq
        self.prev: Optional[_LFUNode] = None
        self.next: Optional[_LFUNode] = None


class _LFUDoublyLinkedList:
    """Recency-ordered doubly linked list for a single LFU frequency bucket."""

    def __init__(self) -> None:
        self._head = _LFUNode(freq=0)
        self._tail = _LFUNode(freq=0)
        self._head.next = self._tail
        self._tail.prev = self._head
        self._size = 0

    def is_empty(self) -> bool:
        return self._size == 0

    def add_front(self, node: _LFUNode) -> None:
        first = self._head.next
        assert first is not None
        node.prev = self._head
        node.next = first
        self._head.next = node
        first.prev = node
        self._size += 1

    def remove(self, node: _LFUNode) -> None:
        prev_node = node.prev
        next_node = node.next
        assert prev_node is not None and next_node is not None
        prev_node.next = next_node
        next_node.prev = prev_node
        node.prev = None
        node.next = None
        self._size -= 1

    def pop_back(self) -> Optional[_LFUNode]:
        if self._size == 0:
            return None
        lru_node = self._tail.prev
        if lru_node is None or lru_node is self._head:
            return None
        self.remove(lru_node)
        return lru_node


class LFUEvictionPolicy(EvictionPolicy):
    """Strict O(1) LFU with LRU tie-breaking inside each frequency bucket."""

    def __init__(self) -> None:
        self._nodes: Dict[str, _LFUNode] = {}
        self._freq_lists: Dict[int, _LFUDoublyLinkedList] = {}
        self._min_freq = 0

    def _increment_freq(self, node: _LFUNode) -> None:
        old_freq = node.freq
        old_list = self._freq_lists[old_freq]
        old_list.remove(node)
        if old_list.is_empty():
            del self._freq_lists[old_freq]
            if self._min_freq == old_freq:
                self._min_freq += 1

        new_freq = old_freq + 1
        node.freq = new_freq
        if new_freq not in self._freq_lists:
            self._freq_lists[new_freq] = _LFUDoublyLinkedList()
        self._freq_lists[new_freq].add_front(node)

    def on_access(self, key: str) -> None:
        node = self._nodes.get(key)
        if node is not None:
            self._increment_freq(node)

    def on_insert(self, key: str) -> None:
        if key in self._nodes:
            self._increment_freq(self._nodes[key])
            return
        node = _LFUNode(key=key, freq=1)
        self._nodes[key] = node
        if 1 not in self._freq_lists:
            self._freq_lists[1] = _LFUDoublyLinkedList()
        self._freq_lists[1].add_front(node)
        self._min_freq = 1

    def on_remove(self, key: str) -> None:
        node = self._nodes.pop(key, None)
        if node is None:
            return
        freq_list = self._freq_lists.get(node.freq)
        if freq_list is not None:
            freq_list.remove(node)
            if freq_list.is_empty():
                del self._freq_lists[node.freq]
                if not self._freq_lists:
                    self._min_freq = 0
                elif self._min_freq == node.freq:
                    self._min_freq = min(self._freq_lists)

    def pop_eviction_candidate(self) -> Optional[str]:
        if not self._freq_lists:
            return None
        if self._min_freq not in self._freq_lists:
            self._min_freq = min(self._freq_lists)
        bucket = self._freq_lists[self._min_freq]
        victim = bucket.pop_back()
        if victim is None or victim.key is None:
            return None
        self._nodes.pop(victim.key, None)
        if bucket.is_empty():
            del self._freq_lists[self._min_freq]
            self._min_freq = min(self._freq_lists) if self._freq_lists else 0
        return victim.key

    def clear(self) -> None:
        self._nodes.clear()
        self._freq_lists.clear()
        self._min_freq = 0


def _create_eviction_policy(eviction_type: EvictionType) -> EvictionPolicy:
    if eviction_type == EvictionType.LRU:
        return LRUEvictionPolicy()
    if eviction_type == EvictionType.LFU:
        return LFUEvictionPolicy()
    raise ValueError(f"Unsupported eviction type: {eviction_type}")


# ---------------------------------------------------------------------------
# 4. Segmented Thread-Safe Cache Node (Striped Locking + Lazy/Active TTL)
# ---------------------------------------------------------------------------

_SENTINEL_MISSING = object()


class _CacheSegment:
    """Independent lock-protected cache shard inside a CacheNode."""

    def __init__(self, capacity: int, eviction_type: EvictionType) -> None:
        if capacity <= 0:
            raise ValueError("Segment capacity must be positive")
        self._capacity = capacity
        self._lock = threading.RLock()
        self._entries: Dict[str, CacheEntry] = {}
        self._ttl_keys: Set[str] = set()
        self._policy = _create_eviction_policy(eviction_type)

        self.hits = 0
        self.misses = 0
        self.sets = 0
        self.deletes = 0
        self.evictions = 0
        self.expirations = 0

    def get(self, key: str, now_ms: int) -> Any:
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                self.misses += 1
                return _SENTINEL_MISSING
            if entry.is_expired(now_ms):
                self._remove_internal(key)
                self.expirations += 1
                self.misses += 1
                return _SENTINEL_MISSING
            self.hits += 1
            self._policy.on_access(key)
            return entry.value

    def put(self, key: str, value: Any, expires_at_ms: Optional[int], now_ms: int) -> None:
        with self._lock:
            self.sets += 1
            if key in self._entries:
                self._entries[key] = CacheEntry(key=key, value=value, expires_at_ms=expires_at_ms)
                self._update_ttl_index(key, expires_at_ms)
                self._policy.on_access(key)
                return

            if len(self._entries) >= self._capacity:
                # Try evicting an expired item first if present, else use eviction policy.
                self._evict_one(now_ms)

            self._entries[key] = CacheEntry(key=key, value=value, expires_at_ms=expires_at_ms)
            self._update_ttl_index(key, expires_at_ms)
            self._policy.on_insert(key)

    def delete(self, key: str) -> bool:
        with self._lock:
            if key not in self._entries:
                return False
            self._remove_internal(key)
            self.deletes += 1
            return True

    def purge_expired_sample(self, now_ms: int, sample_size: int = 20, max_rounds: int = 4) -> int:
        """Redis-style probabilistic active TTL expiration."""
        purged_total = 0
        with self._lock:
            for _ in range(max_rounds):
                if not self._ttl_keys:
                    break
                k = min(sample_size, len(self._ttl_keys))
                sampled = random.sample(tuple(self._ttl_keys), k)
                purged_round = 0
                for key in sampled:
                    entry = self._entries.get(key)
                    if entry is not None and entry.is_expired(now_ms):
                        self._remove_internal(key)
                        self.expirations += 1
                        purged_round += 1
                purged_total += purged_round
                # Stop once expired density drops to <= 25%
                if purged_round * 4 <= k:
                    break
        return purged_total

    def snapshot_entries(self, now_ms: int) -> List[CacheEntry]:
        with self._lock:
            valid: List[CacheEntry] = []
            expired_keys: List[str] = []
            for key, entry in self._entries.items():
                if entry.is_expired(now_ms):
                    expired_keys.append(key)
                else:
                    valid.append(entry)
            for key in expired_keys:
                self._remove_internal(key)
                self.expirations += 1
            return valid

    def stats(self) -> CacheStats:
        with self._lock:
            return CacheStats(
                hits=self.hits,
                misses=self.misses,
                sets=self.sets,
                deletes=self.deletes,
                evictions=self.evictions,
                expirations=self.expirations,
                size=len(self._entries),
                capacity=self._capacity,
            )

    def _update_ttl_index(self, key: str, expires_at_ms: Optional[int]) -> None:
        if expires_at_ms is not None:
            self._ttl_keys.add(key)
        else:
            self._ttl_keys.discard(key)

    def _remove_internal(self, key: str) -> None:
        self._entries.pop(key, None)
        self._ttl_keys.discard(key)
        self._policy.on_remove(key)

    def _evict_one(self, now_ms: int) -> None:
        # Opportunistically evict any expired key in a tiny sample before evicting live data.
        if self._ttl_keys:
            for key in list(self._ttl_keys)[:4]:
                entry = self._entries.get(key)
                if entry is not None and entry.is_expired(now_ms):
                    self._remove_internal(key)
                    self.expirations += 1
                    return

        victim_key = self._policy.pop_eviction_candidate()
        if victim_key is not None:
            self._entries.pop(victim_key, None)
            self._ttl_keys.discard(victim_key)
            self.evictions += 1


class CacheNode:
    """Single distributed cache node partitioned into striped lock segments."""

    def __init__(
        self,
        node_id: str,
        capacity: int,
        eviction_type: EvictionType = EvictionType.LRU,
        num_segments: int = 16,
        clock_ms: Optional[Callable[[], int]] = None,
    ) -> None:
        if capacity <= 0:
            raise ValueError("Node capacity must be positive")
        if num_segments <= 0:
            raise ValueError("num_segments must be positive")
        self.node_id = node_id
        self.capacity = capacity
        self.eviction_type = eviction_type
        self.healthy = True
        self._clock_ms = clock_ms or (lambda: int(time.monotonic() * 1000))

        # Avoid zero-capacity segments when capacity < num_segments.
        effective_segments = min(num_segments, capacity)
        base_cap, remainder = divmod(capacity, effective_segments)
        self._segments = [
            _CacheSegment(base_cap + (1 if i < remainder else 0), eviction_type)
            for i in range(effective_segments)
        ]

    def _segment_for(self, key: str) -> _CacheSegment:
        idx = deterministic_hash64(key) % len(self._segments)
        return self._segments[idx]

    def get(self, key: str) -> Tuple[bool, Any]:
        now_ms = self._clock_ms()
        value = self._segment_for(key).get(key, now_ms)
        if value is _SENTINEL_MISSING:
            return False, None
        return True, value

    def put(self, key: str, value: Any, ttl_ms: Optional[int] = None) -> None:
        now_ms = self._clock_ms()
        expires_at_ms = (now_ms + ttl_ms) if ttl_ms is not None else None
        self._segment_for(key).put(key, value, expires_at_ms, now_ms)

    def put_entry(self, entry: CacheEntry) -> None:
        now_ms = self._clock_ms()
        if entry.is_expired(now_ms):
            return
        self._segment_for(entry.key).put(entry.key, entry.value, entry.expires_at_ms, now_ms)

    def delete(self, key: str) -> bool:
        return self._segment_for(key).delete(key)

    def purge_expired_sample(self, sample_size: int = 20) -> int:
        now_ms = self._clock_ms()
        return sum(seg.purge_expired_sample(now_ms, sample_size=sample_size) for seg in self._segments)

    def snapshot_entries(self) -> List[CacheEntry]:
        now_ms = self._clock_ms()
        entries: List[CacheEntry] = []
        for seg in self._segments:
            entries.extend(seg.snapshot_entries(now_ms))
        return entries

    def stats(self) -> CacheStats:
        seg_stats = [seg.stats() for seg in self._segments]
        return CacheStats(
            hits=sum(s.hits for s in seg_stats),
            misses=sum(s.misses for s in seg_stats),
            sets=sum(s.sets for s in seg_stats),
            deletes=sum(s.deletes for s in seg_stats),
            evictions=sum(s.evictions for s in seg_stats),
            expirations=sum(s.expirations for s in seg_stats),
            size=sum(s.size for s in seg_stats),
            capacity=self.capacity,
        )


# ---------------------------------------------------------------------------
# 5. Stampede Protection (Singleflight Request Coalescing)
# ---------------------------------------------------------------------------

class _InFlightCall:
    def __init__(self) -> None:
        self.event = threading.Event()
        self.result: Any = None
        self.error: Optional[BaseException] = None


class SingleflightGroup:
    """Coalesces concurrent origin loads for the same key into a single execution."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._calls: Dict[str, _InFlightCall] = {}
        self.coalesced_waiters = 0

    def do(self, key: str, loader: Callable[[], Any]) -> Any:
        with self._lock:
            existing = self._calls.get(key)
            if existing is not None:
                self.coalesced_waiters += 1
                is_leader = False
                call = existing
            else:
                call = _InFlightCall()
                self._calls[key] = call
                is_leader = True

        if not is_leader:
            call.event.wait()
            if call.error is not None:
                raise call.error
            return call.result

        try:
            call.result = loader()
            return call.result
        except BaseException as exc:
            call.error = exc
            raise
        finally:
            with self._lock:
                self._calls.pop(key, None)
            call.event.set()


# ---------------------------------------------------------------------------
# 6. Distributed Cache Cluster Facade (Routing, Replication, Failover, Migration)
# ---------------------------------------------------------------------------

class DistributedCacheCluster:
    """Coordinates Consistent Hash Ring routing, replication, failover, and stampede protection."""

    def __init__(
        self,
        replication_factor: int = 2,
        vnodes_per_weight: int = 150,
        ttl_jitter_ratio: float = 0.0,
    ) -> None:
        if replication_factor <= 0:
            raise ValueError("replication_factor must be positive")
        if not (0.0 <= ttl_jitter_ratio <= 0.5):
            raise ValueError("ttl_jitter_ratio must be in [0.0, 0.5]")
        self._replication_factor = replication_factor
        self._ttl_jitter_ratio = ttl_jitter_ratio
        self._ring = ConsistentHashRing(vnodes_per_weight=vnodes_per_weight)
        self._nodes: Dict[str, CacheNode] = {}
        self._lock = threading.RLock()
        self._singleflight = SingleflightGroup()

    @property
    def ring(self) -> ConsistentHashRing:
        return self._ring

    @property
    def coalesced_waiters(self) -> int:
        return self._singleflight.coalesced_waiters

    def add_node(self, node: CacheNode, weight: int = 1, migrate: bool = False) -> int:
        """Add a node to the cluster, optionally migrating newly owned keys."""
        migrated_count = 0
        with self._lock:
            if node.node_id in self._nodes:
                raise ValueError(f"Node '{node.node_id}' already registered")
            self._nodes[node.node_id] = node
            self._ring.add_node(node.node_id, weight=weight)

            if migrate and len(self._nodes) > 1:
                for other_id, other_node in self._nodes.items():
                    if other_id == node.node_id or not other_node.healthy:
                        continue
                    for entry in other_node.snapshot_entries():
                        pref = self._ring.get_preference_list(entry.key, self._replication_factor)
                        if node.node_id in pref:
                            node.put_entry(entry)
                            migrated_count += 1
                        if pref and pref[0] != other_id and other_id not in pref:
                            other_node.delete(entry.key)
        return migrated_count

    def remove_node(self, node_id: str) -> None:
        with self._lock:
            self._ring.remove_node(node_id)
            self._nodes.pop(node_id, None)

    def set_node_health(self, node_id: str, healthy: bool) -> None:
        with self._lock:
            node = self._nodes.get(node_id)
            if node is None:
                raise KeyError(f"Unknown node: {node_id}")
            node.healthy = healthy

    def get(self, key: str) -> Tuple[bool, Any]:
        pref_nodes = self._resolve_healthy_nodes(key)
        for idx, node in enumerate(pref_nodes):
            found, value = node.get(key)
            if found:
                # Lightweight read-repair if a fallback replica had the value and primary was healthy.
                if idx > 0 and pref_nodes[0].healthy and pref_nodes[0] is not node:
                    pref_nodes[0].put(key, value)
                return True, value
        return False, None

    def put(self, key: str, value: Any, ttl_ms: Optional[int] = None) -> int:
        effective_ttl = self._apply_ttl_jitter(ttl_ms)
        pref_nodes = self._resolve_healthy_nodes(key)
        for node in pref_nodes:
            node.put(key, value, ttl_ms=effective_ttl)
        return len(pref_nodes)

    def delete(self, key: str) -> bool:
        pref_nodes = self._resolve_healthy_nodes(key)
        deleted_any = False
        for node in pref_nodes:
            if node.delete(key):
                deleted_any = True
        return deleted_any

    def get_or_load(
        self,
        key: str,
        loader: Callable[[str], Any],
        ttl_ms: Optional[int] = None,
    ) -> Any:
        """Cache-Aside read protected by Singleflight stampede coalescing."""
        found, value = self.get(key)
        if found:
            return value

        def _load_and_fill() -> Any:
            # Double-check after entering singleflight in case a concurrent fill just finished.
            hit, cached = self.get(key)
            if hit:
                return cached
            loaded = loader(key)
            self.put(key, loaded, ttl_ms=ttl_ms)
            return loaded

        return self._singleflight.do(key, _load_and_fill)

    def _resolve_healthy_nodes(self, key: str) -> List[CacheNode]:
        with self._lock:
            # Fetch extra candidates in case primary/replicas are marked unhealthy.
            total_nodes = len(self._nodes)
            pref_ids = self._ring.get_preference_list(key, total_nodes)
            healthy: List[CacheNode] = []
            for nid in pref_ids:
                node = self._nodes.get(nid)
                if node is not None and node.healthy:
                    healthy.append(node)
                    if len(healthy) == self._replication_factor:
                        break
            return healthy

    def _apply_ttl_jitter(self, ttl_ms: Optional[int]) -> Optional[int]:
        if ttl_ms is None or self._ttl_jitter_ratio == 0.0:
            return ttl_ms
        jitter = random.randint(0, max(1, int(ttl_ms * self._ttl_jitter_ratio)))
        return ttl_ms + jitter


# ---------------------------------------------------------------------------
# 7. Verification Suite
# ---------------------------------------------------------------------------

class _FakeClock:
    def __init__(self, start_ms: int = 10_000) -> None:
        self.now_ms = start_ms

    def __call__(self) -> int:
        return self.now_ms

    def advance(self, delta_ms: int) -> None:
        self.now_ms += delta_ms


def run_tests() -> None:
    # 1. O(1) LRU Eviction & Access Promotion
    lru = CacheNode("lru-1", capacity=3, eviction_type=EvictionType.LRU, num_segments=1)
    lru.put("a", 1)
    lru.put("b", 2)
    lru.put("c", 3)
    assert lru.get("a") == (True, 1)  # Promotes "a" -> "b" is now LRU
    lru.put("d", 4)                   # Evicts "b"
    assert lru.get("b") == (False, None)
    assert lru.get("a") == (True, 1)
    assert lru.get("c") == (True, 3)
    assert lru.get("d") == (True, 4)

    # 2. O(1) LFU Eviction & LRU Tie-Breaking
    lfu = CacheNode("lfu-1", capacity=3, eviction_type=EvictionType.LFU, num_segments=1)
    lfu.put("x", 10)
    lfu.put("y", 20)
    lfu.put("z", 30)
    # Bump frequencies: x=3, y=2, z=1
    assert lfu.get("x")[0] and lfu.get("x")[0]
    assert lfu.get("y")[0]
    lfu.put("w", 40)  # Evicts "z" (freq=1), even though "x"/"y" were inserted earlier
    assert lfu.get("z") == (False, None)
    assert lfu.get("x") == (True, 10)
    assert lfu.get("y") == (True, 20)
    assert lfu.get("w") == (True, 40)

    # 3. Lazy + Active Probabilistic TTL Expiration
    clock = _FakeClock(start_ms=100_000)
    ttl_node = CacheNode("ttl-1", capacity=100, num_segments=4, clock_ms=clock)
    for i in range(40):
        ttl_node.put(f"short:{i}", i, ttl_ms=500)
    for i in range(10):
        ttl_node.put(f"long:{i}", i, ttl_ms=10_000)

    clock.advance(600)
    # Active sweep purges expired short keys without touching long keys
    purged = ttl_node.purge_expired_sample(sample_size=20)
    assert purged > 0
    assert ttl_node.get("long:0") == (True, 0)
    # Lazy expiration still catches any un-swept expired key
    assert ttl_node.get("short:0") == (False, None)

    # 4. Consistent Hash Ring Uniformity & Minimal Rebalancing (K / N)
    ring = ConsistentHashRing(vnodes_per_weight=150)
    for nid in ("cache-1", "cache-2", "cache-3", "cache-4"):
        ring.add_node(nid)
    test_keys = [f"user:{i}" for i in range(4000)]
    before_owners = {k: ring.get_node(k) for k in test_keys}
    dist = ring.get_ring_distribution(test_keys)
    # Each of 4 nodes should hold roughly 1000 keys (within +/- 25%)
    for nid, count in dist.items():
        assert 750 <= count <= 1250, f"Skewed distribution on {nid}: {count}"

    # Add 5th node -> roughly 1/5 (~20%) of keys should move (modulo hashing would move ~80%!)
    ring.add_node("cache-5")
    moved = sum(1 for k in test_keys if ring.get_node(k) != before_owners[k])
    moved_ratio = moved / len(test_keys)
    assert 0.12 <= moved_ratio <= 0.28, f"Expected ~20% key movement, got {moved_ratio:.2%}"

    # 5. Preference List Returns Distinct Physical Nodes
    pref = ring.get_preference_list("hot-key", count=3)
    assert len(pref) == 3 and len(set(pref)) == 3

    # 6. Cluster Replication, Failover & Graceful Node Scale-Out Migration
    cluster = DistributedCacheCluster(replication_factor=2, vnodes_per_weight=100)
    for idx in range(1, 4):
        cluster.add_node(CacheNode(f"node-{idx}", capacity=500, clock_ms=clock))

    for i in range(50):
        assert cluster.put(f"item:{i}", f"val:{i}") == 2

    # Kill primary of "item:7" -> read must still succeed from replica
    item7_pref = cluster.ring.get_preference_list("item:7", 2)
    cluster.set_node_health(item7_pref[0], False)
    assert cluster.get("item:7") == (True, "val:7")
    cluster.set_node_health(item7_pref[0], True)

    # Add 4th node with migration -> new node receives its owned entries
    node4 = CacheNode("node-4", capacity=500, clock_ms=clock)
    migrated = cluster.add_node(node4, migrate=True)
    assert migrated > 0 and node4.stats().size > 0

    # 7. Singleflight Stampede Protection (20 concurrent misses -> 1 DB load)
    db_calls = 0
    db_lock = threading.Lock()

    def slow_db_loader(k: str) -> str:
        nonlocal db_calls
        time.sleep(0.05)
        with db_lock:
            db_calls += 1
        return f"origin:{k}"

    results: List[str] = []
    res_lock = threading.Lock()
    barrier = threading.Barrier(20)

    def stampede_worker() -> None:
        barrier.wait()
        val = cluster.get_or_load("viral:celebrity", slow_db_loader, ttl_ms=5000)
        with res_lock:
            results.append(val)

    threads = [threading.Thread(target=stampede_worker) for _ in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert db_calls == 1, f"Expected 1 origin DB load via singleflight, got {db_calls}"
    assert results == ["origin:viral:celebrity"] * 20
    assert cluster.coalesced_waiters >= 1

    # 8. Multi-Threaded Segmented CacheNode Stress Test
    conc_node = CacheNode("conc", capacity=64, eviction_type=EvictionType.LRU, num_segments=8)

    def stress_worker(tid: int) -> None:
        for i in range(200):
            k = f"k:{(tid * 13 + i) % 100}"
            conc_node.put(k, i)
            conc_node.get(k)
            if i % 7 == 0:
                conc_node.delete(k)

    stress_threads = [threading.Thread(target=stress_worker, args=(t,)) for t in range(16)]
    for t in stress_threads:
        t.start()
    for t in stress_threads:
        t.join()

    stats = conc_node.stats()
    assert stats.size <= stats.capacity
    assert stats.evictions > 0

    print(
        "All Distributed Cache LLD tests passed "
        f"(LRU, LFU, TTL active+lazy, Consistent Hash K/N={moved_ratio:.1%}, "
        "Replica Failover, Migration, Singleflight 20->1, Segmented Concurrency)."
    )


if __name__ == "__main__":
    run_tests()
