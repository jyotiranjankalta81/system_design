"""Low-Level Design (LLD) reference implementation for Search Autocomplete (Typeahead).

Demonstrates:
- Immutable `TrieSnapshot` with precomputed Top-K suggestions at every node for O(P) lookup
- Bounded Levenshtein (edit distance <= 1) fuzzy fallback when exact prefix misses
- Exponential time-decay query aggregator (`QueryFrequencyStore`)
- Real-Time Trending Overlay merged with Base Snapshot at query time
- `SafetyFilter` blocking profanity and PII patterns (emails, SSN/phone-like sequences)
- Zero-downtime Blue-Green atomic snapshot swap (`AutocompleteService`) + hot-prefix cache
"""

from __future__ import annotations

import math
import re
import threading
import time
from abc import ABC, abstractmethod
from collections import OrderedDict
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Domain Models & Safety Filter
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Suggestion:
    term: str
    score: float


class SafetyFilter(ABC):
    @abstractmethod
    def is_allowed(self, query: str) -> bool:
        """Return True if the query is safe to suggest."""


class BlocklistSafetyFilter(SafetyFilter):
    """Blocks banned terms and common PII patterns (emails, SSN/card-like digit runs)."""

    _EMAIL_RE = re.compile(r"[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}")
    _LONG_DIGITS_RE = re.compile(r"\b\d{4}[-\s]?\d{2,4}[-\s]?\d{4}\b")

    def __init__(self, banned_words: Optional[Set[str]] = None) -> None:
        self._banned = {w.lower() for w in (banned_words or set())}

    def add_banned_term(self, term: str) -> None:
        self._banned.add(term.lower().strip())

    def is_allowed(self, query: str) -> bool:
        q = query.strip().lower()
        if not q or len(q) > 100:
            return False
        if self._EMAIL_RE.search(q) or self._LONG_DIGITS_RE.search(q):
            return False
        tokens = set(re.findall(r"[a-z0-9]+", q))
        if tokens & self._banned:
            return False
        for banned in self._banned:
            if " " in banned and banned in q:
                return False
        return True


# ---------------------------------------------------------------------------
# 2. Immutable Trie Snapshot with Precomputed Top-K (O(P) Lookup)
# ---------------------------------------------------------------------------

class _TrieNode:
    __slots__ = ("children", "top_k", "is_terminal", "score")

    def __init__(self) -> None:
        self.children: Dict[str, _TrieNode] = {}
        self.top_k: List[Suggestion] = []
        self.is_terminal: bool = False
        self.score: float = 0.0


class TrieSnapshot:
    """Read-only Trie snapshot with precomputed Top-K per node."""

    def __init__(
        self,
        items: List[Tuple[str, float]],
        top_k_per_node: int = 10,
        max_prefix_len: int = 50,
    ) -> None:
        self._root = _TrieNode()
        self._top_k = top_k_per_node
        self._max_prefix_len = max_prefix_len
        self._term_count = 0

        # Insert sorted or any order; maintain sorted top_k on every visited node
        for term, score in items:
            self._insert(term, score)

    def _insert(self, term: str, score: float) -> None:
        cleaned = " ".join(term.strip().lower().split())
        if not cleaned or score <= 0:
            return
        self._term_count += 1
        node = self._root
        self._update_node_top_k(node, cleaned, score)

        for ch in cleaned[: self._max_prefix_len]:
            child = node.children.get(ch)
            if child is None:
                child = _TrieNode()
                node.children[ch] = child
            node = child
            self._update_node_top_k(node, cleaned, score)

        node.is_terminal = True
        node.score = score

    def _update_node_top_k(self, node: _TrieNode, term: str, score: float) -> None:
        # Replace if term already exists in top_k, otherwise insert & trim
        filtered = [s for s in node.top_k if s.term != term]
        filtered.append(Suggestion(term=term, score=score))
        filtered.sort(key=lambda s: (-s.score, s.term))
        node.top_k = filtered[: self._top_k]

    def lookup(self, prefix: str, limit: int = 10) -> List[Suggestion]:
        cleaned = " ".join(prefix.strip().lower().split())[: self._max_prefix_len]
        if not cleaned:
            return self._root.top_k[:limit]
        node = self._root
        for ch in cleaned:
            node = node.children.get(ch)
            if node is None:
                return []
        return node.top_k[:limit]

    def fuzzy_lookup(self, prefix: str, limit: int = 5, max_edits: int = 1) -> List[Suggestion]:
        """Bounded edit-distance prefix fallback when exact match has insufficient results."""
        cleaned = " ".join(prefix.strip().lower().split())[: self._max_prefix_len]
        if not cleaned:
            return []
        best: Dict[str, float] = {}

        def dfs(node: _TrieNode, idx: int, edits_left: int) -> None:
            if idx == len(cleaned):
                for s in node.top_k:
                    if s.score > best.get(s.term, -1.0):
                        best[s.term] = s.score
                return
            target_ch = cleaned[idx]
            # 1. Exact character match
            if target_ch in node.children:
                dfs(node.children[target_ch], idx + 1, edits_left)
            if edits_left <= 0:
                return
            # 2. Deletion (skip char in query)
            dfs(node, idx + 1, edits_left - 1)
            # 3. Substitution or Insertion
            for ch, child in node.children.items():
                if ch != target_ch:
                    dfs(child, idx + 1, edits_left - 1)  # substitution
                dfs(child, idx, edits_left - 1)          # insertion

        dfs(self._root, 0, max_edits)
        ranked = [Suggestion(term=t, score=sc) for t, sc in best.items()]
        ranked.sort(key=lambda s: (-s.score, s.term))
        return ranked[:limit]

    @property
    def term_count(self) -> int:
        return self._term_count


# ---------------------------------------------------------------------------
# 3. Time-Decayed Frequency Store & Hot-Prefix Cache
# ---------------------------------------------------------------------------

class DecayedFrequencyStore:
    """Tracks query popularity with exponential time decay."""

    def __init__(
        self,
        half_life_seconds: float = 7 * 86400.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._lambda = math.log(2.0) / max(1.0, half_life_seconds)
        self._clock = clock
        self._lock = threading.Lock()
        # term -> (decayed_score, last_updated_ts)
        self._counts: Dict[str, Tuple[float, float]] = {}

    def record(self, term: str, weight: float = 1.0) -> None:
        now = self._clock()
        with self._lock:
            old_score, last_ts = self._counts.get(term, (0.0, now))
            dt = max(0.0, now - last_ts)
            decayed = old_score * math.exp(-self._lambda * dt) + weight
            self._counts[term] = (decayed, now)

    def snapshot_scores(self, min_score: float = 0.01) -> List[Tuple[str, float]]:
        now = self._clock()
        items: List[Tuple[str, float]] = []
        with self._lock:
            for term, (score, last_ts) in self._counts.items():
                current = score * math.exp(-self._lambda * max(0.0, now - last_ts))
                if current >= min_score:
                    items.append((term, current))
        return items


class PrefixCache:
    """Thread-safe bounded LRU cache for hot short prefixes."""

    def __init__(self, capacity: int = 1024, ttl_seconds: float = 15.0) -> None:
        self._capacity = capacity
        self._ttl = ttl_seconds
        self._lock = threading.Lock()
        self._data: OrderedDict[Tuple[str, int], Tuple[float, List[Suggestion]]] = OrderedDict()

    def get(self, prefix: str, limit: int) -> Optional[List[Suggestion]]:
        now = time.monotonic()
        key = (prefix, limit)
        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                return None
            exp, vals = entry
            if now >= exp:
                del self._data[key]
                return None
            self._data.move_to_end(key)
            return vals

    def put(self, prefix: str, limit: int, vals: List[Suggestion]) -> None:
        key = (prefix, limit)
        with self._lock:
            self._data[key] = (time.monotonic() + self._ttl, vals)
            self._data.move_to_end(key)
            if len(self._data) > self._capacity:
                self._data.popitem(last=False)

    def invalidate_all(self) -> None:
        with self._lock:
            self._data.clear()


# ---------------------------------------------------------------------------
# 4. Autocomplete Service (Atomic Blue-Green Swap + Trending Overlay)
# ---------------------------------------------------------------------------

class AutocompleteService:
    """Coordinates lock-free Trie reads, safety filtering, trending overlay, and rebuilds."""

    def __init__(
        self,
        safety_filter: Optional[SafetyFilter] = None,
        half_life_seconds: float = 7 * 86400.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._filter = safety_filter or BlocklistSafetyFilter()
        self._freq_store = DecayedFrequencyStore(half_life_seconds=half_life_seconds, clock=clock)
        self._trending_lock = threading.Lock()
        self._trending_counts: Dict[str, float] = {}

        # Active immutable snapshots (swapped atomically without blocking readers)
        self._base_trie = TrieSnapshot([])
        self._trending_trie = TrieSnapshot([])
        self._cache = PrefixCache()

    def record_search(self, query: str, count: float = 1.0, is_trending_signal: bool = True) -> bool:
        cleaned = " ".join(query.strip().lower().split())
        if not self._filter.is_allowed(cleaned):
            return False
        self._freq_store.record(cleaned, weight=count)
        if is_trending_signal:
            with self._trending_lock:
                self._trending_counts[cleaned] = self._trending_counts.get(cleaned, 0.0) + count
        return True

    def rebuild_base_snapshot(self, top_k_per_node: int = 10) -> int:
        """Build new base Trie in background and swap atomically."""
        items = [
            (term, score)
            for term, score in self._freq_store.snapshot_scores()
            if self._filter.is_allowed(term)
        ]
        new_snapshot = TrieSnapshot(items, top_k_per_node=top_k_per_node)
        self._base_trie = new_snapshot  # Atomic reference swap in Python
        self._cache.invalidate_all()
        return new_snapshot.term_count

    def refresh_trending_overlay(self, boost_multiplier: float = 5.0) -> int:
        """Publish fast-moving trending overlay without rebuilding the full base Trie."""
        with self._trending_lock:
            items = [
                (term, cnt * boost_multiplier)
                for term, cnt in self._trending_counts.items()
                if self._filter.is_allowed(term)
            ]
            self._trending_counts.clear()
        self._trending_trie = TrieSnapshot(items, top_k_per_node=10)
        self._cache.invalidate_all()
        return self._trending_trie.term_count

    def suggest(self, prefix: str, limit: int = 5, enable_fuzzy: bool = True) -> List[Suggestion]:
        if limit <= 0:
            return []
        cleaned = " ".join(prefix.strip().lower().split())
        cached = self._cache.get(cleaned, limit)
        if cached is not None:
            return cached

        # Lock-free reads from current immutable snapshots
        base_snap = self._base_trie
        trend_snap = self._trending_trie

        merged: Dict[str, float] = {}
        for s in base_snap.lookup(cleaned, limit * 2):
            if self._filter.is_allowed(s.term):
                merged[s.term] = max(merged.get(s.term, 0.0), s.score)
        for s in trend_snap.lookup(cleaned, limit * 2):
            if self._filter.is_allowed(s.term):
                merged[s.term] = merged.get(s.term, 0.0) + s.score

        if len(merged) < limit and enable_fuzzy and len(cleaned) >= 3:
            for s in base_snap.fuzzy_lookup(cleaned, limit=limit, max_edits=1):
                if self._filter.is_allowed(s.term) and s.term not in merged:
                    # Slight penalty for fuzzy correction vs exact prefix
                    merged[s.term] = s.score * 0.8

        results = [Suggestion(term=t, score=round(sc, 3)) for t, sc in merged.items()]
        results.sort(key=lambda s: (-s.score, s.term))
        final = results[:limit]
        self._cache.put(cleaned, limit, final)
        return final


# ---------------------------------------------------------------------------
# 5. Verification & Demo Suite
# ---------------------------------------------------------------------------

class FakeClock:
    def __init__(self, start: float = 1_700_000_000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def run_tests() -> None:
    clock = FakeClock()
    safety = BlocklistSafetyFilter(banned_words={"badword", "forbidden phrase"})
    svc = AutocompleteService(safety_filter=safety, half_life_seconds=86400.0, clock=clock)

    # 1. Safety filtering (profanity + PII)
    assert svc.record_search("badword tutorial") is False
    assert svc.record_search("alice@example.com") is False
    assert svc.record_search("1234 5678 9012") is False
    assert svc.record_search("system design interview", count=100) is True
    assert svc.record_search("system design primer", count=60) is True
    assert svc.record_search("systems programming", count=40) is True
    assert svc.record_search("sysadmin tools", count=20) is True

    count = svc.rebuild_base_snapshot()
    assert count == 4

    # 2. O(P) exact prefix Top-K ordering
    res = svc.suggest("sys", limit=3)
    assert [s.term for s in res] == [
        "system design interview",
        "system design primer",
        "systems programming",
    ]

    # 3. Real-time trending overlay boosts breaking query immediately without full rebuild
    svc.record_search("system outage status", count=50)
    svc.refresh_trending_overlay(boost_multiplier=5.0)  # 250 effective score
    res_trend = svc.suggest("sys", limit=3)
    assert res_trend[0].term == "system outage status"

    # 4. Exponential time decay lets new queries overtake stale historical giants
    clock.advance(10 * 86400.0)  # 10 half-lives (~1/1024th decay)
    svc.record_search("system design 2026", count=20)
    svc.rebuild_base_snapshot()
    svc.refresh_trending_overlay()  # clear previous trending overlay
    res_decayed = svc.suggest("system", limit=2)
    assert res_decayed[0].term == "system design 2026"

    # 5. Typo tolerance fallback (edit distance 1: "systme" -> "system...")
    fuzzy = svc.suggest("systme", limit=2, enable_fuzzy=True)
    assert len(fuzzy) >= 1 and any(s.term.startswith("system") for s in fuzzy)

    # 6. Immediate filter-on-read for newly added emergency denylist term
    safety.add_banned_term("outage")
    assert all("outage" not in s.term for s in svc.suggest("sys", limit=5))

    # 7. Concurrent reads during Blue-Green snapshot swaps
    errors: List[Exception] = []

    def reader() -> None:
        try:
            for _ in range(200):
                out = svc.suggest("sys", limit=3)
                assert len(out) >= 1
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    def writer() -> None:
        try:
            for i in range(20):
                svc.record_search(f"system query {i}", count=5)
                svc.rebuild_base_snapshot()
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=reader) for _ in range(4)] + [threading.Thread(target=writer)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors, f"Concurrency error: {errors}"

    print("All Search Autocomplete LLD tests passed (Top-K Trie, Time Decay, Trending Overlay, Fuzzy, Safety, Blue-Green Swap).")


if __name__ == "__main__":
    run_tests()
