"""Low-Level Design (LLD) reference implementation for Google Search.

Demonstrates:
- Text Analysis (`StandardAnalyzer`) with stop-word removal, suffix stemming, and token positions
- Compressed-ready `PostingList` with `SkipPointer` blocks for fast multi-term intersection
  and exact phrase matching (`"exact phrase"`)
- Thread-safe `InvertedIndexShard` (RWLock + tombstone bitset/set + immutable-style doc store)
- Graph-based `PageRankCalculator` (damped power iteration)
- Multi-signal `BM25PageRankScorer` combining BM25 relevance with static PageRank authority
- `SearchEngineCoordinator` performing parallel Scatter-Gather across shards,
  global Top-K heap merge, contextual snippet highlighting, and LRU query caching
"""

from __future__ import annotations

import hashlib
import heapq
import math
import re
import threading
import time
from abc import ABC, abstractmethod
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Domain Models & Thread-Safe RWLock
# ---------------------------------------------------------------------------

class ReadWriteLock:
    """Simple writer-preferring read-write lock for shard concurrency."""

    def __init__(self) -> None:
        self._cond = threading.Condition(threading.Lock())
        self._readers = 0
        self._writer = False
        self._waiting_writers = 0

    def acquire_read(self) -> None:
        with self._cond:
            while self._writer or self._waiting_writers > 0:
                self._cond.wait()
            self._readers += 1

    def release_read(self) -> None:
        with self._cond:
            self._readers -= 1
            if self._readers == 0:
                self._cond.notify_all()

    def acquire_write(self) -> None:
        with self._cond:
            self._waiting_writers += 1
            try:
                while self._writer or self._readers > 0:
                    self._cond.wait()
                self._writer = True
            finally:
                self._waiting_writers -= 1

    def release_write(self) -> None:
        with self._cond:
            self._writer = False
            self._cond.notify_all()


@dataclass(frozen=True)
class Document:
    doc_id: int
    url: str
    title: str
    body: str
    out_links: Tuple[int, ...] = ()
    pagerank: float = 0.0


@dataclass(frozen=True)
class SearchHit:
    doc_id: int
    url: str
    title: str
    snippet: str
    score: float


@dataclass(frozen=True)
class SearchResponse:
    query: str
    total_hits: int
    hits: List[SearchHit]
    from_cache: bool
    latency_ms: float


# ---------------------------------------------------------------------------
# 2. Text Analyzer (Strategy Pattern)
# ---------------------------------------------------------------------------

class Analyzer(ABC):
    @abstractmethod
    def analyze(self, text: str) -> List[Tuple[str, int]]:
        """Return ordered list of (normalized_term, position)."""


class StandardAnalyzer(Analyzer):
    """Tokenizer + lowercasing + stop-word filter + lightweight Porter-style stemmer."""

    DEFAULT_STOPWORDS: Set[str] = {
        "a", "an", "and", "are", "as", "at", "be", "by", "for", "from",
        "has", "he", "in", "is", "it", "its", "of", "on", "that", "the",
        "to", "was", "were", "will", "with",
    }
    _TOKEN_RE = re.compile(r"[a-z0-9]+")

    def __init__(self, stopwords: Optional[Set[str]] = None) -> None:
        self._stopwords = stopwords if stopwords is not None else self.DEFAULT_STOPWORDS

    @staticmethod
    def _stem(token: str) -> str:
        if len(token) > 4 and token.endswith("ing"):
            return token[:-3]
        if len(token) > 3 and token.endswith("ed"):
            return token[:-2]
        if len(token) > 3 and token.endswith("s") and not token.endswith("ss"):
            return token[:-1]
        return token

    def analyze(self, text: str) -> List[Tuple[str, int]]:
        results: List[Tuple[str, int]] = []
        for pos, raw in enumerate(self._TOKEN_RE.findall(text.lower())):
            if raw in self._stopwords:
                continue
            results.append((self._stem(raw), pos))
        return results


# ---------------------------------------------------------------------------
# 3. Posting List with Skip Pointers
# ---------------------------------------------------------------------------

@dataclass
class Posting:
    doc_id: int
    term_freq: int
    positions: List[int]


@dataclass(frozen=True)
class SkipPointer:
    max_doc_id: int
    index: int


class PostingList:
    """Sorted posting list with skip pointers for fast intersection."""

    def __init__(self, skip_interval: int = 8) -> None:
        self._skip_interval = max(2, skip_interval)
        self._postings: List[Posting] = []
        self._skips: List[SkipPointer] = []

    def __len__(self) -> int:
        return len(self._postings)

    def add(self, doc_id: int, positions: List[int]) -> None:
        # Maintain ascending doc_id order (replace if re-indexed)
        if not self._postings or doc_id > self._postings[-1].doc_id:
            self._postings.append(Posting(doc_id=doc_id, term_freq=len(positions), positions=positions))
        else:
            # Binary search insert/replace for out-of-order updates
            lo, hi = 0, len(self._postings) - 1
            while lo <= hi:
                mid = (lo + hi) // 2
                if self._postings[mid].doc_id == doc_id:
                    self._postings[mid] = Posting(doc_id=doc_id, term_freq=len(positions), positions=positions)
                    self._rebuild_skips()
                    return
                if self._postings[mid].doc_id < doc_id:
                    lo = mid + 1
                else:
                    hi = mid - 1
            self._postings.insert(lo, Posting(doc_id=doc_id, term_freq=len(positions), positions=positions))
        self._rebuild_skips()

    def _rebuild_skips(self) -> None:
        self._skips = []
        n = len(self._postings)
        for idx in range(self._skip_interval - 1, n, self._skip_interval):
            self._skips.append(SkipPointer(max_doc_id=self._postings[idx].doc_id, index=idx))

    def postings(self) -> List[Posting]:
        return self._postings

    def advance_to(self, start_idx: int, target_doc_id: int) -> int:
        """Advance using skip pointers + binary/linear scan to first index >= target_doc_id."""
        n = len(self._postings)
        if start_idx >= n:
            return n
        if self._postings[start_idx].doc_id >= target_doc_id:
            return start_idx

        # Jump across skip blocks while skip.max_doc_id < target_doc_id
        idx = start_idx
        if self._skips:
            # Binary search over skip pointers to jump quickly
            lo, hi = 0, len(self._skips) - 1
            best_block_start = idx
            while lo <= hi:
                mid = (lo + hi) // 2
                if self._skips[mid].max_doc_id < target_doc_id:
                    best_block_start = max(best_block_start, self._skips[mid].index + 1)
                    lo = mid + 1
                else:
                    hi = mid - 1
            idx = best_block_start

        while idx < n and self._postings[idx].doc_id < target_doc_id:
            idx += 1
        return idx

    @staticmethod
    def intersect(lists: List["PostingList"]) -> List[int]:
        """Intersect multiple PostingLists starting from the shortest list."""
        if not lists or any(len(pl) == 0 for pl in lists):
            return []
        ordered = sorted(lists, key=len)
        driver = ordered[0]._postings
        others = ordered[1:]
        pointers = [0] * len(others)
        matches: List[int] = []

        for posting in driver:
            cand = posting.doc_id
            all_found = True
            for i, pl in enumerate(others):
                idx = pl.advance_to(pointers[i], cand)
                pointers[i] = idx
                if idx >= len(pl._postings) or pl._postings[idx].doc_id != cand:
                    all_found = False
                    if idx >= len(pl._postings):
                        return matches
                    break
            if all_found:
                matches.append(cand)
        return matches

    def get_positions(self, doc_id: int) -> List[int]:
        idx = self.advance_to(0, doc_id)
        if idx < len(self._postings) and self._postings[idx].doc_id == doc_id:
            return self._postings[idx].positions
        return []


# ---------------------------------------------------------------------------
# 4. PageRank & Scorer (Strategy Pattern)
# ---------------------------------------------------------------------------

class PageRankCalculator:
    """Computes static query-independent authority scores over a link graph."""

    @staticmethod
    def compute(
        nodes: Iterable[int],
        out_links: Dict[int, Iterable[int]],
        damping: float = 0.85,
        iterations: int = 25,
    ) -> Dict[int, float]:
        node_list = list(nodes)
        n = len(node_list)
        if n == 0:
            return {}
        node_set = set(node_list)
        cleaned_out: Dict[int, List[int]] = {
            u: [v for v in out_links.get(u, ()) if v in node_set and v != u]
            for u in node_list
        }
        ranks = {u: 1.0 / n for u in node_list}

        for _ in range(iterations):
            dangling_sum = sum(ranks[u] for u in node_list if not cleaned_out[u])
            base = (1.0 - damping) / n + damping * (dangling_sum / n)
            new_ranks = {u: base for u in node_list}
            for u in node_list:
                targets = cleaned_out[u]
                if not targets:
                    continue
                share = damping * ranks[u] / len(targets)
                for v in targets:
                    new_ranks[v] += share
            ranks = new_ranks
        return ranks


class Scorer(ABC):
    @abstractmethod
    def score_document(
        self,
        doc: Document,
        doc_len: int,
        avg_doc_len: float,
        total_docs: int,
        term_freqs: Dict[str, Tuple[int, int]],  # term -> (tf_in_doc, df_in_shard)
        title_hits: int,
    ) -> float:
        """Compute relevance score for a candidate document."""


class BM25PageRankScorer(Scorer):
    """Combines BM25 text relevance, title boost, and static PageRank authority."""

    def __init__(
        self,
        k1: float = 1.5,
        b: float = 0.75,
        title_boost: float = 0.6,
        pagerank_weight: float = 1.5,
    ) -> None:
        self._k1 = k1
        self._b = b
        self._title_boost = title_boost
        self._pagerank_weight = pagerank_weight

    def score_document(
        self,
        doc: Document,
        doc_len: int,
        avg_doc_len: float,
        total_docs: int,
        term_freqs: Dict[str, Tuple[int, int]],
        title_hits: int,
    ) -> float:
        avg_dl = max(1.0, avg_doc_len)
        bm25 = 0.0
        for tf, df in term_freqs.values():
            idf = math.log(1.0 + (total_docs - df + 0.5) / (df + 0.5))
            denom = tf + self._k1 * (1.0 - self._b + self._b * (doc_len / avg_dl))
            bm25 += idf * ((tf * (self._k1 + 1.0)) / max(1e-9, denom))

        title_score = self._title_boost * title_hits
        pr_score = self._pagerank_weight * math.log1p(max(0.0, doc.pagerank) * 100.0)
        return bm25 + title_score + pr_score


# ---------------------------------------------------------------------------
# 5. Document-Partitioned Inverted Index Shard
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class _ShardCandidate:
    doc: Document
    score: float


class InvertedIndexShard:
    """Thread-safe document-partitioned index shard."""

    def __init__(
        self,
        shard_id: int,
        analyzer: Analyzer,
        scorer: Scorer,
    ) -> None:
        self.shard_id = shard_id
        self._analyzer = analyzer
        self._scorer = scorer
        self._lock = ReadWriteLock()

        self._docs: Dict[int, Document] = {}
        self._doc_lengths: Dict[int, int] = {}
        self._title_terms: Dict[int, Set[str]] = {}
        self._tombstones: Set[int] = set()
        self._index: Dict[str, PostingList] = {}
        self._total_token_count = 0

    def index_document(self, doc: Document) -> None:
        title_tokens = self._analyzer.analyze(doc.title)
        body_tokens = self._analyzer.analyze(doc.body)

        # Combine title + body positions (title first, offset body positions)
        offset = len(title_tokens) + 1
        positions_by_term: Dict[str, List[int]] = {}
        for term, pos in title_tokens:
            positions_by_term.setdefault(term, []).append(pos)
        for term, pos in body_tokens:
            positions_by_term.setdefault(term, []).append(offset + pos)

        doc_len = len(title_tokens) + len(body_tokens)
        title_term_set = {term for term, _ in title_tokens}

        self._lock.acquire_write()
        try:
            self._tombstones.discard(doc.doc_id)
            if doc.doc_id in self._doc_lengths:
                self._total_token_count -= self._doc_lengths[doc.doc_id]
            self._docs[doc.doc_id] = doc
            self._doc_lengths[doc.doc_id] = doc_len
            self._title_terms[doc.doc_id] = title_term_set
            self._total_token_count += doc_len

            for term, pos_list in positions_by_term.items():
                plist = self._index.get(term)
                if plist is None:
                    plist = PostingList()
                    self._index[term] = plist
                plist.add(doc.doc_id, pos_list)
        finally:
            self._lock.release_write()

    def delete_document(self, doc_id: int) -> bool:
        self._lock.acquire_write()
        try:
            if doc_id not in self._docs or doc_id in self._tombstones:
                return False
            self._tombstones.add(doc_id)
            return True
        finally:
            self._lock.release_write()

    def update_pageranks(self, ranks: Dict[int, float]) -> None:
        self._lock.acquire_write()
        try:
            for doc_id, pr in ranks.items():
                doc = self._docs.get(doc_id)
                if doc is not None:
                    self._docs[doc_id] = Document(
                        doc_id=doc.doc_id,
                        url=doc.url,
                        title=doc.title,
                        body=doc.body,
                        out_links=doc.out_links,
                        pagerank=pr,
                    )
        finally:
            self._lock.release_write()

    def search(
        self,
        query_terms: List[str],
        phrase_terms: Optional[List[str]] = None,
        top_k: int = 10,
    ) -> Tuple[int, List[_ShardCandidate]]:
        if not query_terms or top_k <= 0:
            return 0, []

        self._lock.acquire_read()
        try:
            active_total_docs = len(self._docs) - len(self._tombstones)
            if active_total_docs <= 0:
                return 0, []

            unique_terms = list(dict.fromkeys(query_terms))
            plists: List[PostingList] = []
            for term in unique_terms:
                pl = self._index.get(term)
                if pl is None:
                    return 0, []
                plists.append(pl)

            candidate_ids = PostingList.intersect(plists)
            # Filter tombstones
            candidate_ids = [did for did in candidate_ids if did not in self._tombstones]

            # Optional exact phrase verification using positional inverted index
            if phrase_terms and len(phrase_terms) > 1:
                candidate_ids = self._filter_phrase(candidate_ids, phrase_terms)

            if not candidate_ids:
                return 0, []

            avg_dl = self._total_token_count / max(1, len(self._docs))
            # Build fast posting lookup per term for candidate scoring
            term_plists = {term: self._index[term] for term in unique_terms}

            # Min-heap of (score, doc_id, Document)
            heap: List[Tuple[float, int, Document]] = []
            for did in candidate_ids:
                doc = self._docs[did]
                tf_map: Dict[str, Tuple[int, int]] = {}
                for term, pl in term_plists.items():
                    positions = pl.get_positions(did)
                    tf_map[term] = (len(positions), len(pl))

                title_hits = sum(1 for t in unique_terms if t in self._title_terms.get(did, set()))
                score = self._scorer.score_document(
                    doc=doc,
                    doc_len=self._doc_lengths[did],
                    avg_doc_len=avg_dl,
                    total_docs=active_total_docs,
                    term_freqs=tf_map,
                    title_hits=title_hits,
                )
                entry = (score, -did, doc)
                if len(heap) < top_k:
                    heapq.heappush(heap, entry)
                elif entry > heap[0]:
                    heapq.heapreplace(heap, entry)

            ranked = sorted(heap, reverse=True)
            return len(candidate_ids), [_ShardCandidate(doc=d, score=s) for s, _, d in ranked]
        finally:
            self._lock.release_read()

    def _filter_phrase(self, doc_ids: List[int], phrase_terms: List[str]) -> List[int]:
        plists = [self._index.get(t) for t in phrase_terms]
        if any(pl is None for pl in plists):
            return []
        verified: List[int] = []
        for did in doc_ids:
            pos_sets = [set(pl.get_positions(did)) for pl in plists if pl is not None]
            first_positions = pos_sets[0]
            if any(all((p + offset) in pos_sets[offset] for offset in range(1, len(pos_sets))) for p in first_positions):
                verified.append(did)
        return verified


# ---------------------------------------------------------------------------
# 6. Query Cache & Search Engine Coordinator (Scatter-Gather)
# ---------------------------------------------------------------------------

class QueryLRUCache:
    """Thread-safe bounded LRU query cache with TTL."""

    def __init__(self, capacity: int = 512, ttl_seconds: float = 30.0) -> None:
        self._capacity = capacity
        self._ttl_seconds = ttl_seconds
        self._lock = threading.Lock()
        self._entries: OrderedDict[str, Tuple[float, SearchResponse]] = OrderedDict()

    def get(self, key: str) -> Optional[SearchResponse]:
        now = time.monotonic()
        with self._lock:
            item = self._entries.get(key)
            if item is None:
                return None
            expires_at, resp = item
            if now >= expires_at:
                del self._entries[key]
                return None
            self._entries.move_to_end(key)
            return resp

    def put(self, key: str, response: SearchResponse) -> None:
        with self._lock:
            self._entries[key] = (time.monotonic() + self._ttl_seconds, response)
            self._entries.move_to_end(key)
            if len(self._entries) > self._capacity:
                self._entries.popitem(last=False)

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()


class SearchEngineCoordinator:
    """Coordinates Document-ID sharding, PageRank updates, Scatter-Gather search, and Snippets."""

    def __init__(
        self,
        num_shards: int = 4,
        analyzer: Optional[Analyzer] = None,
        scorer: Optional[Scorer] = None,
        cache_capacity: int = 256,
    ) -> None:
        if num_shards <= 0:
            raise ValueError("num_shards must be positive")
        self._analyzer = analyzer or StandardAnalyzer()
        self._scorer = scorer or BM25PageRankScorer()
        self._shards = [
            InvertedIndexShard(i, self._analyzer, self._scorer) for i in range(num_shards)
        ]
        self._cache = QueryLRUCache(capacity=cache_capacity)
        self._executor = ThreadPoolExecutor(max_workers=min(16, num_shards))
        self._docs_lock = threading.Lock()
        self._all_links: Dict[int, Tuple[int, ...]] = {}

    def _shard_for(self, doc_id: int) -> InvertedIndexShard:
        digest = hashlib.blake2b(str(doc_id).encode("utf-8"), digest_size=8).digest()
        idx = int.from_bytes(digest, "big") % len(self._shards)
        return self._shards[idx]

    def index_document(self, doc: Document) -> None:
        with self._docs_lock:
            self._all_links[doc.doc_id] = doc.out_links
        self._shard_for(doc.doc_id).index_document(doc)
        self._cache.clear()

    def delete_document(self, doc_id: int) -> bool:
        deleted = self._shard_for(doc_id).delete_document(doc_id)
        if deleted:
            self._cache.clear()
        return deleted

    def recompute_pagerank(self) -> Dict[int, float]:
        with self._docs_lock:
            ranks = PageRankCalculator.compute(self._all_links.keys(), self._all_links)
        for shard in self._shards:
            shard.update_pageranks(ranks)
        self._cache.clear()
        return ranks

    def search(self, query: str, top_k: int = 10) -> SearchResponse:
        start = time.perf_counter()
        phrase_match = re.search(r'"([^"]+)"', query)
        phrase_terms: Optional[List[str]] = None
        if phrase_match:
            phrase_terms = [t for t, _ in self._analyzer.analyze(phrase_match.group(1))]
            raw_clean = query.replace('"', " ")
        else:
            raw_clean = query

        terms = [t for t, _ in self._analyzer.analyze(raw_clean)]
        if not terms:
            return SearchResponse(query=query, total_hits=0, hits=[], from_cache=False, latency_ms=0.0)

        cache_key = f"{'|'.join(sorted(set(terms)))}::{'_'.join(phrase_terms or [])}::{top_k}"
        cached = self._cache.get(cache_key)
        if cached is not None:
            return SearchResponse(
                query=query,
                total_hits=cached.total_hits,
                hits=cached.hits,
                from_cache=True,
                latency_ms=(time.perf_counter() - start) * 1000.0,
            )

        # Scatter-Gather across all shards in parallel
        futures = [
            self._executor.submit(shard.search, terms, phrase_terms, top_k)
            for shard in self._shards
        ]
        total_hits = 0
        merged_heap: List[Tuple[float, int, Document]] = []
        for fut in futures:
            shard_hits, candidates = fut.result()
            total_hits += shard_hits
            for cand in candidates:
                item = (cand.score, -cand.doc.doc_id, cand.doc)
                if len(merged_heap) < top_k:
                    heapq.heappush(merged_heap, item)
                elif item > merged_heap[0]:
                    heapq.heapreplace(merged_heap, item)

        top_items = sorted(merged_heap, reverse=True)
        hits = [
            SearchHit(
                doc_id=doc.doc_id,
                url=doc.url,
                title=doc.title,
                snippet=self._build_snippet(doc.body, set(terms)),
                score=round(score, 4),
            )
            for score, _, doc in top_items
        ]
        elapsed = (time.perf_counter() - start) * 1000.0
        resp = SearchResponse(
            query=query,
            total_hits=total_hits,
            hits=hits,
            from_cache=False,
            latency_ms=round(elapsed, 3),
        )
        self._cache.put(cache_key, resp)
        return resp

    def _build_snippet(self, body: str, normalized_terms: Set[str], window: int = 120) -> str:
        words = body.split()
        if not words:
            return ""
        best_idx = 0
        for idx, word in enumerate(words):
            analyzed = self._analyzer.analyze(word)
            if any(t in normalized_terms for t, _ in analyzed):
                best_idx = idx
                break
        start_word = max(0, best_idx - 5)
        snippet_words: List[str] = []
        char_len = 0
        for w in words[start_word:]:
            analyzed = self._analyzer.analyze(w)
            rendered = f"**{w}**" if any(t in normalized_terms for t, _ in analyzed) else w
            snippet_words.append(rendered)
            char_len += len(rendered) + 1
            if char_len >= window:
                break
        prefix = "..." if start_word > 0 else ""
        suffix = "..." if start_word + len(snippet_words) < len(words) else ""
        return prefix + " ".join(snippet_words) + suffix

    def close(self) -> None:
        self._executor.shutdown(wait=True)


# ---------------------------------------------------------------------------
# 7. Verification & Demo Suite
# ---------------------------------------------------------------------------

def run_tests() -> None:
    engine = SearchEngineCoordinator(num_shards=4)
    try:
        docs = [
            Document(1, "https://raft.github.io", "Raft Consensus Algorithm",
                     "Raft is a consensus algorithm designed to be easy to understand for distributed systems.",
                     out_links=(2, 3)),
            Document(2, "https://paxos.example", "Paxos Made Simple",
                     "Paxos is a family of protocols for solving consensus in a network of unreliable processors.",
                     out_links=(1,)),
            Document(3, "https://dist.example/storage", "Distributed Storage Engines",
                     "LSM trees and B-trees power modern distributed databases and storage engines.",
                     out_links=(1,)),
            Document(4, "https://spam.example/raft", "Cheap Raft Boats",
                     "Buy inflatable raft boats today! Raft raft raft sale.",
                     out_links=()),
            Document(5, "https://blog.example/consensus", "Understanding Distributed Consensus",
                     "Distributed consensus keeps replicated state machines consistent across failures.",
                     out_links=(1, 2)),
        ]
        for d in docs:
            engine.index_document(d)

        ranks = engine.recompute_pagerank()
        # Doc 1 has incoming links from 2, 3, 5 -> highest PageRank
        assert ranks[1] > ranks[4]

        # 1. Multi-term query + ranking fusion (Doc 1 & 5 beat spam Doc 4)
        res = engine.search("distributed consensus", top_k=5)
        assert not res.from_cache
        assert res.total_hits >= 2
        top_ids = [h.doc_id for h in res.hits]
        assert 1 in top_ids and 5 in top_ids
        assert 4 not in top_ids  # Doc 4 lacks "distributed"

        # 2. Query cache hit on reordered terms
        res_cached = engine.search("consensus distributed", top_k=5)
        assert res_cached.from_cache
        assert [h.doc_id for h in res_cached.hits] == top_ids

        # 3. Exact phrase matching
        phrase_res = engine.search('"consensus algorithm"', top_k=5)
        assert [h.doc_id for h in phrase_res.hits] == [1]

        # 4. Tombstone deletion removes doc immediately from search
        assert engine.delete_document(1) is True
        after_del = engine.search("raft consensus", top_k=5)
        assert all(h.doc_id != 1 for h in after_del.hits)

        # 5. Skip-pointer intersection unit check on larger lists
        pl_a = PostingList(skip_interval=4)
        pl_b = PostingList(skip_interval=4)
        for i in range(0, 200, 2):
            pl_a.add(i, [1])
        for i in range(0, 200, 6):
            pl_b.add(i, [2])
        assert PostingList.intersect([pl_a, pl_b]) == list(range(0, 200, 6))

        # 6. Concurrent reads + writes thread safety
        errors: List[Exception] = []

        def writer() -> None:
            try:
                for i in range(100, 140):
                    engine.index_document(
                        Document(i, f"https://ex.com/{i}", f"Distributed Search {i}",
                                 "Distributed search uses inverted index shards and skip pointers.")
                    )
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        def reader() -> None:
            try:
                for _ in range(30):
                    r = engine.search("distributed", top_k=5)
                    assert r.total_hits >= 1
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=writer), threading.Thread(target=reader), threading.Thread(target=reader)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert not errors, f"Concurrency errors: {errors}"

        print("All Google Search LLD tests passed (Skip-List Intersect, Phrase Match, BM25+PageRank, Cache, Concurrency).")
    finally:
        engine.close()


if __name__ == "__main__":
    run_tests()
