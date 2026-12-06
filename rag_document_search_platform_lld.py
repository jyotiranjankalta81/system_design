"""Low-Level Design (LLD) reference implementation for a RAG Document Search Platform.

Demonstrates:
- RecursiveChunker: Structure-aware chunking with token overlap, parent_id linkage & content hashes
- IncrementalDocumentIndexer:
  - Content-hash deduplication (no-op when document content is unchanged)
  - Versioned chunk writes + clean tombstone/deletion of stale chunks on update or delete
- HybridRetriever:
  - BM25 inverted index (exact lexical match: SKUs, error codes, identifiers)
  - Dense cosine VectorIndex + QuantizedInt8VectorStore abstraction
  - Strict PRE-FILTERED ACL enforcement (tenant_id match AND user_principals & doc_acl != empty)
- ReciprocalRankFusion (RRF) + CrossEncoderReranker
- GroundedAnswerAssembler:
  - Emits inline `[doc_id#chunk_idx]` citations strictly verified against authorized retrieved chunks
  - Refuses safely when no authorized evidence exists
"""

from __future__ import annotations

import hashlib
import math
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import Callable, Dict, FrozenSet, Iterable, List, Optional, Sequence, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Domain Models & Deterministic Embeddings
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class DocumentInput:
    tenant_id: str
    doc_id: str
    title: str
    content: str
    acl_allow: FrozenSet[str]
    source: str = "confluence"


@dataclass(frozen=True)
class ChunkRecord:
    chunk_pk: str
    tenant_id: str
    doc_id: str
    doc_version: int
    chunk_idx: int
    parent_id: str
    title: str
    text: str
    parent_text: str
    content_hash: str
    acl_allow: FrozenSet[str]


@dataclass(frozen=True)
class ScoredChunk:
    chunk: ChunkRecord
    score: float
    channel: str  # "dense" | "bm25" | "rrf" | "rerank"


@dataclass(frozen=True)
class Citation:
    tag: str  # e.g. "[doc_1#0]"
    doc_id: str
    chunk_idx: int
    title: str
    snippet: str
    score: float


@dataclass(frozen=True)
class RAGQuery:
    tenant_id: str
    principal_ids: FrozenSet[str]
    query: str
    top_k: int = 5


@dataclass(frozen=True)
class RAGResponse:
    answer: str
    citations: Tuple[Citation, ...]
    grounded: bool
    retrieved_count: int


@dataclass(frozen=True)
class IndexStats:
    doc_id: str
    version: int
    skipped_unchanged: bool
    chunks_indexed: int
    stale_chunks_removed: int


def _tokenize(text: str) -> List[str]:
    return re.findall(r"[a-z0-9_]+", text.lower())


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class DeterministicEmbedder:
    """Stdlib semantic-lexical hash embedder + int8 quantization helper."""

    def __init__(self, dims: int = 96) -> None:
        self._dims = dims

    def embed(self, text: str) -> List[float]:
        vec = [0.0] * self._dims
        tokens = _tokenize(text)
        if not tokens:
            return vec

        features = list(tokens)
        # Add bigrams + char 3-grams to capture phrase and morphological similarity
        for i in range(len(tokens) - 1):
            features.append(f"{tokens[i]}_{tokens[i + 1]}")
        for tok in tokens:
            if len(tok) >= 4:
                for i in range(len(tok) - 2):
                    features.append(tok[i : i + 3])

        for feat in features:
            d = hashlib.blake2b(feat.encode("utf-8"), digest_size=8).digest()
            idx = int.from_bytes(d[:4], "big") % self._dims
            sign = 1.0 if (d[4] & 1) == 0 else -1.0
            vec[idx] += sign

        norm = math.sqrt(sum(v * v for v in vec))
        return [v / norm for v in vec] if norm > 0 else vec

    @staticmethod
    def quantize_int8(vec: Sequence[float]) -> Tuple[Tuple[int, ...], float]:
        max_abs = max((abs(v) for v in vec), default=0.0)
        scale = max_abs / 127.0 if max_abs > 0 else 1.0
        q = tuple(max(-127, min(127, int(round(v / scale)))) for v in vec)
        return q, scale

    @staticmethod
    def dequantize_int8(q: Tuple[int, ...], scale: float) -> List[float]:
        return [val * scale for val in q]


def cosine_similarity(a: Sequence[float], b: Sequence[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na == 0.0 or nb == 0.0:
        return 0.0
    return dot / (na * nb)


# ---------------------------------------------------------------------------
# 2. Recursive Structure-Aware Chunker (Parent-Child + Overlap)
# ---------------------------------------------------------------------------

class RecursiveChunker:
    """Splits documents along paragraphs/sentences with token overlap and parent windows."""

    def __init__(self, chunk_words: int = 35, overlap_words: int = 8) -> None:
        if overlap_words >= chunk_words:
            raise ValueError("overlap_words must be strictly less than chunk_words")
        self._chunk_words = chunk_words
        self._overlap_words = overlap_words

    def chunk(self, doc: DocumentInput, version: int) -> List[ChunkRecord]:
        paragraphs = [p.strip() for p in re.split(r"\n\s*\n", doc.content) if p.strip()]
        if not paragraphs:
            paragraphs = [doc.content.strip()]

        records: List[ChunkRecord] = []
        chunk_idx = 0

        for sec_idx, para in enumerate(paragraphs):
            parent_id = f"{doc.doc_id}:sec_{sec_idx}"
            words = para.split()
            if not words:
                continue

            step = self._chunk_words - self._overlap_words
            start = 0
            while start < len(words):
                window = words[start : start + self._chunk_words]
                chunk_text = f"{doc.title} | {' '.join(window)}"
                chunk_pk = f"{doc.tenant_id}:{doc.doc_id}:v{version}:{chunk_idx}"
                records.append(
                    ChunkRecord(
                        chunk_pk=chunk_pk,
                        tenant_id=doc.tenant_id,
                        doc_id=doc.doc_id,
                        doc_version=version,
                        chunk_idx=chunk_idx,
                        parent_id=parent_id,
                        title=doc.title,
                        text=chunk_text,
                        parent_text=para,
                        content_hash=_sha256(chunk_text),
                        acl_allow=doc.acl_allow,
                    )
                )
                chunk_idx += 1
                if start + self._chunk_words >= len(words):
                    break
                start += step

        return records


# ---------------------------------------------------------------------------
# 3. Vector Index (int8 Quantized First-Stage + Exact Rescore) & BM25 Index
# ---------------------------------------------------------------------------

class VectorIndex:
    """Two-stage quantized-int8 + float32 rescoring vector store with ACL pre-filtering."""

    def __init__(self, embedder: Optional[DeterministicEmbedder] = None) -> None:
        self._embedder = embedder or DeterministicEmbedder()
        self._records: Dict[str, ChunkRecord] = {}
        self._quantized: Dict[str, Tuple[Tuple[int, ...], float]] = {}
        self._exact_vecs: Dict[str, List[float]] = {}
        self._tombstones: Set[str] = set()

    def add(self, chunk: ChunkRecord, vector: Optional[List[float]] = None) -> None:
        vec = vector if vector is not None else self._embedder.embed(chunk.text)
        self._tombstones.discard(chunk.chunk_pk)
        self._records[chunk.chunk_pk] = chunk
        self._exact_vecs[chunk.chunk_pk] = vec
        self._quantized[chunk.chunk_pk] = self._embedder.quantize_int8(vec)

    def remove(self, chunk_pk: str) -> None:
        self._tombstones.add(chunk_pk)
        self._records.pop(chunk_pk, None)
        self._quantized.pop(chunk_pk, None)
        self._exact_vecs.pop(chunk_pk, None)

    def search_pre_filtered(
        self,
        query: str,
        allowed_fn: Callable[[ChunkRecord], bool],
        top_k: int,
    ) -> List[ScoredChunk]:
        q_vec = self._embedder.embed(query)
        # Stage 1: Fast scan over int8 quantized vectors ONLY for ACL-authorized chunks
        coarse: List[Tuple[float, str]] = []
        for pk, chunk in self._records.items():
            if pk in self._tombstones or not allowed_fn(chunk):
                continue
            q_codes, scale = self._quantized[pk]
            approx_vec = self._embedder.dequantize_int8(q_codes, scale)
            score = cosine_similarity(q_vec, approx_vec)
            coarse.append((score, pk))

        coarse.sort(key=lambda item: item[0], reverse=True)
        # Stage 2: Exact float32 rescoring of top-4x candidates
        shortlist = coarse[: max(top_k * 4, top_k)]
        exact_hits: List[ScoredChunk] = []
        for _, pk in shortlist:
            chunk = self._records[pk]
            exact_score = cosine_similarity(q_vec, self._exact_vecs[pk])
            exact_hits.append(ScoredChunk(chunk=chunk, score=exact_score, channel="dense"))

        exact_hits.sort(key=lambda s: s.score, reverse=True)
        return exact_hits[:top_k]

    def count_active(self) -> int:
        return len(self._records)


class BM25Index:
    """In-memory inverted index with Okapi BM25 scoring and strict ACL pre-filtering."""

    def __init__(self, k1: float = 1.5, b: float = 0.75) -> None:
        self._k1 = k1
        self._b = b
        self._docs: Dict[str, ChunkRecord] = {}
        self._doc_tf: Dict[str, Counter[str]] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Set[str]] = defaultdict(set)

    def add(self, chunk: ChunkRecord) -> None:
        if chunk.chunk_pk in self._docs:
            self.remove(chunk.chunk_pk)
        tokens = _tokenize(chunk.text)
        tf = Counter(tokens)
        self._docs[chunk.chunk_pk] = chunk
        self._doc_tf[chunk.chunk_pk] = tf
        self._doc_len[chunk.chunk_pk] = len(tokens)
        for term in tf:
            self._postings[term].add(chunk.chunk_pk)

    def remove(self, chunk_pk: str) -> None:
        tf = self._doc_tf.pop(chunk_pk, None)
        if tf is not None:
            for term in tf:
                plist = self._postings.get(term)
                if plist is not None:
                    plist.discard(chunk_pk)
                    if not plist:
                        del self._postings[term]
        self._docs.pop(chunk_pk, None)
        self._doc_len.pop(chunk_pk, None)

    def search_pre_filtered(
        self,
        query: str,
        allowed_fn: Callable[[ChunkRecord], bool],
        top_k: int,
    ) -> List[ScoredChunk]:
        q_terms = _tokenize(query)
        n_docs = len(self._docs)
        if not q_terms or n_docs == 0:
            return []

        avg_dl = sum(self._doc_len.values()) / n_docs
        candidate_pks: Set[str] = set()
        for term in q_terms:
            candidate_pks.update(self._postings.get(term, ()))

        scored: List[ScoredChunk] = []
        for pk in candidate_pks:
            chunk = self._docs[pk]
            # Strict pre-filter before scoring/returning
            if not allowed_fn(chunk):
                continue

            dl = self._doc_len[pk]
            tf_map = self._doc_tf[pk]
            total_score = 0.0
            for term in q_terms:
                tf = tf_map.get(term, 0)
                if tf == 0:
                    continue
                df = len(self._postings.get(term, ()))
                idf = math.log(1.0 + (n_docs - df + 0.5) / (df + 0.5))
                denom = tf + self._k1 * (1.0 - self._b + self._b * (dl / max(1e-9, avg_dl)))
                total_score += idf * ((tf * (self._k1 + 1.0)) / denom)

            if total_score > 0.0:
                scored.append(ScoredChunk(chunk=chunk, score=total_score, channel="bm25"))

        scored.sort(key=lambda s: s.score, reverse=True)
        return scored[:top_k]

    def count_active(self) -> int:
        return len(self._docs)


# ---------------------------------------------------------------------------
# 4. Incremental Document Indexer (Content-Hash Dedup + Versioned Swap)
# ---------------------------------------------------------------------------

class IncrementalDocumentIndexer:
    """Indexes documents incrementally, skipping unchanged content and purging stale versions."""

    def __init__(
        self,
        chunker: RecursiveChunker,
        vector_index: VectorIndex,
        bm25_index: BM25Index,
        embedder: Optional[DeterministicEmbedder] = None,
    ) -> None:
        self._chunker = chunker
        self._vec = vector_index
        self._bm25 = bm25_index
        self._embedder = embedder or DeterministicEmbedder()
        # (tenant_id, doc_id) -> (version, doc_hash, acl_allow, List[chunk_pk])
        self._active_docs: Dict[Tuple[str, str], Tuple[int, str, FrozenSet[str], List[str]]] = {}
        # Reuse computed embeddings by chunk content_hash across minor doc edits
        self._embedding_memo: Dict[str, List[float]] = {}

    def upsert_document(self, doc: DocumentInput) -> IndexStats:
        key = (doc.tenant_id, doc.doc_id)
        doc_hash = _sha256(f"{doc.title}\n{doc.content}")
        existing = self._active_docs.get(key)

        if existing is not None:
            prev_ver, prev_hash, prev_acl, prev_pks = existing
            if prev_hash == doc_hash and prev_acl == doc.acl_allow:
                return IndexStats(
                    doc_id=doc.doc_id,
                    version=prev_ver,
                    skipped_unchanged=True,
                    chunks_indexed=0,
                    stale_chunks_removed=0,
                )
            new_ver = prev_ver + 1
        else:
            prev_pks = []
            new_ver = 1

        new_chunks = self._chunker.chunk(doc, version=new_ver)
        new_pks: List[str] = []

        # Write new version chunks first (atomic swap pattern)
        for ch in new_chunks:
            vec = self._embedding_memo.get(ch.content_hash)
            if vec is None:
                vec = self._embedder.embed(ch.text)
                self._embedding_memo[ch.content_hash] = vec
            self._vec.add(ch, vec)
            self._bm25.add(ch)
            new_pks.append(ch.chunk_pk)

        self._active_docs[key] = (new_ver, doc_hash, doc.acl_allow, new_pks)

        # Tombstone & purge all stale chunks from the previous version
        for old_pk in prev_pks:
            self._vec.remove(old_pk)
            self._bm25.remove(old_pk)

        return IndexStats(
            doc_id=doc.doc_id,
            version=new_ver,
            skipped_unchanged=False,
            chunks_indexed=len(new_chunks),
            stale_chunks_removed=len(prev_pks),
        )

    def delete_document(self, tenant_id: str, doc_id: str) -> int:
        key = (tenant_id, doc_id)
        existing = self._active_docs.pop(key, None)
        if existing is None:
            return 0
        _, _, _, pks = existing
        for pk in pks:
            self._vec.remove(pk)
            self._bm25.remove(pk)
        return len(pks)


# ---------------------------------------------------------------------------
# 5. Hybrid Retriever, RRF, Reranker & Grounded Answer Assembler
# ---------------------------------------------------------------------------

class HybridRetriever:
    """Runs ACL-pre-filtered Dense Vector and Sparse BM25 retrieval in parallel."""

    def __init__(self, vector_index: VectorIndex, bm25_index: BM25Index) -> None:
        self._vec = vector_index
        self._bm25 = bm25_index

    @staticmethod
    def _build_acl_predicate(
        tenant_id: str, principal_ids: FrozenSet[str]
    ) -> Callable[[ChunkRecord], bool]:
        def _allowed(chunk: ChunkRecord) -> bool:
            if chunk.tenant_id != tenant_id:
                return False
            return bool(chunk.acl_allow & principal_ids)

        return _allowed

    def retrieve(
        self,
        tenant_id: str,
        principal_ids: FrozenSet[str],
        query: str,
        candidate_k: int = 20,
    ) -> Tuple[List[ScoredChunk], List[ScoredChunk]]:
        if not principal_ids:
            return [], []
        allowed_fn = self._build_acl_predicate(tenant_id, principal_ids)
        dense_hits = self._vec.search_pre_filtered(query, allowed_fn, candidate_k)
        bm25_hits = self._bm25.search_pre_filtered(query, allowed_fn, candidate_k)
        return dense_hits, bm25_hits


class ReciprocalRankFusion:
    """Fuses ranked lists from heterogeneous channels using rank-only 1/(k + rank)."""

    def __init__(self, rrf_k: int = 60) -> None:
        self._k = rrf_k

    def fuse(self, *ranked_lists: List[ScoredChunk], top_n: int = 20) -> List[ScoredChunk]:
        scores: Dict[str, float] = defaultdict(float)
        chunks: Dict[str, ChunkRecord] = {}

        for rlist in ranked_lists:
            for rank, item in enumerate(rlist, start=1):
                pk = item.chunk.chunk_pk
                scores[pk] += 1.0 / (self._k + rank)
                chunks[pk] = item.chunk

        fused = [
            ScoredChunk(chunk=chunks[pk], score=score, channel="rrf")
            for pk, score in scores.items()
        ]
        fused.sort(key=lambda s: s.score, reverse=True)
        return fused[:top_n]


class CrossEncoderReranker:
    """Jointly scores (query, chunk) pairs on lexical overlap, phrase proximity & RRF prior."""

    def rerank(
        self, query: str, candidates: List[ScoredChunk], top_k: int = 5
    ) -> List[ScoredChunk]:
        q_tokens = _tokenize(query)
        q_set = set(q_tokens)
        q_lower = query.lower().strip()
        if not candidates:
            return []

        reranked: List[ScoredChunk] = []
        for cand in candidates:
            c_tokens = _tokenize(cand.chunk.text)
            c_set = set(c_tokens)
            overlap_ratio = len(q_set & c_set) / max(1, len(q_set))
            exact_phrase_bonus = 0.35 if q_lower and q_lower in cand.chunk.text.lower() else 0.0

            # Check adjacent query bigram matches inside the chunk
            bigram_hits = 0
            if len(q_tokens) >= 2:
                chunk_text_norm = " ".join(c_tokens)
                for i in range(len(q_tokens) - 1):
                    if f"{q_tokens[i]} {q_tokens[i + 1]}" in chunk_text_norm:
                        bigram_hits += 1
                bigram_bonus = 0.25 * (bigram_hits / (len(q_tokens) - 1))
            else:
                bigram_bonus = 0.0

            final_score = cand.score + 0.5 * overlap_ratio + exact_phrase_bonus + bigram_bonus
            reranked.append(ScoredChunk(chunk=cand.chunk, score=final_score, channel="rerank"))

        reranked.sort(key=lambda s: s.score, reverse=True)
        return reranked[:top_k]


class GroundedAnswerAssembler:
    """Constructs a grounded answer strictly backed by retrieved chunks and verified citations."""

    _REFUSAL = (
        "I do not have sufficient authorized evidence in the indexed documents to answer that."
    )

    def assemble(self, query: str, top_chunks: List[ScoredChunk]) -> RAGResponse:
        if not top_chunks:
            return RAGResponse(
                answer=self._REFUSAL,
                citations=(),
                grounded=False,
                retrieved_count=0,
            )

        citations: List[Citation] = []
        allowed_tags: Set[str] = set()
        evidence_lines: List[str] = []

        for item in top_chunks:
            ch = item.chunk
            tag = f"[{ch.doc_id}#{ch.chunk_idx}]"
            allowed_tags.add(tag)
            snippet = ch.parent_text[:160].strip()
            citations.append(
                Citation(
                    tag=tag,
                    doc_id=ch.doc_id,
                    chunk_idx=ch.chunk_idx,
                    title=ch.title,
                    snippet=snippet,
                    score=round(item.score, 4),
                )
            )
            evidence_lines.append(f"{snippet} {tag}")

        answer = f"Based on authorized sources for '{query}': " + " | ".join(evidence_lines)

        # Provenance verifier: confirm every cited tag is inside the authorized retrieved set
        emitted_tags = set(re.findall(r"\[[^\[\]]+#\d+\]", answer))
        assert emitted_tags.issubset(allowed_tags), "Hallucinated or unauthorized citation!"

        return RAGResponse(
            answer=answer,
            citations=tuple(citations),
            grounded=True,
            retrieved_count=len(top_chunks),
        )


class RAGSearchPlatform:
    """End-to-end RAG search platform facade."""

    def __init__(self) -> None:
        self.embedder = DeterministicEmbedder()
        self.chunker = RecursiveChunker(chunk_words=30, overlap_words=6)
        self.vector_index = VectorIndex(self.embedder)
        self.bm25_index = BM25Index()
        self.indexer = IncrementalDocumentIndexer(
            self.chunker, self.vector_index, self.bm25_index, self.embedder
        )
        self.retriever = HybridRetriever(self.vector_index, self.bm25_index)
        self.rrf = ReciprocalRankFusion(rrf_k=60)
        self.reranker = CrossEncoderReranker()
        self.assembler = GroundedAnswerAssembler()

    def ingest(self, doc: DocumentInput) -> IndexStats:
        return self.indexer.upsert_document(doc)

    def delete(self, tenant_id: str, doc_id: str) -> int:
        return self.indexer.delete_document(tenant_id, doc_id)

    def search(self, query: RAGQuery) -> RAGResponse:
        dense, bm25 = self.retriever.retrieve(
            tenant_id=query.tenant_id,
            principal_ids=query.principal_ids,
            query=query.query,
            candidate_k=max(10, query.top_k * 4),
        )
        fused = self.rrf.fuse(dense, bm25, top_n=max(10, query.top_k * 3))
        reranked = self.reranker.rerank(query.query, fused, top_k=query.top_k)
        return self.assembler.assemble(query.query, reranked)


# ---------------------------------------------------------------------------
# 6. Comprehensive Test Suite
# ---------------------------------------------------------------------------

def run_tests() -> None:
    platform = RAGSearchPlatform()

    # 1. Ingest multi-tenant & ACL-protected enterprise documents
    s1 = platform.ingest(
        DocumentInput(
            tenant_id="acme",
            doc_id="runbook_redis",
            title="Redis OOM Mitigation Runbook",
            content=(
                "When Redis hits maxmemory limit, check eviction policy allkeys-lru and "
                "inspect bigkeys with ERR_OOM_901 alerts.\n\n"
                "Scale read replicas or increase cluster shard memory before flushing."
            ),
            acl_allow=frozenset({"group:sre", "user:alice"}),
        )
    )
    assert s1.version == 1 and not s1.skipped_unchanged and s1.chunks_indexed == 2

    platform.ingest(
        DocumentInput(
            tenant_id="acme",
            doc_id="exec_layoff_memo",
            title="Confidential Q4 Restructuring",
            content="Executive confidential memo discussing Redis budget cuts and Q4 headcount.",
            acl_allow=frozenset({"group:exec"}),
        )
    )
    platform.ingest(
        DocumentInput(
            tenant_id="beta_corp",
            doc_id="beta_redis",
            title="Beta Corp Redis Guide",
            content="Beta Corp Redis OOM troubleshooting guide for ERR_OOM_901.",
            acl_allow=frozenset({"group:sre"}),
        )
    )

    # 2. Content-hash deduplication: identical re-ingest must be a zero-work no-op
    s1_dup = platform.ingest(
        DocumentInput(
            tenant_id="acme",
            doc_id="runbook_redis",
            title="Redis OOM Mitigation Runbook",
            content=(
                "When Redis hits maxmemory limit, check eviction policy allkeys-lru and "
                "inspect bigkeys with ERR_OOM_901 alerts.\n\n"
                "Scale read replicas or increase cluster shard memory before flushing."
            ),
            acl_allow=frozenset({"group:sre", "user:alice"}),
        )
    )
    assert s1_dup.skipped_unchanged and s1_dup.chunks_indexed == 0
    print("[PASS] RecursiveChunker & content-hash incremental dedup")

    # 3. Hybrid retrieval (BM25 exact code ERR_OOM_901 + semantic) & strict ACL isolation
    resp_sre = platform.search(
        RAGQuery(
            tenant_id="acme",
            principal_ids=frozenset({"group:sre"}),
            query="How do we handle ERR_OOM_901 in Redis?",
            top_k=3,
        )
    )
    assert resp_sre.grounded
    cited_docs = {c.doc_id for c in resp_sre.citations}
    assert "runbook_redis" in cited_docs
    assert "exec_layoff_memo" not in cited_docs  # ACL enforcement!
    assert "beta_redis" not in cited_docs        # Tenant isolation!
    assert "[runbook_redis#" in resp_sre.answer

    # Unauthorized user gets ZERO leaks and safe refusal
    resp_unauth = platform.search(
        RAGQuery(
            tenant_id="acme",
            principal_ids=frozenset({"group:interns"}),
            query="Executive confidential memo Q4 headcount",
            top_k=3,
        )
    )
    assert not resp_unauth.grounded and resp_unauth.retrieved_count == 0
    assert len(resp_unauth.citations) == 0
    print("[PASS] Strict pre-filtered ACLs, tenant isolation & refusal guardrail")

    # 4. Pre-filtering recall check: even if 50 higher-scoring unauthorized docs exist,
    # an authorized user must STILL retrieve their authorized doc (unlike post-filtering!).
    for i in range(15):
        platform.ingest(
            DocumentInput(
                tenant_id="acme",
                doc_id=f"secret_memo_{i}",
                title=f"Secret Project Zephyr {i}",
                content="Project Zephyr launch checklist and Zephyr deployment architecture.",
                acl_allow=frozenset({"group:exec"}),
            )
        )
    platform.ingest(
        DocumentInput(
            tenant_id="acme",
            doc_id="eng_zephyr_faq",
            title="Engineering Zephyr FAQ",
            content="Project Zephyr uses canary deployments for engineers.",
            acl_allow=frozenset({"group:eng"}),
        )
    )
    resp_eng = platform.search(
        RAGQuery(
            tenant_id="acme",
            principal_ids=frozenset({"group:eng"}),
            query="Project Zephyr",
            top_k=1,
        )
    )
    assert resp_eng.grounded
    assert len(resp_eng.citations) == 1 and resp_eng.citations[0].doc_id == "eng_zephyr_faq"
    print("[PASS] Pre-filtering preserves recall when unauthorized docs dominate corpus")

    # 5. Incremental update & tombstone removal of stale chunks
    upd = platform.ingest(
        DocumentInput(
            tenant_id="acme",
            doc_id="runbook_redis",
            title="Redis OOM Mitigation Runbook",
            content="Updated v2 policy: always trigger Sentinel failover_alpha instead of flushing.",
            acl_allow=frozenset({"group:sre", "user:alice"}),
        )
    )
    assert upd.version == 2 and upd.stale_chunks_removed == 2
    assert platform.vector_index.count_active() == platform.bm25_index.count_active()

    # Old keyword 'allkeys-lru' from v1 MUST be completely gone!
    resp_stale = platform.search(
        RAGQuery(
            tenant_id="acme",
            principal_ids=frozenset({"group:sre"}),
            query="allkeys-lru",
            top_k=3,
        )
    )
    assert not resp_stale.grounded

    # New v2 keyword 'failover_alpha' MUST be searchable immediately
    resp_fresh = platform.search(
        RAGQuery(
            tenant_id="acme",
            principal_ids=frozenset({"group:sre"}),
            query="failover_alpha",
            top_k=3,
        )
    )
    assert resp_fresh.grounded and resp_fresh.citations[0].doc_id == "runbook_redis"

    # Full delete removes all remaining chunks cleanly
    removed = platform.delete("acme", "runbook_redis")
    assert removed == 1
    resp_deleted = platform.search(
        RAGQuery(
            tenant_id="acme",
            principal_ids=frozenset({"group:sre"}),
            query="failover_alpha",
            top_k=3,
        )
    )
    assert not resp_deleted.grounded
    print("[PASS] Versioned atomic update, stale chunk tombstoning & document deletion")
    print("ALL RAG DOCUMENT SEARCH PLATFORM LLD TESTS PASSED!")


if __name__ == "__main__":
    run_tests()
