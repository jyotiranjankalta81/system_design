# RAG Document Search Platform (Embeddings & Vector Search) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for an **Enterprise RAG Document Search Platform** end-to-end—covering **Ingestion & Incremental Freshness**, **Hybrid Dense + BM25 Search & HNSW/PQ Sizing**, **Zero-Leak Enterprise ACL Enforcement**, **RRF + Cross-Encoder Reranking & Grounded Citations**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Multi-connector ingestion, incremental re-indexing, hybrid dense+lexical search, strict document ACL enforcement, grounded answers with verifiable citations. **NFR:** Search retrieval p95 `< 300 ms`, **zero ACL leaks**, freshness `< 1–5 min`, high recall & low hallucination. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `100M docs -> 1B chunks`, `768-dim float32` (`3 TB` raw / `~4.5 TB` HNSW) vs **PQ / int8** quantized RAM math (`~200–800 GB`), shard sizing (`32–64 shards`), embedding & indexing GPU/CPU throughput. |
| **09–13 min** | **3. APIs & Chunk/ACL Contracts** | `PUT /v1/documents/{doc_id}`, `POST /v1/rag/query`, canonical `ChunkRecord` with `doc_version`, `content_hash`, `parent_id`, `tenant_id`, and `acl_principals`. |
| **13–17 min** | **4. High-Level Design (HLD)** | Draw **two pipelines**: (1) **Ingestion:** `Connector -> Parser/OCR -> Chunker -> Embedding Batcher -> Vector + BM25 + ACL Store`; (2) **Query:** `Rewriter -> Pre-Filtered Hybrid Retriever -> RRF -> Reranker -> Grounded LLM + Citations`. |
| **17–24 min** | **5. Deep Dive #1: Ingestion, Chunking & Freshness** | Recursive/semantic chunking with overlap, **parent-child retrieval**, **content-hash deduplication**, versioned atomic swaps & **tombstoning** stale chunks within `1–5 min`. |
| **24–31 min** | **6. Deep Dive #2: Hybrid Search, HNSW & Quantization** | **HNSW** (`M`, `efConstruction`, `efSearch`), **IVF-PQ / int8 SQ** memory compression + two-stage rescoring, **BM25 + Dense Vector RRF**, **Cross-Encoder reranking**. |
| **31–36 min** | **7. Deep Dive #3: Enterprise ACLs & Grounding** | **Pre-filtering vs. Post-filtering** security/recall trap, roaring-bitmap ACL filters, **citation provenance (`[doc_id#chunk_idx]`)**, and refusal/anti-hallucination guardrails. |
| **36–42 min** | **8. LLD (Low-Level Design)** | `RecursiveChunker`, `IncrementalDocumentIndexer`, `HybridRetriever` (`BM25Index` + `VectorIndex` + ACL pre-filter), `ReciprocalRankFusion`, `CrossEncoderReranker`, `GroundedAnswerAssembler`. |
| **42–45 min** | **9. Ops, Edge Cases & Follow-ups** | Embedding model version migrations, permission-change fan-out storms, golden eval metrics (`Recall@K`, `nDCG`, faithfulness), rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Multi-Source Document Ingestion & Parsing:** Ingest PDFs, Docs, Wikis, Slack/Confluence, and code files; extract clean text/tables via OCR/layout parsers and split into searchable chunks.
2. **Incremental Updates & Deletions:** Detect edited or deleted documents quickly, re-embed *only* changed content, and atomically remove or tombstone stale chunks so outdated facts never surface.
3. **Hybrid Semantic + Lexical Retrieval:** Combine dense vector embeddings (semantic intent) with BM25 sparse keyword search (exact SKUs, error codes, acronyms, names), fused and reranked for precision.
4. **Strict Document-Level ACL Enforcement:** Every search result and generated answer must strictly respect the caller's `tenant_id` and group/user permissions (`ACL`)—including rapid permission revocations.
5. **Grounded Synthesis & Verifiable Citations:** Assemble retrieved chunks (or parent context) into an LLM prompt that cites exact sources (`[doc_id#chunk_idx]`) and refuses to fabricate answers when authorized evidence is absent.

### Non-Functional Requirements (NFR)
1. **Low Retrieval Latency:** Hybrid retrieval + ACL filtering + reranking **p95 < 300 ms** (before LLM token streaming begins).
2. **Zero ACL Leaks (Security Invariant):** A user must **never** retrieve, see cited, or infer text from an unauthorized document (`0%` false-allow tolerance).
3. **Index Freshness:** Document edits, deletions, and ACL revocations become effective in search within **1–5 minutes**.
4. **Billion-Chunk Scale & High Recall:** Support **100M documents (~1B chunks)** with high `Recall@50` (>92%) while bounding cluster RAM cost via vector quantization.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a multi-tenant Enterprise RAG Search Platform handling ~100M documents (1B chunks), <300ms p95 hybrid retrieval + reranking, 1–5 minute incremental freshness, zero ACL leaks, and inline citation provenance. Does that scope align with what you'd like to explore?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Corpus & Chunk Sizing
- **Total Corpus:** **100M documents**, avg **10 chunks/doc** (~400 tokens/chunk) $\rightarrow$ **1 Billion (`10^9`) chunks**.
- **Raw Text + Metadata:** `10^9 chunks * 2 KB` (text + offsets + ACLs + parent ref) = **2 TB** (stored on NVMe/SSD + Object Storage, not all in RAM).

### Vector Memory Math (Why Quantization Matters!)
Assume **768-dimensional embeddings**:
1. **Uncompressed `float32` (`4 bytes/dim`):**
   - Per vector: $768 \times 4\text{ B} = \mathbf{3{,}072\text{ B}} \approx \mathbf{3\text{ KB}}$.
   - `1B` vectors: $10^9 \times 3\text{ KB} = \mathbf{3\text{ TB}}$ raw vectors.
   - Add **HNSW graph pointers** (`M = 16` $\rightarrow$ `~32` bidirectional links/node $\times$ `8 B` = `~256 B/node`, plus upper layers $\approx$ **300–500 GB**) + overhead $\rightarrow$ **~3.5–4.0 TB RAM** (~60 high-memory 64 GB RAM nodes!).
2. **Scalar Quantization (`int8`, `1 byte/dim`) — 4x Compression:**
   - `1B` vectors $\times$ `768 B` = **768 GB** (+ `~300 GB` HNSW links) $\approx$ **~1.1 TB RAM** (minimal `<1%` recall drop when combined with disk rescoring!).
3. **Product Quantization (`PQ64` / `96 bytes/vec`) or DiskANN:**
   - `1B` vectors $\times$ `96 B` = **96 GB RAM** for compressed codes, keeping full `float32` vectors on local **NVMe SSD** for top-100 exact rescoring!

### Sharding & Indexing Throughput
- **Sharding:** Partition `1B` chunks across **32–64 shards** (`~15M–30M` chunks/shard, ~20–35 GB RAM each on `int8` HNSW), routed by `tenant_id` (mega-tenants split across sub-shards; small tenants co-located).
- **Indexing Throughput:** Suppose `5M` doc updates/day (~50M chunks/day $\rightarrow$ avg `~600 chunks/sec`, peak `5,000 chunks/sec`). A batched GPU embedding worker (`batch_size=64`) processes `~1,000 chunks/sec/GPU` $\rightarrow$ **~6–8 inference GPUs** handle peak ingestion easily.

---

## 3. APIs & Data Contracts (09–13 min)

### Document Ingestion / Update (`PUT /v1/documents/{doc_id}`)
```json
{
  "tenant_id": "acme_corp",
  "doc_id": "confluence_9941",
  "title": "Prod Incident Runbook: Redis OOM",
  "content": "...",
  "content_hash": "sha256:8b3f9c...",
  "acl_allow": ["group:sre", "user:alice"],
  "updated_at": "2026-12-05T10:15:00Z"
}
```

### Canonical Chunk Record (Stored Across Vector + BM25 + Metadata DB)
```json
{
  "chunk_pk": "acme_corp:confluence_9941:v4:003",
  "tenant_id": "acme_corp",
  "doc_id": "confluence_9941",
  "doc_version": 4,
  "chunk_idx": 3,
  "parent_id": "confluence_9941:sec_2",
  "content_hash": "sha256:41a2...",
  "acl_allow": ["group:sre", "user:alice"],
  "text": "When Redis memory exceeds maxmemory-policy...",
  "is_active": true
}
```

### RAG Query Endpoint (`POST /v1/rag/query`)
```json
{
  "tenant_id": "acme_corp",
  "principal_ids": ["user:bob", "group:sre", "group:eng"],
  "query": "How do we mitigate Redis OOM during traffic spikes?",
  "top_k": 5,
  "filters": { "source": "confluence" }
}
```
Response includes grounded `answer` with inline citations (`[confluence_9941#3]`) and `citations[]` array containing `(doc_id, chunk_idx, score, snippet)`.

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    subgraph Ingestion ["1. Async Ingestion & Freshness Pipeline (< 1-5 min)"]
        Conn["Connectors\n(Drive / Confluence / S3 / Slack)"] --> Queue["Kafka / Ingestion Queue"]
        Queue --> Parse["Parser & OCR\n(PDF / HTML / Tables)"]
        Parse --> Chunker["Recursive / Semantic Chunker\n+ Content-Hash Dedup"]
        Chunker --> Emb["GPU Embedding Batcher\n(Dense Vectors)"]
        Chunker --> BM25Write["BM25 Tokenizer / Indexer"]
        Emb --> VecIdx[("Distributed Vector Index\n(Sharded HNSW + PQ/int8)")]
        BM25Write --> LexIdx[("Sparse BM25 Index\n(Inverted Index / OpenSearch)")]
        Chunker --> MetaDB[("Metadata & ACL Store\n(Parent Chunks + Roaring Bitmaps)")]
    end

    subgraph Query ["2. Low-Latency Query & Grounding Pipeline (< 300ms Retrieval)"]
        User(["User / App"]) --> QGW["RAG Query Gateway\n(AuthN -> Resolve User Groups)"]
        QGW --> Rewrite["Query Rewriter & Embedder\n(HyDE / Synonym Expansion)"]
        Rewrite --> Hybrid["Hybrid Retriever\n(Parallel Dense + BM25 + ACL Pre-Filter)"]
        Hybrid <--> VecIdx
        Hybrid <--> LexIdx
        Hybrid <--> MetaDB
        Hybrid --> RRF["Reciprocal Rank Fusion (RRF)\n(Top-100 Candidates)"]
        RRF --> Rerank["Cross-Encoder Reranker\n(Top-100 -> Top-5)"]
        Rerank --> Ground["Grounded Prompt Assembler\n(Parent Context + Citation Rules)"]
        Ground --> LLM["LLM Generator\n(Streaming Answer + [doc#chunk] Citations)"]
        LLM --> User
    end
```

### End-to-End Flow Summary
1. **Ingestion:** Connectors emit doc change events to Kafka. Parser extracts text; Chunker checks `content_hash`—if unchanged, skip! Otherwise, split into parent-child chunks, embed in batches, write new `doc_version` chunks to **Vector Index**, **BM25 Index**, and **Metadata/ACL Store**, then tombstone/delete prior version chunks.
2. **Query:** Gateway resolves the caller's authoritative `principal_ids` from IdP/Group Cache (never trust client-supplied groups!). Query is embedded and sent in parallel to **Vector Index** + **BM25 Index** with **mandatory ACL pre-filtering**.
3. **Fusion, Rerank & Grounding:** Top candidates from both indexes are merged via **RRF**, rescored by a **Cross-Encoder**, expanded to parent windows if needed, and passed to the LLM with strict citation & refusal instructions.

---

## 5. Deep Dive #1: Ingestion, Chunking & Freshness (17–24 min)

### 5.1 Recursive Chunking & Parent-Child Retrieval
- **Why Naive Fixed-500-Char Chunking Fails:** Splits mid-sentence, breaks tables/code blocks, and drops section headers.
- **Recursive Structure-Aware Chunking:** Split hierarchically by `Markdown headings -> paragraphs -> sentences -> tokens`, keeping `10–15%` token overlap (`e.g. 400 tokens + 50 overlap`) and prepending breadcrumb headers (`Doc Title > Section > Text`) so every chunk is self-contained.
- **Parent-Child Retrieval Pattern:**
  - *Index small child chunks (`~200–300 tokens`)* so the embedding represents one crisp concept (much sharper cosine similarity!).
  - *Return the larger parent chunk (`~800–1,200 tokens`)* stored in Metadata DB to the LLM so it has full surrounding context and doesn't hallucinate missing caveats!

### 5.2 Incremental Updates, Content-Hash Dedup & Tombstones
- **Problem:** A `100-page` doc changes 1 paragraph. Re-embedding all 200 chunks wastes 99% of GPU compute—and worse, during an update, old and new chunks can both match!
- **Solution — Versioned Atomic Swap + Chunk Hashing:**
  1. Compute `doc_hash`; if identical to active version, **no-op**.
  2. Chunk the new document (`v_new = v_old + 1`) and compute `chunk_hash` per chunk; reuse existing embeddings for unchanged chunks!
  3. Upsert `v_new` chunks marked `doc_version = v_new`, atomically flip `active_version[doc_id] = v_new` in Metadata Store, and **enqueue tombstones / hard deletes** for `doc_version < v_new`.
  4. Queries filter `doc_version == active_version` (or filter tombstoned IDs via per-shard bitmap) so **zero stale chunks ever appear**, even during background compaction!

---

## 6. Deep Dive #2: Hybrid Search, HNSW & Quantization (24–31 min)

### 6.1 Why Hybrid Search (Dense + BM25)?
- **Dense Vectors excel at:** Paraphrases, conceptual queries (*"memory exhaustion crash"* $\leftrightarrow$ *"OOM killer"*).
- **Dense Vectors fail at:** Exact identifiers (`ERR_CONNECTION_RESET_409`), SKU codes (`XJ-900`), rare proper nouns, and exact quotes.
- **BM25 Sparse Search** nails exact lexical terms. Running both in parallel and merging with **Reciprocal Rank Fusion (RRF)** dramatically outperforms either alone!

### 6.2 HNSW Parameters & Two-Stage Quantized Rescoring
- **HNSW (Hierarchical Navigable Small World):** Multi-layer proximity graph giving `O(log N)` approximate nearest-neighbor search:
  - `M = 16–32`: max bidirectional neighbors per node (trades RAM & build speed for recall).
  - `efConstruction = 200`: candidate pool during index build (higher = better graph quality).
  - `efSearch = 64–128`: runtime beam width (tuned per query latency vs recall SLA).
- **Two-Stage Quantization Pattern (Memory Efficiency without Recall Loss):**
  1. Search fast **in-memory `int8` / `PQ` HNSW** for `top_k * 4` (`~200` candidates).
  2. Fetch exact `float32` vectors from NVMe/mmap for just those `200` candidates and recompute exact cosine similarity (`< 2 ms`) before fusion!

### 6.3 Reciprocal Rank Fusion (RRF) + Cross-Encoder Reranking
- Vector cosine scores (`[0.3, 0.9]`) and BM25 scores (`[2.1, 45.0]`) are on **incompatible scales**—never average raw scores!
- **RRF Formula** uses rank positions only (parameter-free and robust):
  $$\text{RRF}(d) = \sum_{r \in \{\text{dense}, \text{bm25}\}} \frac{1}{k + \text{rank}_r(d)}, \quad k = 60$$
- **Cross-Encoder Reranker:** A bi-encoder embeds query and chunk independently; a **Cross-Encoder** (`e.g. BGE-Reranker`) jointly attends `(query, chunk)` across the **Top-50 to Top-100** RRF candidates in `~30–60 ms` on GPU, boosting top-5 precision by `+10–20%`.

---

## 7. Deep Dive #3: Enterprise ACL Enforcement & Grounding (31–36 min)

### 7.1 Pre-Filtering vs. Post-Filtering (Critical Security & Recall Trade-Off!)
```mermaid
flowchart LR
    Q["Query + User Principals\n[user:bob, group:eng]"] --> Choice{"When to apply ACLs?"}
    Choice -->|"BAD: Post-Filter\n(Top-K then strip)"| Post["Recall collapses to 0!\n(or leaks existence via timing/counts)"]
    Choice -->|"GOOD: Pre-Filter\n(Bitmap Mask inside HNSW/BM25)"| Pre["Guaranteed Top-K Authorized Results\n+ Zero Unauthorized Vector Distance Leaks"]
```
- **Why Post-Filtering Fails:** If Bob asks *"Q4 layoff plan"* and only has access to 2 docs while 500 executive docs match semantically, retrieving `Top-20` and post-filtering returns **0 results**—even though Bob *does* have 2 matching docs! Worse, score-threshold side channels can leak existence.
- **Production Solution — Bitmap Pre-Filtering:**
  - Every shard maintains an inverted **Roaring Bitmap** mapping `principal_id -> set of allowed chunk_ids` (plus `tenant_id` shard isolation).
  - During HNSW graph traversal, **skip scoring/returning** nodes outside the allowed bitmap—while still **traversing** graph edges through blocked nodes if needed so graph connectivity never breaks (or fall back to brute-force scan if selectivity `< 1%`!).

### 7.2 Decoupling ACL Updates from Re-Embedding
- If `group:eng` gains/loses a user or a doc shares with a new team, **never re-embed the document!**
- Group membership lives in the **IdP/AuthZ lookup** (resolved at query time in `< 5 ms`), and per-doc `acl_allow` lives in the lightweight **Metadata/Bitmap Index**—updated in milliseconds!

### 7.3 Citation Provenance & Hallucination Guardrails
- Wrap each retrieved chunk in explicit tags: `<source id="doc_42#3" title="...">...</source>`.
- Instruct the LLM: *"Answer ONLY using `<source>` tags. Cite every factual claim inline as `[doc_id#chunk_idx]`. If evidence is insufficient, say 'I don't have authorized information to answer that.'"*
- **Post-Generation Citation Verifier:** Regex-verify that every `[doc_id#chunk_idx]` emitted by the LLM actually exists in the **authorized retrieved set**—stripping or flagging any hallucinated citation before showing the user!

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class RAGSearchPlatform {
        -IncrementalDocumentIndexer indexer
        -HybridRetriever retriever
        -ReciprocalRankFusion rrf
        -CrossEncoderReranker reranker
        -GroundedAnswerAssembler assembler
        +ingest(DocumentInput) IndexStats
        +deleteDocument(tenantId, docId) void
        +searchAndAnswer(RAGQuery) RAGResponse
    }
    class RecursiveChunker {
        -int chunkSize
        -int overlap
        +chunk(DocumentInput, version) List~ChunkRecord~
    }
    class IncrementalDocumentIndexer {
        -RecursiveChunker chunker
        -VectorIndex vectorIndex
        -BM25Index bm25Index
        -Dict activeVersions
        +upsertDocument(DocumentInput) IndexStats
        +deleteDocument(tenantId, docId) int
    }
    class HybridRetriever {
        -VectorIndex vectorIndex
        -BM25Index bm25Index
        +retrieve(tenantId, principals, query, topK) RetrievalCandidates
    }
    class VectorIndex {
        +add(ChunkRecord, vector) void
        +remove(chunkPk) void
        +searchPreFiltered(queryVec, allowedFn, topK) List~ScoredChunk~
    }
    class BM25Index {
        +add(ChunkRecord) void
        +remove(chunkPk) void
        +searchPreFiltered(queryTokens, allowedFn, topK) List~ScoredChunk~
    }
    class GroundedAnswerAssembler {
        +assemble(query, rankedChunks) RAGResponse
    }

    RAGSearchPlatform --> IncrementalDocumentIndexer
    RAGSearchPlatform --> HybridRetriever
    RAGSearchPlatform --> GroundedAnswerAssembler
    IncrementalDocumentIndexer --> RecursiveChunker
    IncrementalDocumentIndexer --> VectorIndex
    IncrementalDocumentIndexer --> BM25Index
    HybridRetriever --> VectorIndex
    HybridRetriever --> BM25Index
```

*(See runnable reference implementation in [rag_document_search_platform_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/rag_document_search_platform_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **Dual-Index Consistency (Vector + BM25):** Write to Kafka once and fan out idempotently via `chunk_pk = tenant:doc:version:idx`; run a periodic **reconciliation sweeper** comparing Metadata DB `active_version` against Vector/BM25 indexes to purge orphaned chunks.
- **Blue-Green Embedding Model Upgrade:** You cannot mix `v1` and `v2` embeddings in the same HNSW index. Stand up a new index collection, backfill asynchronously from raw chunks in Object Storage, shadow-test `Recall@K`, and flip read traffic atomically.
- **Evaluation Pipeline (RAG Triad):** Continuously measure **Context Recall/Precision**, **Answer Faithfulness (Groundedness)**, and **Citation Accuracy** on a golden QA dataset before shipping chunker or reranker changes.

### Top 10 Rapid-Fire Interview Follow-ups
1. **Why not store everything in Postgres `pgvector`?**
   - `pgvector` is great up to `~1–10M` vectors on a single node, but at `1B` chunks (`~1–4 TB` HNSW) you need distributed sharded vector engines (Qdrant/Milvus/Vespa/OpenSearch) with horizontal sharding, PQ quantization, and independent compute/storage scaling.
2. **How do you handle a massive enterprise group rename or permission revocation?**
   - Group memberships (`user -> groups`) are resolved dynamically at query time via IdP/SpiceDB/Zanzibar cache—revoking Bob from `group:sre` takes effect on his very next query in `<1s`, touching **zero** vector chunks!
3. **What happens in HNSW when a restrictive ACL filter blocks 99% of nodes?**
   - Pure filtered-HNSW traversal can get stuck or degrade if almost all neighbors are disallowed. Hybrid engines fall back automatically to an **exact brute-force scan** over the small pre-filtered posting list whenever `allowed_count < threshold` (e.g., `< 5,000` chunks).
4. **How do you prevent prompt injection hidden inside indexed documents (Indirect Prompt Injection)?**
   - Wrap retrieved chunks in explicit data delimiters, strip/neutralize instruction-like imperatives from untrusted docs, and ensure the RAG LLM has zero privileged tool-calling permissions beyond generating text.
5. **Why use RRF instead of normalizing cosine similarity + BM25 min-max scores?**
   - Min-max normalization breaks when a query has only 1–2 hits or skewed score distributions. RRF uses ranks (`1/(60 + rank)`), which is scale-invariant and requires zero tuning across corpora.
6. **When does Cross-Encoder reranking hurt latency, and how do you budget it?**
   - Reranking scales linearly with `(candidates * avg_chunk_tokens)`. Cap reranker input at `Top-50` or `Top-100` chunks truncated to `~256` tokens on batched GPU inference (`~30–50 ms` p95) and skip or degrade to RRF-only if reranker circuit breaker trips.
7. **How do you handle PDFs with complex multi-column layouts and tables?**
   - Use layout-aware parsers (Docling / Unstructured / Vision-LLM OCR) that preserve reading order and emit tables as Markdown/HTML rather than flattening columns left-to-right; keep entire small tables inside single chunks.
8. **How do you deduplicate near-identical documents (e.g., copied templates across folders)?**
   - Hash normalized document text (`SimHash`/`MinHash` or `SHA-256`) during ingestion to skip redundant embedding compute, or collapse duplicate `doc_id`s during post-RRF diversity filtering (MMR).
9. **What if the LLM ignores citations or cites the wrong chunk?**
   - Enforce structured JSON or strict `[doc_id#chunk_idx]` post-verification against the retrieved set, and drop/regenerate sentences whose citations don't exist in the authorized context.
10. **How do you handle multi-tenancy at 1B chunks without noisy neighbors?**
    - Use **tiered sharding**: pack small tenants into shared multi-tenant shards (filtered by `tenant_id` bitmap) and isolate whale tenants onto dedicated shards/collections with per-tenant QPS rate limits.

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: our RAG Document Search Platform separates **incremental ingestion** from **sub-300ms hybrid retrieval**. On ingestion, documents are parsed, split via **structure-aware recursive parent-child chunking**, deduplicated by **content hash**, and atomically versioned across **int8/PQ quantized HNSW vector shards** and a **BM25 inverted index**—tombstoning stale chunks within minutes. On query, we resolve the caller's authoritative groups, execute **ACL pre-filtered dense + BM25 search**, fuse results via **Reciprocal Rank Fusion**, rescore Top-100 candidates with a **Cross-Encoder**, and generate **grounded answers with verified `[doc_id#chunk_idx]` citations**—guaranteeing zero ACL leaks at billion-chunk scale."*
