# Google Search — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can lead a 45-minute System Design interview for **Google Search (Web-Scale Search Engine)** end-to-end—from requirements and petabyte-scale capacity math to **Crawling & Indexing Pipelines**, **Sharded Inverted Index + Skip Lists**, **Multi-Stage Ranking (BM25 + PageRank + Learning-to-Rank)**, **Scatter-Gather Query Execution**, and **clean thread-safe LLD**.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | Functional (web crawling, full-text indexing, ranked retrieval, snippets, freshness), Non-functional (`< 200–500 ms` p99 query latency, 100K+ QPS, tens of billions of pages, high availability). |
| **05–09 min** | **2. Back-of-the-Envelope Math** | Corpus size (`50B` pages $\approx 5\text{ PB}$ raw / `500 TB` text), inverted index sizing (`~150 TB` compressed), RAM vs SSD tiering, QPS (`100K/s`), shard count. |
| **09–13 min** | **3. API Contract & Data Model** | `Search(query, page, filters)` response contract; Document store, Lexicon (Term Dictionary), Posting Lists, Forward Index (snippets), Link Graph. |
| **13–22 min** | **4. HLD + Deep Dive #1: Indexing & Sharding** | Offline + near-real-time indexing pipeline; **Document-ID vs Term-ID Partitioning** (and why Document-ID wins at Google scale); LSM-style immutable segments + tiering (hot RAM vs cold SSD). |
| **22–32 min** | **5. Deep Dive #2: Query Execution & Multi-Stage Ranking** | Query rewriting/spellcheck, **Scatter-Gather** over document shards, **WAND / Block-Max WAND** pruning, **L0 (BM25 + PageRank) $\rightarrow$ L1 (GBDT/LTR) $\rightarrow$ L2 (Cross-Encoder/Neural re-ranker)**, query-result & posting-list caching, snippet generation. |
| **32–40 min** | **6. LLD (Low-Level Design)** | Class diagram, `Tokenizer`/`Analyzer`, `InvertedIndex` with `PostingList` intersection & skip pointers, `BM25Scorer` + `PageRank` fusion, `QueryCoordinator` (scatter-gather + top-K heap). |
| **40–45 min** | **7. Freshness, Operations & Follow-ups** | Caffeine-style incremental indexing, spam/adversarial SEO defense, tail-latency mitigation (hedged requests), and rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Web Ingestion & Indexing:** Continuously crawl, parse, deduplicate, and index web pages into a searchable index.
2. **Keyword & Phrase Search:** Support multi-term queries (`AND` semantics by default, optional `OR`, exact `"phrase"`, site filters) with stemming and stop-word handling.
3. **Relevance Ranking:** Rank matching documents using both **query-dependent signals** (BM25, term proximity, title/anchor boosts, semantic/neural match) and **query-independent signals** (PageRank/authority, freshness, spam score).
4. **Rich Snippets & Metadata:** Return title, URL, and highlighted query-contextual snippet for the top-K results (`K = 10` per page).
5. **Freshness Updates:** Newly published or breaking news pages should become searchable within **seconds to minutes**, not weeks.

### Non-Functional Requirements (NFR)
1. **Low Query Latency:** End-to-end search latency **p99 < 200–500 ms** across billions of documents.
2. **Massive Throughput & Availability:** Handle **100K+ QPS** globally with **99.99% availability** (degrade gracefully by returning partial shard results rather than failing the request).
3. **Petabyte Scale:** Index **20–50 billion** web pages with horizontal linear scalability.
4. **Eventual Consistency:** A few seconds/minutes lag between crawl and index visibility is acceptable for general web search (tighter for breaking news).

> **Interview Tip — Clarify scope in 30 seconds:**
> *"Should we focus on the core web search pipeline—crawling/indexing, distributed inverted index, query scatter-gather, and multi-stage ranking—while treating autocomplete and raw crawler frontier internals as adjacent components unless you'd like to dive into them?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### 1. Corpus & Storage Math
- **Indexed Corpus:** $50 \times 10^9$ (**50 Billion**) unique web pages.
- **Average Page Size:** ~`100 KB` raw HTML; ~`10 KB` extracted clean text (~`1,000` tokens, `300` unique terms after deduplication).
  - Raw compressed HTML store: $50 \times 10^9 \times 25\text{ KB (gzip)} \approx \mathbf{1.25\text{ PB}}$.
  - Clean text / Forward index (for snippets & L2 features): $50 \times 10^9 \times 3\text{ KB} \approx \mathbf{150\text{ TB}}$.
- **Inverted Index Size:**
  - Each doc contributes ~`300` unique `(term_id, doc_id, tf, positions)` postings.
  - Total postings: $50 \times 10^9 \times 300 = \mathbf{1.5 \times 10^{13}}$ (**15 Trillion postings**).
  - With **Delta/Varint/PForDelta compression** (`~4–8 bytes` per posting including positions):
    $$1.5 \times 10^{13} \times 6\text{ B} \approx \mathbf{90\text{ TB}}\text{ compressed index}$$

### 2. Sharding & Memory Math
- Put `~50M` documents per shard $\implies \mathbf{1{,}000\text{ Index Shards}}$ (each shard holds ~`90 GB` inverted index + ~`150 GB` forward/doc store).
- Keep **hot/tier-0 index** (top 20% authoritative/fresh pages) and **lexicon + skip pointers** pinned in RAM (`~32–64 GB RAM` per leaf server), with full postings on NVMe SSDs.
- With **RF = 3** replicas per shard for read throughput & HA $\implies$ **3,000 Leaf Index Nodes** per serving cluster (replicated across global regions).

### 3. Traffic & Bandwidth Math
- **100,000 Search QPS** globally (~`8.6B` searches/day).
- Notice: **Cache Hit Rate** on normalized queries is ~`30–50%` (head queries like `"youtube"`, `"weather"`).
- Cache miss traffic hitting the index: `~60,000 QPS`.
- Each query fans out to `1,000` shards (unless pruned by **Tiered Indexing** where Tier-0 satisfies 80% of queries!).
  - Average leaf node QPS: `60K QPS / 3 replicas = 20K QPS` per shard replica $\implies$ **20K QPS** per server is high, so popular shards use `5–10` replicas or **Tier-0 / Tier-1 routing** to keep per-leaf QPS `< 2K–5K`.

---

## 3. API Contract & Core Data Structures (09–13 min)

### External Search API (REST / gRPC)
```http
GET /v1/search?q=distributed+consensus+raft&page=1&size=10&lang=en&freshness=any
```
```json
{
  "query_id": "q-99812a",
  "corrected_query": null,
  "total_estimated_hits": 4280000,
  "latency_ms": 68,
  "results": [
    {
      "doc_id": 88192011,
      "url": "https://raft.github.io/",
      "title": "The Raft Consensus Algorithm",
      "snippet": "...Raft is a consensus algorithm that is designed to be easy to understand...",
      "score": 0.942
    }
  ]
}
```

### Core Data Structures Inside Every Index Shard
1. **Lexicon (Term Dictionary):** `term -> (term_id, df, posting_offset, max_bm25_upper_bound)`. Stored in RAM as a prefix-compressed FST / B-tree for $O(1)$–$O(\log V)$ lookup.
2. **Inverted Index (Posting Lists):** `term_id -> sorted[(doc_id, tf, payload/positions)]`.
   - `doc_id`s are sorted strictly ascending and **delta-encoded** (`d1, d2-d1, d3-d2...`), compressed with **PForDelta / Varint**.
   - Includes **Skip Pointers** every `128` docs storing `(last_doc_id_in_block, byte_offset, block_max_impact)` for **Block-Max WAND** fast intersection!
3. **Document / Forward Index:** `doc_id -> {url, title, pagerank, crawl_ts, clean_text_compressed}`. Used at the end to build snippets and extract features for the top `~200` candidates.

---

## 4. HLD & Deep Dive #1: Indexing Pipeline & Sharding (13–22 min)

### High-Level Architecture Diagram

```mermaid
flowchart TB
    User["User Browser / Mobile"] --> Edge["Global Anycast DNS + Edge Cache<br/>(Query Result Cache)"]

    subgraph ServingPlane ["Online Query Serving Plane (< 200 ms)"]
        Edge --> Blender["Query Blender / Aggregator<br/>(Spellcheck, Rewrite, Intent, Dedup)"]
        Blender --> Cache[("Distributed Query &<br/>Posting Cache (Redis)")]
        Blender -->|"Scatter (gRPC Fan-out)"| Mixer["Shard Leaf Mixer / Tier Router"]
        Mixer --> S0["Index Shard 0 (Replicas)<br/>Tier-0 RAM + Tier-1 NVMe"]
        Mixer --> S1["Index Shard 1 (Replicas)<br/>Tier-0 RAM + Tier-1 NVMe"]
        Mixer --> SN["Index Shard N (Replicas)"]
        Blender -->|"Fetch Snippets for Top-10"| DocStore[("Distributed Forward /<br/>Doc Store")]
    end

    subgraph IndexingPlane ["Offline & Near-Real-Time Indexing Plane"]
        Crawler["Web Crawler"] --> RawStore[("Raw Page Store /<br/>Object Storage")]
        RawStore --> Parser["HTML Parser + Dedup<br/>(SimHash) + Link Extractor"]
        Parser --> LinkGraph["Link Graph Engine<br/>(PageRank / Authority)"]
        Parser --> Indexer["Distributed Indexer<br/>(MapReduce / Percolator)"]
        LinkGraph --> Indexer
        Indexer -->|"Atomic Segment Push"| S0 & S1 & SN
        Indexer --> DocStore
    end
```

### Deep Dive #1: Index Partitioning — Document-ID vs Term-ID

This is a classic **Staff-level interview fork**. Always compare both and pick **Document-ID Partitioning**:

| Dimension | Term-ID Partitioning (`hash(term) % N`) | Document-ID Partitioning (`hash(doc_id) % N`) — **WINNER** |
| :--- | :--- | :--- |
| **Query Fan-out** | Only touches shards owning the query's terms (`2–5` shards). | Touches **all** shards (100% scatter-gather). |
| **Multi-Term Intersection** | **Terrible!** Must ship multi-MB posting lists over the network between shards to intersect `"new" AND "york"`. | **Local!** Each shard holds all terms for its subset of docs and intersects locally in RAM/SSD, returning only `Top-K` doc IDs! |
| **Load Balance / Hot Spots** | **Terrible!** Terms like `"the"` or `"2026"` melt one shard. | **Balanced!** Every shard gets an even slice of documents and query load. |
| **Updates & Deletions** | Updating 1 doc requires mutating hundreds of shards. | Updating 1 doc touches **1 shard**. |
| **Fault Tolerance** | Losing 1 shard makes terms invisible across the whole web! | Losing 1 shard drops `1/N` of docs (graceful degradation). |

### How Index Updates Work Without Locking Reads (Immutable Segments)
- Inverted indexes are **append-only immutable segments** (just like Lucene / LSM-trees):
  1. New/updated documents write to a small **In-Memory Delta Buffer** (searchable within seconds for freshness, e.g., Google Caffeine / Percolator).
  2. Periodically flush to an immutable disk segment.
  3. Background compaction merges small segments and drops tombstoned (`deleted` / superseded) `doc_id`s.
- **No reader locks!** Readers snapshot a consistent list of immutable segments; segment swaps are atomic pointer updates.

### Index Tiering (How Google Avoids Scanning All 50B Docs Every Query)
- Sort documents inside each shard by **Static Authority / Quality Score (PageRank + Click Signals)**.
- **Tier 0 (Top 5–10% highest-quality docs):** Lives in **RAM** across fast replicas. Answers 80%+ of queries in `< 30 ms` without touching SSDs!
- **Tier 1 (Remaining corpus):** Lives on **NVMe SSDs**. Only queried if Tier 0 yields fewer than `K` high-confidence matches (e.g., ultra-rare long-tail queries).

---

## 5. Deep Dive #2: Query Execution & Multi-Stage Ranking (22–32 min)

### 1. Query Understanding & Rewriting (Before Scatter)
1. **Normalization & Tokenization:** Lowercase, unicode fold, strip punctuation, tokenize.
2. **Spell Correction:** Edit-distance / noisy-channel model trained on query logs (`"gogle"` $\rightarrow$ `"google"`).
3. **Query Expansion & Synonyms:** `"ny"` $\rightarrow$ `("ny" OR "new york")`, intent classification (navigational vs informational vs local/fresh).

### 2. Fast Posting List Intersection & Block-Max WAND
For a query `"distributed consensus"`, suppose `"distributed"` has `50M` postings and `"consensus"` has `5M` postings:
- **Naive merge:** Linearly scan both lists ($55\text{M}$ steps).
- **Galloping / Skip Pointers:** Drive the intersection from the **rarest term first** (`"consensus"`), jumping ahead in `"distributed"` using skip blocks (`O(min(len(A), len(B)) * log(max/min))`).
- **Block-Max WAND (Weak AND):** Store `max_score` for every 128-doc block. If the sum of remaining terms' block upper bounds cannot beat the current `K`-th best score in our min-heap, **skip the entire 128-doc block without decompressing it!** This speeds up top-K retrieval by **5–10x**.

### 3. Multi-Stage Ranking Funnel (Latency Budget Allocation!)
You **cannot** run a giant Transformer neural model on 10,000,000 matching documents in 150 ms. Instead, use a funnel:

```text
50B Corpus
  │  (Inverted Index + Skip Lists / Block-Max WAND)
  ▼
~100,000 Matches  ──► Stage L0 (Per-Shard Cheap Scorer: BM25 + Static PageRank)  [< 20 ms]
  │
  ▼
Top 1,000 / Shard ──► Stage L1 (GBDT / Learning-to-Rank: ~100 features: title match, proximity, freshness, CTR) [< 40 ms]
  │
  ▼
Top 50 Merged     ──► Stage L2 (Neural Cross-Encoder / BERT Re-Ranker + Diversity + Dedup) [< 50 ms]
  │
  ▼
Top 10 Results    ──► Snippet Generation + Highlighting from Doc Store [< 15 ms]
```

### 4. Scoring Formula Intuition (L0)
- **BM25** handles term frequency saturation ($k_1$) and document length normalization ($b$):
  $$\text{BM25}(D, Q) = \sum_{t \in Q} \text{IDF}(t) \cdot \frac{f(t, D) \cdot (k_1 + 1)}{f(t, D) + k_1 \cdot \left(1 - b + b \cdot \frac{|D|}{\text{avgdl}}\right)}$$
- **PageRank** provides query-independent global link authority:
  $$PR(u) = \frac{1 - d}{N} + d \sum_{v \in B(u)} \frac{PR(v)}{L(v)}, \quad d = 0.85$$
- Combine in L0 via normalized linear/log fusion (`w_bm25 * norm(BM25) + w_pr * log(PR)`), then let **L1 LTR** learn non-linear interactions.

---

## 6. LLD — Low-Level Design (32–40 min)

### Class Diagram

```mermaid
classDiagram
    class Analyzer {
        <<interface>>
        +tokenize(text String) List~Token~
    }
    class StandardAnalyzer {
        -Set~String~ stopwords
        +tokenize(text String) List~Token~
    }
    class Posting {
        +int docId
        +int termFreq
        +List~int~ positions
    }
    class PostingList {
        -List~Posting~ postings
        -List~SkipEntry~ skips
        +intersect(other PostingList) List~int~
        +getPosting(docId int) Posting
    }
    class InvertedIndexShard {
        -int shardId
        -RWLock lock
        -Map~String, PostingList~ index
        -Map~int, DocumentRecord~ docs
        +addDocument(doc Document)
        +deleteDocument(docId int)
        +search(queryTokens List~String~, topK int) List~ScoredDoc~
    }
    class Scorer {
        <<interface>>
        +score(doc DocumentRecord, queryStats) float
    }
    class BM25PageRankScorer {
        -double k1
        -double b
        -double prWeight
        +score(...) float
    }
    class SearchEngineCoordinator {
        -List~InvertedIndexShard~ shards
        -LRUCache queryCache
        -ExecutorService scatterPool
        +indexDocument(doc Document)
        +search(query String, topK int) SearchResponse
    }

    SearchEngineCoordinator --> InvertedIndexShard : "scatter-gather"
    SearchEngineCoordinator --> Analyzer
    InvertedIndexShard *-- PostingList
    PostingList *-- Posting
    InvertedIndexShard --> Scorer
    StandardAnalyzer ..|> Analyzer
    BM25PageRankScorer ..|> Scorer
```

### Key LLD Design Patterns & Concurrency Details
1. **Strategy Pattern (`Analyzer`, `Scorer`):** Decouples text normalization (stemming, stop-words, field boosts) and ranking formulas (`BM25`, `BM25 + PageRank`) from the inverted index storage layer.
2. **Thread Safety (`RWLock` / Immutable Segment Snapshots):** Shards allow concurrent parallel searches across threads while serializing index mutations (or swapping immutable segment snapshots atomically).
3. **Top-K Bounded Min-Heap:** During shard scoring and coordinator merge, maintain a size-`K` min-heap (`heapq`) so memory and merge overhead stay $O(N \log K)$ instead of sorting all matches.
4. **Query Cache with TTL & Normalized Keys:** Canonicalize sorted query terms so `"raft consensus"` and `"consensus raft"` share cache entries when order-agnostic, with invalidation/TTL for freshness.

> **Reference Implementation:** See [google_search_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/google_search_lld.py) for a complete, runnable Python implementation with:
> - `StandardAnalyzer` (tokenization, stop-word filtering, simple stemming, positional tracking)
> - `PostingList` with skip pointers (`skip_interval`) for fast intersection & exact `"phrase"` matching
> - `InvertedIndexShard` with thread-safe `RWLock`, tombstone deletion, and **BM25 + PageRank** fusion scoring
> - `PageRankCalculator` computing iterative damped PageRank over the web link graph
> - `SearchEngineCoordinator` executing parallel **Scatter-Gather**, global Top-K merge, snippet generation with keyword highlighting, and LRU query caching
> - Full deterministic & concurrent verification suite

---

## 7. Freshness, Tail Latency & Wrap-Up (40–45 min)

### 1. Tail Latency at 1,000-Shard Fan-Out (The "Tail at Scale" Problem)
- If a query fans out to `1,000` shards and each shard has `p99 = 50 ms`, the probability that **at least one** shard is slow is $1 - 0.99^{1000} \approx \mathbf{99.996\%}$!
- **Fixes:**
  1. **Hedged Requests:** If a shard hasn't responded within `p95` (`25 ms`), send a duplicate request to another replica of that shard and take whichever returns first.
  2. **Soft Deadline / Partial Results:** Wait up to `120 ms` for shards; if 998/1000 shards replied, return results immediately rather than timing out the user!
  3. **Tier-0 Pruning:** Answer most queries from the small RAM-resident Tier-0 slice.

### 2. Freshness (Breaking News in Seconds)
- **Google Caffeine Architecture:** Replaced giant batch MapReduce rebuilds with **Percolator** (distributed incremental transactions over Bigtable): when a page is crawled, only the affected terms/segments update incrementally in seconds.
- **Dedicated Freshness / News Tier:** A small, fast-updating index of recent crawl results (`last 24h`) queried in parallel and blended into the top results when QDF (*Query Deserves Freshness*) triggers.

---

## 8. Rapid-Fire Tricky Follow-ups (Interview Knockouts!)

1. **Q: "Why does Google use Document-ID partitioning instead of Term-ID partitioning?"**
   - *A:* Multi-term queries require intersecting huge posting lists. Document-ID partitioning performs intersections locally inside each shard in microseconds, avoids network transfer of multi-MB posting lists, prevents hot shards on common words like `"the"`, and isolates updates/deletes to a single shard.
2. **Q: "How do you handle exact phrase queries like `\"system design interview\"` efficiently?"**
   - *A:* Store **term positions** inside each posting (`(doc_id, tf, [p1, p2, ...])`). First intersect the document IDs of all terms using skip pointers (filtering 99.9% of docs); only for surviving docs verify that `pos(t2) == pos(t1) + 1` and `pos(t3) == pos(t2) + 1`. For super-frequent bigrams (`"new york"`), pre-index bi-word phrases!
3. **Q: "How do you prevent SEO keyword stuffing from breaking BM25?"**
   - *A:* BM25's $k_1$ parameter provides **term-frequency saturation** (repeating a word 500 times gives virtually the same score as 8 times), combined with PageRank/authority, spam classifiers, and neural semantic matching in L1/L2.
4. **Q: "What happens if a user searches a 1-word query like `'facebook'` with 100M matching pages?"**
   - *A:* **Early Termination + Tiered Indexing + Block-Max WAND.** Because postings inside Tier 0 are ordered/partitioned by static authority (or max-impact blocks), the engine scans only the highest-authority blocks and stops as soon as the upper bound proves remaining docs cannot enter Top-K—plus `"facebook"` hits the edge query cache in `< 5 ms`.
5. **Q: "How do you remove a deleted or DMCA-takedown page immediately if segments are immutable?"**
   - *A:* Maintain a compact **in-memory Tombstone Bitset** per shard (`deleted_docs`). Filtering bitset lookup takes $O(1)$ per candidate doc at query time, and physical removal happens asynchronously during background segment compaction.
