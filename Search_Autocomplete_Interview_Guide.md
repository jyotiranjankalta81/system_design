# Search Autocomplete (Typeahead) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can nail a 45-minute **Search Autocomplete (Typeahead)** interview—covering **Trie + Top-K Precomputation**, **Edge & Redis Caching**, **Prefix Sharding & Hot-Prefix Mitigation**, **Real-Time Trending / Decay Aggregation**, **Personalization & Safety Filtering**, and **thread-safe LLD**.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | Functional (top-5/10 prefix suggestions per keystroke, popularity + trending ranking, typo tolerance, profanity filtering), Non-functional (`< 50–100 ms` end-to-end latency, 100K+ QPS, 99.99% availability). |
| **05–09 min** | **2. Back-of-the-Envelope Math** | Keystroke QPS (`10M DAU` $\rightarrow$ `~100K QPS`), Unique query vocabulary (`100M` queries), Trie RAM footprint (`~20–50 GB` in-memory), **bandwidth savings via client debouncing**. |
| **09–13 min** | **3. API Contract & Client Optimizations** | `GET /v1/suggest?q=sys&limit=10`; debouncing (`100–150 ms`), browser caching, HTTP/2 multiplexing, aborting stale in-flight requests. |
| **13–23 min** | **4. HLD + Deep Dive #1: Trie + Precomputed Top-K & Sharding** | Why naive SQL `LIKE 'sys%'` fails; **Prefix Trie with cached Top-K lists at every node** ($O(P)$ lookup); **Trie Memory Compression (Radix Tree / Patricia Trie)**; Prefix-range sharding + hot-prefix mitigation. |
| **23–32 min** | **5. Deep Dive #2: Data Collection, Decay & Real-Time Updates** | Asynchronous Kafka log pipeline, **Exponential Time-Decay** (`score * e^{-lambda * dt}`), offline batch Trie rebuild + **Blue-Green Atomic Pointer Swap** (never mutate a live serving Trie under read load!), real-time trending overlay. |
| **32–40 min** | **6. LLD (Low-Level Design)** | Class diagram, `RadixTrie` / `TrieNode` with Top-K list, `RankingStrategy` (Frequency + Time Decay), `ProfanityFilter`, `AutocompleteService` (atomic snapshot swap + prefix cache). |
| **40–45 min** | **7. Edge Cases, Personalization & Follow-ups** | Multi-language UTF-8, mid-query typo tolerance, personalized history blend, privacy/PII scrubbing, and rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Prefix Suggestions:** Given a prefix string `p` (e.g., `"sys"`), return up to `K = 10` ranked query completions.
2. **Popularity + Recency Ranking:** Rank suggestions by historical query frequency blended with recent trending momentum.
3. **Incremental Real-Time Adaptation:** Trending topics (e.g., breaking news, live sports) should surface in minutes, not days.
4. **Safety & Policy Filtering:** Block hate speech, PII (credit cards, SSNs), and spam before they enter the Trie.
5. **Optional Enhancements:** Light typo tolerance (`"gogle"` $\rightarrow$ `"google"`), user recent history / geo-biasing.

### Non-Functional Requirements (NFR)
1. **Ultra-Low Latency:** Server processing `< 10–20 ms`, end-to-end **p99 < 100 ms** (faster than human typing cadence!).
2. **High Read QPS:** **100K–300K QPS** (since every typed character can fire a request).
3. **High Availability:** **99.99%**; if the ranking pipeline lags, continue serving the last valid Trie snapshot.
4. **Eventual Consistency:** Suggestions don't need read-your-own-writes immediately—minute-level updates are great.

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### 1. Traffic (QPS)
- Suppose **100M DAU**, average **10 searches/day**, average **4 autocomplete calls/search** (with client debouncing):
  $$\text{Daily Requests} = 100\text{M} \times 10 \times 4 = 4 \times 10^9\text{ req/day}$$
  $$\text{Avg QPS} = \frac{4 \times 10^9}{86{,}400} \approx \mathbf{46{,}000\text{ QPS}}, \quad \text{Peak QPS (3x)} \approx \mathbf{140{,}000\text{ QPS}}$$

### 2. Storage & Trie RAM Sizing
- Total raw searches/day = `1B`, many repeated. Keep top **100M unique clean queries** (occurring $\ge 3$ times).
- Average query length = `20 bytes`. Raw strings: $100\text{M} \times 20\text{ B} = \mathbf{2\text{ GB}}$.
- **Naive Trie with Top-10 pointers at every character node:**
  - ~`100M` strings share prefixes $\implies$ roughly `400M–600M` Trie nodes (or **~120M nodes** using a **Radix / Patricia Trie**!).
  - If each node stores up to `10` string references (`8 B` pointer or `4 B` query ID) + score (`4 B`) + child map: ~`100 bytes/node` $\implies$ **~12–40 GB RAM**.
- **Key Insight:** **40 GB easily fits on a single high-RAM machine (or 4 shards of 10 GB each replicated globally)!** We replicate the Trie horizontally for **QPS**, not because it doesn't fit in RAM!

---

## 3. API Design & Client-Side Optimizations (09–13 min)

### API Contract
```http
GET /v1/autocomplete?q=syste&limit=10&locale=en-US&region=IN
```
```json
{
  "prefix": "syste",
  "suggestions": [
    { "term": "system design interview", "score": 98210 },
    { "term": "system design primer", "score": 74100 }
  ]
}
```

### Crucial Client-Side Optimizations (Say These First!)
1. **Debouncing (`100–150 ms`):** Wait until the user pauses typing for `100 ms` before sending a request—cuts QPS by **50–70%**.
2. **Minimum Length / Empty-Prefix Cache:** Empty input (`""`) returns a static CDN-cached "Trending Now" list; 1–2 char prefixes (`"a"`, `"sy"`) are served directly from **CDN / Edge Cache** (`99%` hit rate!).
3. **Browser `Cache-Control` + Local LRU:** Cache prefix responses locally for `5–15 min`.
4. **Request Cancellation (`AbortController`):** Cancel stale in-flight requests if the user types another character so out-of-order responses never flicker in the UI.

---

## 4. HLD & Deep Dive #1: Trie + Precomputed Top-K & Sharding (13–23 min)

### High-Level Architecture Diagram

```mermaid
flowchart LR
    Client["Client Browser / App<br/>(Debounce 100ms + Local Cache)"] --> CDN["Edge CDN / API Gateway<br/>(Caches 1-3 char prefixes)"]
    CDN --> QuerySvc["Stateless Autocomplete API<br/>(Trie Replica Fleet - Read Only)"]
    CDN -.->|"Cache Hit (< 15ms)"| Client

    subgraph ReadTier ["In-Memory Serving Tier"]
        QuerySvc --> Redis["Redis Prefix Cache<br/>(Hot Prefixes)"]
        QuerySvc --> TrieShard["Sharded / Replicated Trie Workers<br/>(Active Snapshot in RAM)"]
    end

    subgraph WritePipeline ["Async Aggregation & Trie Builder"]
        QuerySvc -->|"Async Click/Search Log"| Kafka["Kafka (Search Queries)"]
        Kafka --> Flink["Stream Aggregator (Flink)<br/>Tumbling Windows + Decay"]
        Flink --> DB[("Aggregated Frequency DB<br/>(Cassandra / Bigtable)")]
        DB --> Filter["Safety / Profanity / PII Filter"]
        Filter --> Builder["Offline Trie Snapshot Builder"]
        Builder -->|"Atomic Blue-Green Swap"| TrieShard
    end
```

### Deep Dive #1: Making Trie Lookups $O(P)$ with Precomputed Top-K
- **Naive Trie:** Walk down prefix length $P$ (`"sys"` = 3 hops), then DFS the entire subtree below `"sys"` (`10M` descendants!) and sort them. **Way too slow (`> 500 ms`)!**
- **Production Trie (Precomputed Top-K per Node):**
  - Store `top_k: List[(term, score)]` (capped at `K = 10`) **directly on every Trie node** during build time!
  - Query time: Walk $P$ characters ($P \le 50$) and immediately return `node.top_k`!
  - **Time Complexity:** **$O(P)$** — literally **~0.01 ms** in RAM regardless of whether the corpus has 1M or 100M queries!
- **Memory Optimization — Compressed Radix Trie + String Interning:**
  - Collapse single-child chains (`s -> y -> s -> t -> e -> m` becomes 1 edge `"system"`). Reduces node count by **4–8x**.
  - Store only integer `term_id`s (`uint32`) in `top_k` lists, looking up actual strings in one flat string table.
  - Cap Trie depth at **max prefix length = 50 chars** (queries longer than 50 chars rarely benefit from autocomplete and just use the first 50 chars or fall back).

### Sharding & Hot-Prefix Problem
- If the Trie outgrows one machine (e.g., multi-language global corpus `200 GB`):
  - **Naive Range Sharding (`a-m` on Shard 1, `n-z` on Shard 2):** Unbalanced! `'s'`, `'c'`, `'w'` get way more queries than `'x'`, `'z'`.
  - **Prefix-Tree Load-Balanced Sharding:** Use ZooKeeper/ShardMap to split hot prefixes recursively based on traffic (e.g., Shard 1: `a–ba`, Shard 2: `bb–be`, Shard 3: `s` alone!).
  - **Single-Character Hot Spot (`"a"`, `"s"`, `"t"`):** There are only `26` 1-char prefixes and `676` 2-char prefixes! Cache all `1–3` char prefixes at the **Edge CDN & Redis**, so they **never even touch the Trie servers**!

---

## 5. Deep Dive #2: Aggregation, Exponential Decay & Zero-Downtime Updates (23–32 min)

### 1. Why Raw All-Time Counts Fail $\rightarrow$ Exponential Time Decay
- If `"iphone 12"` had 500M searches in 2020, raw counts would keep it above `"iphone 18"` forever!
- **Solution — Exponentially Decayed Score:**
  $$S_{\text{new}} = S_{\text{old}} \cdot e^{-\lambda \Delta t} + \text{recent\_count}$$
  - Choose half-life $T_{1/2}$ (e.g., 7 days $\implies \lambda = \frac{\ln 2}{7}$). Old queries fade naturally while fresh spikes climb rapidly.
- **Handling Real-Time Spikes ("World Cup Final"):**
  - Keep **two layers**:
    1. **Base Trie Snapshot** rebuilt every 1–6 hours from decayed historical aggregates.
    2. **Real-Time Trending Overlay** (small in-memory Trie updated every `10–30s` from a Kafka + Flink tumbling window), merged with Base Top-K at query time!

### 2. Zero-Downtime Trie Updates (Copy-on-Write / Blue-Green Snapshot Swap)
- **Never** mutate a serving Trie in-place while 100K QPS are reading it—write locks would stall readers and cause latency spikes.
- **How to update:**
  1. Builder constructs the new immutable Trie snapshot in memory (or pulls serialized snapshot from S3/GCS).
  2. Serving worker loads **Snapshot B** into inactive memory, warms it up, then performs an **atomic pointer swap** (`active_trie = snapshot_b`).
  3. Old **Snapshot A** is garbage-collected once in-flight reads drain. **Zero lock contention on the hot read path!**

---

## 6. LLD — Low-Level Design (32–40 min)

### Class Diagram

```mermaid
classDiagram
    class AutocompleteService {
        -AtomicRef~TrieSnapshot~ activeSnapshot
        -TrieSnapshot trendingOverlay
        -PrefixCache cache
        -SafetyFilter filter
        +suggest(prefix String, limit int) List~Suggestion~
        +recordQuery(query String)
        +rebuildSnapshot(decayFactor float)
    }
    class TrieSnapshot {
        -TrieNode root
        -int maxPrefixLen
        +lookup(prefix String, limit int) List~Suggestion~
    }
    class TrieNode {
        +Map~String, TrieNode~ children
        +List~Suggestion~ topK
        +int frequency
    }
    class SafetyFilter {
        <<interface>>
        +isAllowed(query String) bool
    }
    class BlocklistSafetyFilter {
        -Set~String~ bannedWords
        -Regex piiPattern
        +isAllowed(query String) bool
    }
    class Suggestion {
        +String term
        +double score
    }

    AutocompleteService --> TrieSnapshot : "atomic swap"
    AutocompleteService --> SafetyFilter
    TrieSnapshot *-- TrieNode
    TrieNode *-- Suggestion
    BlocklistSafetyFilter ..|> SafetyFilter
```

### Key LLD Design Choices
1. **Immutable `TrieSnapshot` + Atomic Pointer Swap:** Readers acquire a snapshot reference without any lock on Trie nodes! Writers build a new `TrieSnapshot` in the background and swap the reference atomically under a tiny reference-swap lock.
2. **Precomputed Top-K Propagation (`insert`):** When building a snapshot, update `topK` (sorted descending, capped at `K`) along every node on the path from root to terminal node so lookup is strictly $O(P)$.
3. **Fuzzy / Typo Fallback:** If exact prefix lookup returns `< limit` results, run a **bounded 1-edit-distance BFS** (`edit_distance <= 1`) on the Trie as a graceful fallback.
4. **Safety Gate Before Indexing:** `SafetyFilter` runs *before* inserting into the aggregator/Trie so blocked/PII queries never persist into snapshots.

> **Reference Implementation:** See [search_autocomplete_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/search_autocomplete_lld.py) for a complete, runnable Python implementation with:
> - Precomputed Top-K **Radix/Prefix Trie** (`TrieSnapshot`) with $O(P)$ lookup and bounded edit-distance typo fallback
> - **Exponential time-decay** query frequency aggregator + **Real-Time Trending Overlay** merge
> - **Profanity & PII `SafetyFilter`** (blocks emails, phone/SSN-like patterns, banned terms)
> - **Lock-free read path via atomic Blue-Green Snapshot Swap** + hot-prefix LRU cache
> - Thread-safety stress tests & deterministic verification

---

## 7. Personalization, Localization & Rapid-Fire Q&A (40–45 min)

### Personalization & Localization
- **Global Trie + Geo Tiers:** Maintain separate Trie snapshots per `locale/country` (`en-US`, `en-IN`, `ja-JP`) because `"football"` means completely different things in the US vs UK.
- **User Personalization:** Fetch the user's last `~50` queries from a fast KV store (`Redis`) and boost matching prefix completions locally in the API gateway before merging with the global Top-10.

### Rapid-Fire Tricky Follow-ups (Interview Knockouts!)
1. **Q: "Why precompute Top-K at every Trie node instead of doing a DFS on demand?"**
   - *A:* A 1-char or 2-char prefix like `"sa"` has millions of descendants. A runtime DFS would blow past the 20 ms SLA. Precomputing Top-10 at every node makes lookup $O(P)$ regardless of corpus size, at the modest cost of storing 10 pointers per node.
2. **Q: "How do you handle a sudden viral spike if the main Trie rebuilds only every 4 hours?"**
   - *A:* Pair the **Base Trie** (rebuilt periodically with time decay) with a tiny **Real-Time Trending Trie** fed by a 1-minute Flink tumbling window over Kafka search logs. Merge both Top-K lists at query time (deduplicated).
3. **Q: "How do you support typo tolerance (e.g. `'gogle'` $\rightarrow$ `'google'`) without destroying latency?"**
   - *A:* Only invoke fuzzy search when exact prefix lookup returns too few hits (or low-score hits), and cap Levenshtein traversal on the Trie at **edit distance $\le 1$** after matching the first 1–2 characters, or index common phonetic/spelling corrections from query logs (`"teh"` $\rightarrow$ `"the"`).
4. **Q: "What if a banned celebrity scandal or PII leaks into autocomplete?"**
   - *A:* Support an **immediate emergency denylist** checked at the API/Edge layer (filter-on-read) in milliseconds while the background Trie rebuild permanently purges it.
5. **Q: "How do you prevent a malicious bot from poisoning autocomplete suggestions (`autocomplete bombing`)?"**
   - *A:* Rate-limit log ingestion per IP/user/session, deduplicate repeated identical queries within a session window (count unique users/sessions rather than raw hits), and require a minimum unique-user threshold before a phrase enters the Trie.
