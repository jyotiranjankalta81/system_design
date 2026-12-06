# URL Shortener — Complete HLD & LLD Interview Guide (44-Minute Blueprint)

> **Goal:** After reading this guide, you should be able to drive a 45-minute System Design interview from requirements to HLD, deep dives (**Hashing, Caching, ID Generation**), and LLD without waiting for the interviewer to prompt you.

---

## 0. The 44-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | Functional, non-functional (read-heavy, low latency, high availability), edge cases (custom alias, TTL). |
| **05–10 min** | **2. Back-of-the-Envelope Math** | Write/Read QPS, `62^7` keyspace math, 5–10 yr storage, Redis cache sizing (80/20 rule). |
| **10–14 min** | **3. API & Data Model** | REST endpoints, `301` vs `302` trade-off, DB choice (NoSQL vs SQL) & schema. |
| **14–24 min** | **4. HLD + Deep Dive: ID Generation & Hashing** | Draw end-to-end flow; compare Hash+Truncate vs Auto-Increment vs Range Counter/KGS + Base62 + obfuscation. |
| **24–32 min** | **5. Deep Dive: Caching, Sharding & Scale** | Cache-Aside (Redis), hot-key mitigation (L1 cache), negative caching / Bloom filter, DB partitioning & consistent hashing. |
| **32–41 min** | **6. LLD (Low-Level Design)** | Core classes, interfaces, SOLID & Design Patterns (Strategy, Repository, Decorator), concurrency & thread safety. |
| **41–44 min** | **7. Reliability, Security & Wrap-up** | Rate limiting, malicious URL protection, analytics pipeline (Kafka), metrics/SLOs. |

---

## 1. Requirements (00–05 min)

### Functional Requirements (FR)
1. **Shorten URL:** Given a long URL, generate a unique, short URL (e.g., `https://sho.rt/aB3x9Z1`).
2. **Redirect:** Given a short URL, redirect the user to the original long URL.
3. **Custom Alias (Optional):** Allow users to specify a custom short code (e.g., `sho.rt/my-brand`).
4. **Expiration (TTL):** Support optional expiration time (default or user-defined).
5. **Basic Analytics (Optional/Async):** Track click counts without slowing down redirects.

### Non-Functional Requirements (NFR)
1. **Read-Heavy System:** Read-to-write ratio is heavily skewed (typically **100:1**).
2. **Low Latency:** Redirects must be fast (**p99 < 20–50 ms**).
3. **High Availability over Strong Consistency (AP over CP):** A redirect failure is unacceptable; slight delay in propagating a newly created URL or click count is acceptable.
4. **Uniqueness & Non-Predictability:** No two long URLs map to the same short code; sequential codes shouldn't be easily guessable/enumerable.
5. **Scale:** ~100M new URLs/month, 10-year retention.

> **Interview Tip — Ask 3 clarifying questions max, then propose defaults:**
> *"Should the same long URL always return the same short URL, or is generating a new code per request fine? Do we need custom aliases and TTL? Should we optimize for analytics (`302`) or browser caching (`301`)?"*

---

## 2. Back-of-the-Envelope Estimation (05–10 min)

Always state the **formula** first so the interviewer can swap numbers if they want.

### Traffic (QPS)
- **New URLs:** $100\text{M} / \text{month}$
  $$\text{Write QPS} = \frac{100 \times 10^6}{30 \times 86{,}400} \approx \frac{10^8}{2.6 \times 10^6} \approx 38.5 \approx 40\text{ writes/s}$$
  - Peak Write QPS ($\times 3$): **~120 writes/s**
- **Read:Write Ratio = 100:1**
  $$\text{Read QPS} = 40 \times 100 = 4{,}000\text{ reads/s}$$
  - Peak Read QPS ($\times 3$): **~12,000 reads/s** *(Note: at 100M writes/day, Write QPS $\approx 1{,}160/\text{s}$ and Read QPS $\approx 116{,}000/\text{s}$; architecture stays identical.)*

### Keyspace / Short Code Length
- Alphabet: **Base62** (`0-9`, `a-z`, `A-Z` = 62 URL-safe chars; avoids `+`, `/`, `=` in Base64).
- **6 chars:** $62^6 \approx 56.8\text{ billion}$
- **7 chars:** $62^7 \approx 3.52\text{ trillion}$
- Over 10 years: $100\text{M/mo} \times 120\text{ mo} = 12\text{ billion}$ URLs.
- **Decision:** **7 characters** gives $3.52\text{T}$ capacity—zero risk of exhaustion even at 10x growth.

### Storage (10 Years)
- Row size: `short_code` (7 B) + `long_url` (~500 B avg) + `created_at` (8 B) + `expires_at` (8 B) + `user_id` (8 B) + metadata $\approx 550\text{ B}$ (round to **500 B**).
- Total storage (10 yrs): $12 \times 10^9 \times 500\text{ B} = \mathbf{6\text{ TB}}$.

### Cache Memory (80/20 Rule)
- Daily reads: $4{,}000/\text{s} \times 86{,}400\text{ s} \approx 345.6\text{M reads/day}$.
- Caching the hot 20% of active URLs (~70M entries $\times$ 500 B) $\approx \mathbf{35\text{ GB}}$ RAM. Easily fits in a small Redis cluster.

---

## 3. API Design & Data Model (10–14 min)

### REST APIs
1. **Create Short URL**
   - `POST /api/v1/urls`
   - Request: `{ "longUrl": "https://...", "customAlias": "optional", "expiresAt": "optional-iso8601" }`
   - Response (`201 Created`): `{ "shortUrl": "https://sho.rt/aB3x9Z1", "expiresAt": "..." }`
   - Errors: `400 Bad Request` (invalid URL), `409 Conflict` (custom alias taken), `429 Too Many Requests`.

2. **Redirect**
   - `GET /{shortCode}`
   - Response: **`302 Found`** (or `301 Moved Permanently`) with `Location: <longUrl>` header.
   - Errors: `404 Not Found` (doesn't exist), `410 Gone` (expired).

#### Classic Interview Question: `301` vs `302`?
| Aspect | `301 Moved Permanently` | `302 Found` (Temporary) |
| :--- | :--- | :--- |
| **Browser Behavior** | Caches redirect locally; skips our server next time | Always hits our server (unless cache headers added) |
| **Server Load** | Lower | Higher (handled by Redis + CDN/Edge) |
| **Analytics & Control** | Lose click tracking; hard to revoke/expire | Full click analytics, TTL enforcement, A/B routing |
| **Recommendation** | Use if pure cost savings & static links | **Use `302` by default** when analytics or expiration matter |

### Database Choice & Schema
- **Access Pattern:** Simple key-value lookup (`short_code -> long_url`), no complex joins, massive read scale, horizontal partitioning needed.
- **Choice:** **NoSQL (DynamoDB / Cassandra)** or **Sharded PostgreSQL/MySQL**.
  - Key-value / Wide-column NoSQL (e.g., DynamoDB or Cassandra) shines for horizontal scaling on `short_code` as the partition key.
  - Note: If using custom aliases or strict uniqueness checks without collision, a conditional write (`attribute_not_exists(short_code)` in DynamoDB or `UNIQUE` constraint in SQL) guarantees atomicity.

```sql
-- Logical Schema
Table: url_mapping
----------------------------------------------------------
short_code   VARCHAR(10)  PRIMARY KEY   -- Partition Key
long_url     TEXT         NOT NULL
user_id      BIGINT       NULL
created_at   TIMESTAMP    NOT NULL
expires_at   TIMESTAMP    NULL          -- Used for TTL / lazy delete
```

---

## 4. High-Level Design & Deep Dive #1: ID Generation & Hashing (14–24 min)

```mermaid
flowchart LR
    Client([Client]) --> CDN[CDN / Edge]
    CDN --> LB[Load Balancer + Rate Limiter]
    LB --> API[URL Service Instances]

    subgraph WritePath ["Write Path (POST /api/v1/urls)"]
        API -->|Fetch ID batch| Coord[(ZooKeeper / etcd\nRange Allocator)]
        API -->|Conditional Put| DB[(Sharded DB / NoSQL\nPartitioned by short_code)]
    end

    subgraph ReadPath ["Read Path (GET /shortCode)"]
        API -->|1. Check L1 / Redis| Redis[(Redis Cluster\nCache-Aside)]
        API -->|2. Guard 404s| BF[Bloom Filter]
        API -->|3. Cache Miss| DB
    end

    API -.->|Async Click Event| MQ[Kafka] --> Analytics[(Analytics DB)]
```

### Deep Dive: How to Generate the 7-Char Short Code?

Explain the **3 main approaches** and why you pick #3:

#### Approach 1: Cryptographic Hash (MD5 / SHA-256) + Base62 + Truncation
1. Compute `MD5(long_url)` (128 bits) $\rightarrow$ take first 43 bits $\rightarrow$ Base62 encode to 7 chars.
2. **Pros:** Stateless; same `long_url` hashes to the same code (natural deduplication).
3. **Cons:**
   - **Collisions!** Truncating to 43 bits causes birthday-paradox collisions well before $3.5\text{T}$ (at ~50% probability around $\sqrt{2^{43}} \approx 3\text{M}$ keys if not checked!).
   - Must query DB on every write to detect collision; if it exists for a *different* `long_url`, append salt/counter and re-hash $\rightarrow$ unpredictable write latency.

#### Approach 2: Database Auto-Increment ID + Base62
1. Insert row into SQL DB, get `id = 1000001`, convert `id` to Base62 (`4C92`).
2. **Pros:** Zero collisions, simple.
3. **Cons:**
   - **Single point of failure / write bottleneck** on single DB auto-increment.
   - **Predictable / enumerable:** Competitors or scrapers can iterate `a, b, c...` and scrape all URLs or estimate business volume.

#### Approach 3 (Recommended): Distributed Range-Based Counter + Base62 + Obfuscation
1. **How it works:**
   - A lightweight coordination service (**ZooKeeper / etcd**, or an atomic DB range table) hands out disjoint numeric ranges to each App Server on startup (e.g., Server A gets `[1,000,000 .. 1,999,999]`, Server B gets `[2,000,000 .. 2,999,999]`).
   - Each App Server holds its range **in memory** using an atomic counter (`AtomicLong` / mutex). Generating a new ID takes **nanoseconds with zero network calls**!
   - When a server exhausts 80% of its range, it pre-fetches the next 1M-block asynchronously.
   - If a server crashes, unused IDs in that block are simply skipped (tiny loss out of $3.52\text{ trillion}$).
2. **Fixing Predictability (Key Interview Bonus!):**
   - **Option A:** Pass the sequential 42-bit integer through a reversible **Feistel cipher** or **XOR + bit-permutation** (bijective mapping: 1-to-1 within `[0, 62^7 - 1]`) before Base62 encoding! Output looks completely random, yet remains mathematically **100% collision-free**.
   - **Option B (KGS — Key Generation Service):** Pre-generate random 7-char keys offline in a `unused_keys` DB table; KGS hands batches to App Servers in memory. (Slightly more operational overhead than Range Counter + Feistel, but equally valid—mention both!)

> **Interview Catchphrase:** *"Base62 is encoding, not hashing. By combining a ZooKeeper-backed disjoint range allocator with a bijective bit-permutation and Base62 encoding, we get zero collisions, O(1) in-memory generation, horizontal scalability, and non-guessable URLs."*

---

## 5. Deep Dive #2: Caching, Sharding & Scaling (24–32 min)

### Caching Strategy (Redis Cluster)
1. **Pattern: Cache-Aside (Lazy Loading)**
   - **Read:** Check Redis for `short_code`. Hit $\rightarrow$ return `long_url` (~1–2 ms). Miss $\rightarrow$ query DB $\rightarrow$ populate Redis with TTL $\rightarrow$ return.
   - **Write:** Write to DB first (source of truth). Optionally write-through for hot links, or let first read populate cache.
2. **Eviction Policy:** **LFU (`allkeys-lfu`)** or **LRU (`allkeys-lru`)**. LFU is ideal because viral URLs stay hot while one-off spikes age out cleanly.
3. **3 Caching Edge Cases & Fixes (Show Seniority!):**
   - **Cache Penetration (404 Storms):** Attacker requests millions of random non-existent codes (`sho.rt/zzzzzz1`). Every request misses Redis and hits DB.
     - *Fix:* Put a **Bloom Filter** in front of DB (or in-memory on API servers synced periodically) AND/OR **negative caching** (`SET short_code "__NULL__" EX 60`).
   - **Hot Key / Celebrity Link:** A celebrity tweets a link $\rightarrow$ 100k QPS hits **one** Redis shard!
     - *Fix:* Add a tiny **L1 in-process cache** (e.g., Caffeine/Guava/local LRU) on each API server with a short TTL (5–30s), OR replicate hot keys across shards (`code#0`..`code#9` chosen randomly).
   - **Cache Stampede (Thundering Herd):** A viral key expires in Redis and 1,000 concurrent requests hit the DB at once.
     - *Fix:* **Request coalescing (`singleflight`)** on the API server so only 1 thread queries DB per missing key while others wait for its result.

### Consistent Hashing & Partitioning
- **Redis Cluster:** Uses hash slots (`CRC16(key) % 16384`) or **Consistent Hashing with Virtual Nodes** so adding/removing a cache node only remaps ~`1/N` of keys instead of invalidating the whole cache.
- **Database Sharding:** Partition by **`short_code`** (hash-based partitioning) for even distribution of reads and writes. (Avoid range partitioning by creation time, which creates write hot-spots on the newest shard.)

---

## 6. Low-Level Design (LLD) (32–41 min)

### Core Class Diagram

```mermaid
classDiagram
    class UrlShortenerController {
        -UrlShortenerService service
        -RateLimiter rateLimiter
        +shortenUrl(request) ShortenResponse
        +redirect(shortCode) RedirectResponse
    }

    class UrlShortenerService {
        -IdGenerator idGenerator
        -UrlRepository repository
        -BloomFilter bloomFilter
        -AnalyticsPublisher analytics
        +createShortUrl(longUrl, customAlias, ttl) String
        +resolveUrl(shortCode) String
    }

    class IdGenerator {
        <<interface>>
        +nextId() long
    }

    class RangeBasedIdGenerator {
        -RangeAllocator allocator
        -AtomicLong current
        -long max
        +nextId() long
    }

    class Base62Encoder {
        +encode(id long) String
        +decode(code String) long
    }

    class UrlRepository {
        <<interface>>
        +save(mapping UrlMapping) boolean
        +findByShortCode(code String) UrlMapping
    }

    class CachedUrlRepository {
        -UrlRepository delegate
        -CacheClient cache
        +save(mapping UrlMapping) boolean
        +findByShortCode(code String) UrlMapping
    }

    UrlShortenerController --> UrlShortenerService
    UrlShortenerService --> IdGenerator
    UrlShortenerService --> UrlRepository
    RangeBasedIdGenerator ..|> IdGenerator
    CachedUrlRepository ..|> UrlRepository
    CachedUrlRepository --> UrlRepository : decorates
```

### Design Patterns to Highlight
1. **Strategy Pattern (`IdGenerator`):** Swap between `RangeBasedIdGenerator`, `SnowflakeIdGenerator`, or `HashIdGenerator` without changing service logic.
2. **Repository + Decorator Pattern (`CachedUrlRepository` wraps `DbUrlRepository`):** Keeps caching orthogonal to persistence; easy to unit test DB and cache independently.
3. **Token Bucket (`RateLimiter`):** Protects `POST /urls` from abuse per IP/userId.
4. **Observer / Async Publisher (`AnalyticsPublisher`):** Pushes `ClickEvent(shortCode, timestamp, referrer, country)` to Kafka asynchronously so redirect latency stays untouched.

### Concurrency & Thread-Safety Details
- **In-Memory Range Exhaustion:** Use a `ReentrantLock` / `synchronized` (or double-checked lock-free CAS loop) when `current >= max` so two threads don't both request a new range from ZooKeeper simultaneously.
- **Custom Alias Race Condition:** Two users request `sho.rt/launch` at the exact same millisecond.
  - *Fix:* Rely on the **DB's atomic conditional write** (`INSERT ... ON CONFLICT DO NOTHING` or DynamoDB `ConditionExpression: attribute_not_exists(short_code)`), NOT a check-then-insert in application code!
- **Cache Stampede:** Use per-key `singleflight` (or `ConcurrentHashMap<String, CompletableFuture<UrlMapping>>`) in `CachedUrlRepository.findByShortCode`.

---

## 7. Reliability, Security & Wrap-up (41–44 min)

1. **Abuse & Security:**
   - **Rate Limiting:** Token Bucket / Sliding Window at API Gateway / LB (e.g., max 20 writes/min per IP for anonymous users).
   - **URL Validation & Malicious Links:** Validate scheme (`http`/`https` only—block `javascript:` to prevent XSS), reject links to our own shortener domain (infinite redirect loop!), and run async checks against Google Safe Browsing / PhishTank to flag/disable malicious URLs.
2. **Expiration & Cleanup:**
   - **Lazy Deletion:** Check `expires_at` during `resolveUrl()` (and store matching TTL in Redis). If expired, return `410 Gone` and optionally delete asynchronously.
   - **Background Sweeper / Native DB TTL:** DynamoDB TTL or periodic batch job cleans expired rows from cold storage.
3. **Observability & SLOs:**
   - Redirect `p99 < 30 ms`, Availability `99.99%`.
   - Alerts on Redis hit-ratio drop (< 90%), range-allocator latency spikes, or 5xx rate > 0.1%.

---

## 8. Rapid-Fire Tricky Follow-ups (Be Ready!)

1. **Q: "What if the user provides the exact same long URL twice?"**
   - *A:* Default = generate new short URL (supports per-user analytics & independent TTL). If deduplication is required, maintain a secondary index / lookup on `SHA256(long_url)` (only for non-custom, non-TTL links).
2. **Q: "How do you handle a link going viral (100k QPS on one key)?"**
   - *A:* L1 in-memory cache on API servers (5–15s TTL) + `singleflight` on cache miss + CDN edge caching if `301`/public analytics aren't needed.
3. **Q: "What if a ZooKeeper node goes down?"**
   - *A:* ZooKeeper runs as a 3- or 5-node Raft/Zab quorum; app servers already hold 1M IDs in memory and prefetch at 80% usage, so even a brief coordinator election causes zero downtime.
4. **Q: "Why not use UUID?"**
   - *A:* UUIDv4 is 128 bits $\rightarrow$ ~22 chars in Base62, which defeats the purpose of a *short* URL.
5. **Q: "How do you migrate/scale Redis without downtime?"**
   - *A:* Consistent hashing with virtual nodes + warm up new nodes or let cache-aside populate lazily (ensure DB + singleflight can absorb temporary miss spike).
