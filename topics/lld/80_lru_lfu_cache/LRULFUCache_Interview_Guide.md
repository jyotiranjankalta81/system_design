# 80. Design an LRU / LFU Cache — Complete LLD Interview Guide

> **Priority:** P1 | **Key Concepts:** `HashMap` + Doubly Linked List (`O(1)`), Frequency Buckets, Optional TTL Expiration, Thread Safety (`ReentrantLock`, Lock Striping)  
> **Code:** [CacheSystem.java](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/80_lru_lfu_cache/CacheSystem.java)

---

## 1. Interview Clarifying Questions & Requirements

### Questions to Ask in the First 5 Minutes
1. **Eviction Policy:** Do we need LRU only, LFU only, or a unified `Cache<K, V>` interface supporting both? *(Yes, unified `Cache<K, V>` interface.)*
2. **Complexity Target:** Must `get` and `put` run in strict $O(1)$ average time? *(Yes—cannot scan entries or use a `PriorityQueue` which is $O(\log N)$.)*
3. **Capacity & Edge Cases:** What happens when `capacity == 0` or negative? *(Reject via `IllegalArgumentException`.)* What happens on `put` of an existing key? *(Update value, refresh recency/frequency, do not evict.)*
4. **TTL Support:** Should entries support optional per-key TTL expiration? *(Yes, lazy expiration on `get`/`put` + explicit `purgeExpired()`, using an injectable `java.time.Clock` for deterministic testing.)*
5. **Thread Safety & Scale:** Must it be thread-safe? How do we reduce lock contention under high concurrency? *(Single-lock `ThreadSafeCache` vs `StripedCache` partitioned across `N` shards.)*

### Functional Requirements (FR)
- `get(K key) -> Optional<V>`: Returns value if present and not expired; updates recency (LRU) or increments frequency (LFU).
- `put(K key, V value)` / `put(K key, V value, Duration ttl)`: Inserts or updates entry, evicting the LRU or LFU (tie-broken by LRU) key when at capacity.
- `remove(K key)`, `purgeExpired()`, `size()`, `stats()` (`hits`, `misses`, `evictions`, `expirations`).

### Non-Functional Requirements (NFR)
- **Strict $O(1)$** `get` and `put` for both LRU and LFU.
- **Deterministic testing** via `Clock` injection.
- **Thread safety** without deadlocks and with optional lock striping for scalability.

---

## 2. Core Entities & Class Diagram

```mermaid
classDiagram
    class Cache~K, V~ {
        <<interface>>
        +get(K key) Optional~V~
        +put(K key, V value)
        +put(K key, V value, Duration ttl)
        +remove(K key) boolean
        +purgeExpired() int
        +stats() CacheStats
    }

    class LRUCache~K, V~ {
        -int capacity
        -Clock clock
        -Map~K, Node~ map
        -Node head
        -Node tail
        +get(K key) Optional~V~
        +put(K key, V value, Duration ttl)
    }

    class LFUCache~K, V~ {
        -int capacity
        -Clock clock
        -int minFreq
        -Map~K, Node~ keyToNode
        -Map~Integer, DoublyLinkedList~ freqToList
        +get(K key) Optional~V~
        +put(K key, V value, Duration ttl)
    }

    class ThreadSafeCache~K, V~ {
        -Cache~K, V~ delegate
        -ReentrantLock lock
    }

    class StripedCache~K, V~ {
        -List~ThreadSafeCache~ shards
        +shardFor(K key) ThreadSafeCache
    }

    Cache <|.. LRUCache
    Cache <|.. LFUCache
    Cache <|.. ThreadSafeCache
    Cache <|.. StripedCache
    ThreadSafeCache o-- Cache : wraps
    StripedCache *-- ThreadSafeCache : N shards
```

---

## 3. Data Structure Mechanics & SOLID Design

### Why `LRUCache` Needs HashMap + Custom Doubly Linked List
- `HashMap<K, Node<K, V>>` gives $O(1)$ lookup by key.
- A custom doubly linked list with sentinel `head` (MRU) and `tail` (LRU) nodes gives $O(1)$ unlink and move-to-front without null boundary checks.
- Java's `LinkedHashMap` works in interviews as a quick shortcut, **but interviewers explicitly ask for a manual DLL** to verify pointer manipulation and avoid `LinkedHashMap`'s `removeEldestEntry` concurrency/TTL limitations.

### Why `LFUCache` Uses Two Maps + `minFreq`
- `keyToNode`: `Map<K, Node<K, V>>` stores each node and its current `freq`.
- `freqToList`: `Map<Integer, DoublyLinkedList<K, V>>` groups nodes with equal frequency in LRU order (head = newest at that freq, tail = oldest at that freq).
- `minFreq`: tracks the lowest non-empty frequency bucket.
- **Promotion on `get(key)` / `put` update:**
  1. Remove node from `freqToList.get(oldFreq)`.
  2. If `oldFreq == minFreq` and that list became empty, increment `minFreq` (`minFreq++`).
  3. Insert node at the head of `freqToList.get(oldFreq + 1)`.
- **Eviction on capacity full:** Evict the **tail** of `freqToList.get(minFreq)` — this naturally breaks frequency ties by **Least Recently Used**!
- **Insertion of brand-new key:** Always has `freq = 1`, so `minFreq` resets to `1`.

### SOLID Principles Applied
- **SRP:** Eviction mechanics (`LRUCache`, `LFUCache`) are cleanly separated from concurrency control (`ThreadSafeCache`, `StripedCache`) and time (`Clock`).
- **OCP / Decorator:** `ThreadSafeCache` decorates any `Cache<K, V>` implementation without modifying LRU/LFU code.
- **LSP:** Both `LRUCache` and `LFUCache` honor the exact `Cache<K, V>` contract.
- **DIP:** Callers depend on `Cache<K, V>`, not concrete cache classes.

---

## 4. Thread Safety, Concurrency & TTL Edge Cases

1. **Why `ReentrantLock` instead of `ReadWriteLock`?**
   - Even `get(key)` **mutates** the linked list (moves node to MRU in LRU, or moves node between frequency buckets in LFU)! Therefore `get` is a write operation on internal state and requires mutual exclusion, not a shared read lock.
2. **Scaling Reads/Writes with `StripedCache`:**
   - A single lock serializes all cache traffic. `StripedCache` partitions keys across `S` independent `ThreadSafeCache` shards via `(key.hashCode() & 0x7fffffff) % S` (or spread hash).
   - Trade-off: `S`x higher throughput under contention, while eviction is **per-shard** (approximate global LRU/LFU) rather than strict global order.
3. **Lazy TTL Expiration + Capacity Accounting:**
   - Before evicting on `put`, check/remove expired entries (or evict expired tail first) so expired keys don't prematurely push out live keys.
   - `stats()` aggregates hits/misses/evictions/expirations across shards in `StripedCache`.

---

## 5. Complexity Analysis & Interview Rapid-Fire Q&A

| Operation | `LRUCache` | `LFUCache` | `StripedCache` (`S` shards) |
| :--- | :--- | :--- | :--- |
| `get(key)` | $O(1)$ | $O(1)$ | $O(1)$ |
| `put(key, val)` | $O(1)$ | $O(1)$ | $O(1)$ |
| `remove(key)` | $O(1)$ | $O(1)$ | $O(1)$ |
| `purgeExpired()` | $O(N)$ | $O(N)$ | $O(N)$ |
| Space | $O(\text{capacity})$ | $O(\text{capacity})$ | $O(\text{capacity})$ |

**Q1: Why doesn't `minFreq` need a heap scan when a node is promoted?**  
*A:* Because a node's frequency only increases by `+1`. If it was the only node at `minFreq`, its new bucket is `minFreq + 1`, so `minFreq` simply becomes `minFreq + 1`.

**Q2: What if a key is removed via `remove(key)` and that empties `minFreq`?**  
*A:* In `LFUCache.remove()`, if `minFreq`'s bucket becomes empty and the cache isn't empty, we either advance `minFreq` cleanly or wait for the next insert (which sets `minFreq = 1`) — in `CacheSystem.java`, `remove` handles `minFreq` maintenance safely.

**Q3: How would you prevent LFU cache pollution from one-hit-wonder bursts?**  
*A:* Use **W-TinyLFU** (a Count-Min Sketch frequency estimator + admission window LRU + segmented main LRU) as used in Caffeine.

---

## 6. How to Compile & Run

```bash
javac -d /tmp/lld_80 lld/80_lru_lfu_cache/CacheSystem.java
java -cp /tmp/lld_80 CacheSystem
```
