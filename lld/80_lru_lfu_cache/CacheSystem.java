import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.IntFunction;

public class CacheSystem {

    // ========================== CACHE INTERFACE & STATS ==========================

    public static final class CacheStats {
        private final long hits;
        private final long misses;
        private final long evictions;
        private final long expirations;

        public CacheStats(long hits, long misses, long evictions, long expirations) {
            this.hits = hits;
            this.misses = misses;
            this.evictions = evictions;
            this.expirations = expirations;
        }

        public long getHits() {
            return hits;
        }

        public long getMisses() {
            return misses;
        }

        public long getEvictions() {
            return evictions;
        }

        public long getExpirations() {
            return expirations;
        }
    }

    public interface Cache<K, V> {
        Optional<V> get(K key);

        void put(K key, V value);

        void put(K key, V value, Duration ttl);

        boolean remove(K key);

        int purgeExpired();

        int size();

        int capacity();

        void clear();

        CacheStats stats();
    }

    // ========================== O(1) LRU CACHE ==========================

    public static final class LRUCache<K, V> implements Cache<K, V> {
        private static final class Node<K, V> {
            final K key;
            V value;
            Instant expiresAt; // null means no TTL
            Node<K, V> prev;
            Node<K, V> next;

            Node(K key, V value, Instant expiresAt) {
                this.key = key;
                this.value = value;
                this.expiresAt = expiresAt;
            }

            boolean isExpired(Instant now) {
                return expiresAt != null && !now.isBefore(expiresAt);
            }
        }

        private final int capacity;
        private final Clock clock;
        private final Map<K, Node<K, V>> map = new HashMap<>();
        private final Node<K, V> head = new Node<>(null, null, null);
        private final Node<K, V> tail = new Node<>(null, null, null);

        private long hits;
        private long misses;
        private long evictions;
        private long expirations;

        public LRUCache(int capacity) {
            this(capacity, Clock.systemUTC());
        }

        public LRUCache(int capacity, Clock clock) {
            if (capacity <= 0) {
                throw new IllegalArgumentException("Capacity must be positive");
            }
            this.capacity = capacity;
            this.clock = Objects.requireNonNull(clock);
            head.next = tail;
            tail.prev = head;
        }

        @Override
        public Optional<V> get(K key) {
            Objects.requireNonNull(key, "Key must not be null");
            Node<K, V> node = map.get(key);
            if (node == null) {
                misses++;
                return Optional.empty();
            }
            if (node.isExpired(clock.instant())) {
                unlink(node);
                map.remove(key);
                expirations++;
                misses++;
                return Optional.empty();
            }
            moveToFront(node);
            hits++;
            return Optional.of(node.value);
        }

        @Override
        public void put(K key, V value) {
            put(key, value, null);
        }

        @Override
        public void put(K key, V value, Duration ttl) {
            Objects.requireNonNull(key, "Key must not be null");
            Objects.requireNonNull(value, "Value must not be null");
            if (ttl != null && (ttl.isNegative() || ttl.isZero())) {
                throw new IllegalArgumentException("TTL must be positive");
            }
            Instant now = clock.instant();
            Instant expiresAt = (ttl == null) ? null : now.plus(ttl);

            Node<K, V> existing = map.get(key);
            if (existing != null) {
                existing.value = value;
                existing.expiresAt = expiresAt;
                moveToFront(existing);
                return;
            }

            if (map.size() >= capacity) {
                Node<K, V> lru = tail.prev;
                if (lru != head) {
                    unlink(lru);
                    map.remove(lru.key);
                    if (lru.isExpired(now)) {
                        expirations++;
                    } else {
                        evictions++;
                    }
                }
            }

            Node<K, V> created = new Node<>(key, value, expiresAt);
            map.put(key, created);
            insertAtFront(created);
        }

        @Override
        public boolean remove(K key) {
            Objects.requireNonNull(key, "Key must not be null");
            Node<K, V> node = map.remove(key);
            if (node == null) {
                return false;
            }
            unlink(node);
            return true;
        }

        @Override
        public int purgeExpired() {
            Instant now = clock.instant();
            int removed = 0;
            Iterator<Map.Entry<K, Node<K, V>>> it = map.entrySet().iterator();
            while (it.hasNext()) {
                Node<K, V> node = it.next().getValue();
                if (node.isExpired(now)) {
                    unlink(node);
                    it.remove();
                    expirations++;
                    removed++;
                }
            }
            return removed;
        }

        @Override
        public int size() {
            return map.size();
        }

        @Override
        public int capacity() {
            return capacity;
        }

        @Override
        public void clear() {
            map.clear();
            head.next = tail;
            tail.prev = head;
        }

        @Override
        public CacheStats stats() {
            return new CacheStats(hits, misses, evictions, expirations);
        }

        private void moveToFront(Node<K, V> node) {
            unlink(node);
            insertAtFront(node);
        }

        private void insertAtFront(Node<K, V> node) {
            node.next = head.next;
            node.prev = head;
            head.next.prev = node;
            head.next = node;
        }

        private void unlink(Node<K, V> node) {
            node.prev.next = node.next;
            node.next.prev = node.prev;
            node.prev = null;
            node.next = null;
        }
    }

    // ========================== O(1) LFU CACHE ==========================

    public static final class LFUCache<K, V> implements Cache<K, V> {
        private static final class Node<K, V> {
            final K key;
            V value;
            int freq;
            Instant expiresAt;
            Node<K, V> prev;
            Node<K, V> next;

            Node(K key, V value, Instant expiresAt) {
                this.key = key;
                this.value = value;
                this.freq = 1;
                this.expiresAt = expiresAt;
            }

            boolean isExpired(Instant now) {
                return expiresAt != null && !now.isBefore(expiresAt);
            }
        }

        private static final class DoublyLinkedList<K, V> {
            final Node<K, V> head = new Node<>(null, null, null);
            final Node<K, V> tail = new Node<>(null, null, null);
            int size = 0;

            DoublyLinkedList() {
                head.next = tail;
                tail.prev = head;
            }

            void addFirst(Node<K, V> node) {
                node.next = head.next;
                node.prev = head;
                head.next.prev = node;
                head.next = node;
                size++;
            }

            void remove(Node<K, V> node) {
                node.prev.next = node.next;
                node.next.prev = node.prev;
                node.prev = null;
                node.next = null;
                size--;
            }

            Node<K, V> removeLast() {
                if (size == 0) {
                    return null;
                }
                Node<K, V> last = tail.prev;
                remove(last);
                return last;
            }

            boolean isEmpty() {
                return size == 0;
            }
        }

        private final int capacity;
        private final Clock clock;
        private final Map<K, Node<K, V>> keyMap = new HashMap<>();
        private final Map<Integer, DoublyLinkedList<K, V>> freqMap = new HashMap<>();
        private int minFreq = 0;

        private long hits;
        private long misses;
        private long evictions;
        private long expirations;

        public LFUCache(int capacity) {
            this(capacity, Clock.systemUTC());
        }

        public LFUCache(int capacity, Clock clock) {
            if (capacity <= 0) {
                throw new IllegalArgumentException("Capacity must be positive");
            }
            this.capacity = capacity;
            this.clock = Objects.requireNonNull(clock);
        }

        @Override
        public Optional<V> get(K key) {
            Objects.requireNonNull(key, "Key must not be null");
            Node<K, V> node = keyMap.get(key);
            if (node == null) {
                misses++;
                return Optional.empty();
            }
            if (node.isExpired(clock.instant())) {
                removeNodeInternal(node);
                expirations++;
                misses++;
                return Optional.empty();
            }
            incrementFreq(node);
            hits++;
            return Optional.of(node.value);
        }

        @Override
        public void put(K key, V value) {
            put(key, value, null);
        }

        @Override
        public void put(K key, V value, Duration ttl) {
            Objects.requireNonNull(key, "Key must not be null");
            Objects.requireNonNull(value, "Value must not be null");
            if (ttl != null && (ttl.isNegative() || ttl.isZero())) {
                throw new IllegalArgumentException("TTL must be positive");
            }
            Instant now = clock.instant();
            Instant expiresAt = (ttl == null) ? null : now.plus(ttl);

            Node<K, V> existing = keyMap.get(key);
            if (existing != null) {
                existing.value = value;
                existing.expiresAt = expiresAt;
                incrementFreq(existing);
                return;
            }

            if (keyMap.size() >= capacity) {
                DoublyLinkedList<K, V> minList = freqMap.get(minFreq);
                if (minList != null) {
                    Node<K, V> victim = minList.removeLast();
                    if (victim != null) {
                        keyMap.remove(victim.key);
                        if (minList.isEmpty()) {
                            freqMap.remove(minFreq);
                        }
                        if (victim.isExpired(now)) {
                            expirations++;
                        } else {
                            evictions++;
                        }
                    }
                }
            }

            Node<K, V> created = new Node<>(key, value, expiresAt);
            keyMap.put(key, created);
            freqMap.computeIfAbsent(1, k -> new DoublyLinkedList<>()).addFirst(created);
            minFreq = 1;
        }

        @Override
        public boolean remove(K key) {
            Objects.requireNonNull(key, "Key must not be null");
            Node<K, V> node = keyMap.get(key);
            if (node == null) {
                return false;
            }
            removeNodeInternal(node);
            return true;
        }

        @Override
        public int purgeExpired() {
            Instant now = clock.instant();
            List<Node<K, V>> toRemove = new ArrayList<>();
            for (Node<K, V> node : keyMap.values()) {
                if (node.isExpired(now)) {
                    toRemove.add(node);
                }
            }
            for (Node<K, V> node : toRemove) {
                removeNodeInternal(node);
                expirations++;
            }
            return toRemove.size();
        }

        @Override
        public int size() {
            return keyMap.size();
        }

        @Override
        public int capacity() {
            return capacity;
        }

        @Override
        public void clear() {
            keyMap.clear();
            freqMap.clear();
            minFreq = 0;
        }

        @Override
        public CacheStats stats() {
            return new CacheStats(hits, misses, evictions, expirations);
        }

        private void incrementFreq(Node<K, V> node) {
            int oldFreq = node.freq;
            DoublyLinkedList<K, V> oldList = freqMap.get(oldFreq);
            oldList.remove(node);
            if (oldList.isEmpty()) {
                freqMap.remove(oldFreq);
                if (minFreq == oldFreq) {
                    minFreq = oldFreq + 1;
                }
            }
            node.freq = oldFreq + 1;
            freqMap.computeIfAbsent(node.freq, k -> new DoublyLinkedList<>()).addFirst(node);
        }

        private void removeNodeInternal(Node<K, V> node) {
            keyMap.remove(node.key);
            DoublyLinkedList<K, V> list = freqMap.get(node.freq);
            if (list != null) {
                list.remove(node);
                if (list.isEmpty()) {
                    freqMap.remove(node.freq);
                    if (minFreq == node.freq) {
                        minFreq = recomputeMinFreq();
                    }
                }
            }
        }

        private int recomputeMinFreq() {
            int min = Integer.MAX_VALUE;
            for (Integer f : freqMap.keySet()) {
                if (f < min) {
                    min = f;
                }
            }
            return min == Integer.MAX_VALUE ? 0 : min;
        }
    }

    // ========================== THREAD-SAFE WRAPPERS ==========================

    /** Exact global thread-safe cache using a ReentrantLock (necessary because get() mutates DLLs). */
    public static final class ThreadSafeCache<K, V> implements Cache<K, V> {
        private final Cache<K, V> delegate;
        private final ReentrantLock lock = new ReentrantLock();

        public ThreadSafeCache(Cache<K, V> delegate) {
            this.delegate = Objects.requireNonNull(delegate);
        }

        @Override
        public Optional<V> get(K key) {
            lock.lock();
            try {
                return delegate.get(key);
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void put(K key, V value) {
            lock.lock();
            try {
                delegate.put(key, value);
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void put(K key, V value, Duration ttl) {
            lock.lock();
            try {
                delegate.put(key, value, ttl);
            } finally {
                lock.unlock();
            }
        }

        @Override
        public boolean remove(K key) {
            lock.lock();
            try {
                return delegate.remove(key);
            } finally {
                lock.unlock();
            }
        }

        @Override
        public int purgeExpired() {
            lock.lock();
            try {
                return delegate.purgeExpired();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public int size() {
            lock.lock();
            try {
                return delegate.size();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public int capacity() {
            return delegate.capacity();
        }

        @Override
        public void clear() {
            lock.lock();
            try {
                delegate.clear();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public CacheStats stats() {
            lock.lock();
            try {
                return delegate.stats();
            } finally {
                lock.unlock();
            }
        }
    }

    /** High-concurrency sharded cache using striped per-shard ReentrantLocks. */
    public static final class StripedCache<K, V> implements Cache<K, V> {
        private final List<ThreadSafeCache<K, V>> shards;
        private final int totalCapacity;

        public StripedCache(int totalCapacity, int numShards, IntFunction<Cache<K, V>> shardFactory) {
            if (totalCapacity <= 0 || numShards <= 0) {
                throw new IllegalArgumentException("Capacity and shards must be positive");
            }
            int effectiveShards = Math.min(numShards, totalCapacity);
            this.totalCapacity = totalCapacity;
            this.shards = new ArrayList<>(effectiveShards);
            int baseCap = totalCapacity / effectiveShards;
            int remainder = totalCapacity % effectiveShards;
            for (int i = 0; i < effectiveShards; i++) {
                int shardCap = baseCap + (i < remainder ? 1 : 0);
                this.shards.add(new ThreadSafeCache<>(shardFactory.apply(shardCap)));
            }
        }

        private ThreadSafeCache<K, V> shardFor(K key) {
            Objects.requireNonNull(key, "Key must not be null");
            int h = key.hashCode();
            int spread = h ^ (h >>> 16);
            int idx = Math.floorMod(spread, shards.size());
            return shards.get(idx);
        }

        @Override
        public Optional<V> get(K key) {
            return shardFor(key).get(key);
        }

        @Override
        public void put(K key, V value) {
            shardFor(key).put(key, value);
        }

        @Override
        public void put(K key, V value, Duration ttl) {
            shardFor(key).put(key, value, ttl);
        }

        @Override
        public boolean remove(K key) {
            return shardFor(key).remove(key);
        }

        @Override
        public int purgeExpired() {
            int total = 0;
            for (ThreadSafeCache<K, V> shard : shards) {
                total += shard.purgeExpired();
            }
            return total;
        }

        @Override
        public int size() {
            int total = 0;
            for (ThreadSafeCache<K, V> shard : shards) {
                total += shard.size();
            }
            return total;
        }

        @Override
        public int capacity() {
            return totalCapacity;
        }

        @Override
        public void clear() {
            for (ThreadSafeCache<K, V> shard : shards) {
                shard.clear();
            }
        }

        @Override
        public CacheStats stats() {
            long hits = 0;
            long misses = 0;
            long evictions = 0;
            long expirations = 0;
            for (ThreadSafeCache<K, V> shard : shards) {
                CacheStats s = shard.stats();
                hits += s.getHits();
                misses += s.getMisses();
                evictions += s.getEvictions();
                expirations += s.getExpirations();
            }
            return new CacheStats(hits, misses, evictions, expirations);
        }
    }

    // ========================== SELF-TEST HARNESS ==========================

    private static final class MutableClock extends Clock {
        private Instant current;

        MutableClock(Instant start) {
            this.current = start;
        }

        void advance(Duration d) {
            this.current = this.current.plus(d);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return current;
        }
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("FAIL: " + message);
        }
    }

    public static void main(String[] args) throws Exception {
        MutableClock clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));

        // 1. O(1) LRUCache tests
        Cache<String, Integer> lru = new LRUCache<>(2, clock);
        lru.put("A", 1);
        lru.put("B", 2);
        check(lru.get("A").orElse(-1) == 1, "LRU get(A) returns 1 and promotes A to MRU");
        lru.put("C", 3); // Evicts B (LRU)
        check(lru.get("B").isEmpty(), "B should be evicted");
        check(lru.get("A").orElse(-1) == 1, "A should still exist");
        check(lru.get("C").orElse(-1) == 3, "C should exist");
        check(lru.stats().getEvictions() == 1, "LRU eviction count should be 1");

        // Update existing key in-place does not evict
        lru.put("A", 10);
        check(lru.size() == 2 && lru.get("A").orElse(-1) == 10, "Updating A keeps size 2");

        // 2. O(1) LFUCache tests (frequency + LRU tie-break)
        Cache<String, Integer> lfu = new LFUCache<>(2, clock);
        lfu.put("X", 100); // freq(X)=1
        lfu.put("Y", 200); // freq(Y)=1
        lfu.get("X");      // freq(X)=2
        lfu.put("Z", 300); // Evicts Y (freq=1), keeps X (freq=2)
        check(lfu.get("Y").isEmpty(), "Y (freq=1) should be evicted");
        check(lfu.get("X").orElse(-1) == 100, "X (freq=2) should remain"); // freq(X)=3

        // Tie-break at same frequency: freq(Z)=1, put("W") -> Z evicted, now Z/W test
        lfu.get("Z"); // freq(Z)=2
        lfu.get("Z"); // freq(Z)=3 -> now X=3 (older), Z=3 (newer)
        lfu.put("W", 400); // Equal minFreq=3 -> LRU in bucket 3 is X, so X is evicted!
        check(lfu.get("X").isEmpty(), "Tie-break in LFU should evict LRU item X within minFreq bucket");
        check(lfu.get("Z").orElse(-1) == 300 && lfu.get("W").orElse(-1) == 400, "Z and W must remain");

        // 3. TTL Expiration tests with MutableClock
        Cache<String, String> ttlCache = new LRUCache<>(3, clock);
        ttlCache.put("short", "v1", Duration.ofSeconds(10));
        ttlCache.put("long", "v2", Duration.ofSeconds(60));
        clock.advance(Duration.ofSeconds(5));
        check(ttlCache.get("short").orElse("").equals("v1"), "short still valid at t=5s");
        clock.advance(Duration.ofSeconds(5)); // t=10s -> short expired
        check(ttlCache.get("short").isEmpty(), "short must expire at t=10s");
        check(ttlCache.stats().getExpirations() == 1, "Expiration counter should increment");
        check(ttlCache.get("long").orElse("").equals("v2"), "long still valid at t=10s");
        clock.advance(Duration.ofSeconds(55)); // t=65s -> long expired
        int purged = ttlCache.purgeExpired();
        check(purged == 1 && ttlCache.size() == 0, "purgeExpired should remove expired long key");

        // 4. Multi-threaded concurrency stress tests (ThreadSafeCache & StripedCache)
        Cache<Integer, String> globalLru = new ThreadSafeCache<>(new LRUCache<>(100, clock));
        Cache<Integer, String> stripedLfu = new StripedCache<>(128, 16, cap -> new LFUCache<>(cap, clock));

        for (Cache<Integer, String> target : List.of(globalLru, stripedLfu)) {
            int threads = 16;
            int opsPerThread = 500;
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            CountDownLatch start = new CountDownLatch(1);
            AtomicLong completed = new AtomicLong(0);

            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int tid = t;
                futures.add(pool.submit((Callable<Void>) () -> {
                    start.await();
                    for (int i = 0; i < opsPerThread; i++) {
                        int key = (tid * 31 + i * 7) % 250;
                        target.put(key, "val-" + key, Duration.ofMinutes(5));
                        target.get(key);
                        if (i % 10 == 0) {
                            target.remove((key + 1) % 250);
                        }
                        completed.incrementAndGet();
                    }
                    return null;
                }));
            }

            start.countDown();
            for (Future<?> f : futures) {
                f.get(10, TimeUnit.SECONDS);
            }
            pool.shutdown();

            check(completed.get() == (long) threads * opsPerThread, "All 8000 concurrent ops must finish");
            check(target.size() <= target.capacity(),
                    "Cache size " + target.size() + " must never exceed capacity " + target.capacity());
            CacheStats st = target.stats();
            check(st.getHits() + st.getMisses() == completed.get(),
                    "Hits + misses must equal exact get() count");
        }

        System.out.println("CacheSystem: ALL TESTS PASSED (ThreadSafe LRU & Striped LFU verified)");
    }
}
