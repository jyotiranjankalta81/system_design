"""Low-Level Design (LLD) reference implementation for a URL Shortener.

Demonstrates:
- Strategy pattern for ID generation (RangeBasedIdGenerator)
- Bijective Feistel obfuscation + Base62 encoding (zero collisions, non-predictable)
- Decorator pattern for Cache-Aside (CachedUrlRepository with LRU + singleflight)
- Bloom filter guard against cache penetration (404 storms)
- Token Bucket rate limiter for write protection
"""

from __future__ import annotations

import threading
import time
from abc import ABC, abstractmethod
from collections import OrderedDict
from dataclasses import dataclass
from typing import Dict, Optional


# ---------------------------------------------------------------------------
# 1. Domain Models & Exceptions
# ---------------------------------------------------------------------------

class AliasAlreadyExistsError(Exception):
    pass


class UrlNotFoundError(Exception):
    pass


class UrlExpiredError(Exception):
    pass


class RateLimitExceededError(Exception):
    pass


@dataclass(frozen=True)
class UrlMapping:
    short_code: str
    long_url: str
    created_at: float
    expires_at: Optional[float] = None

    def is_expired(self, now: Optional[float] = None) -> bool:
        if self.expires_at is None:
            return False
        return (now if now is not None else time.time()) >= self.expires_at


# ---------------------------------------------------------------------------
# 2. Hashing / Encoding & Bijective Obfuscation
# ---------------------------------------------------------------------------

class Base62Encoder:
    ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
    BASE = 62

    @classmethod
    def encode(cls, num: int, min_len: int = 7) -> str:
        if num < 0:
            raise ValueError("ID must be non-negative")
        chars = []
        while num > 0:
            num, rem = divmod(num, cls.BASE)
            chars.append(cls.ALPHABET[rem])
        while len(chars) < min_len:
            chars.append(cls.ALPHABET[0])
        return "".join(reversed(chars))

    @classmethod
    def decode(cls, code: str) -> int:
        num = 0
        for ch in code:
            num = num * cls.BASE + cls.ALPHABET.index(ch)
        return num


class FeistelObfuscator:
    """40-bit 4-round balanced Feistel cipher (bijective 1-to-1 permutation).

    Maps sequential IDs in [0, 2^40 - 1] (~1.099 trillion < 62^7 = 3.52T)
    to pseudo-random integers in the exact same range with zero collisions.
    """

    HALF_BITS = 20
    HALF_MASK = (1 << HALF_BITS) - 1

    def __init__(self, secret_key: int = 0x9E3779B97F) -> None:
        self._key = secret_key

    def _round_fn(self, right: int, round_idx: int) -> int:
        x = (right ^ ((self._key >> (round_idx * 4)) & self.HALF_MASK)) & self.HALF_MASK
        x = ((x * 0x45D9F) ^ (x >> 7)) & self.HALF_MASK
        return x

    def permute(self, val: int) -> int:
        if not (0 <= val < (1 << (2 * self.HALF_BITS))):
            raise ValueError("Value outside 40-bit Feistel domain")
        left = (val >> self.HALF_BITS) & self.HALF_MASK
        right = val & self.HALF_MASK
        for r in range(4):
            left, right = right, left ^ self._round_fn(right, r)
        return (left << self.HALF_BITS) | right


# ---------------------------------------------------------------------------
# 3. ID Generation (Strategy Pattern + Thread-Safe Range Allocator)
# ---------------------------------------------------------------------------

class IdGenerator(ABC):
    @abstractmethod
    def next_id(self) -> int:
        """Return a globally unique integer ID."""


class InMemoryRangeCoordinator:
    """Simulates ZooKeeper / etcd handing out disjoint numeric ranges."""

    def __init__(self, block_size: int = 1000) -> None:
        self._block_size = block_size
        self._next_start = 1
        self._lock = threading.Lock()

    def allocate_range(self) -> tuple[int, int]:
        with self._lock:
            start = self._next_start
            end = start + self._block_size - 1
            self._next_start = end + 1
            return start, end


class RangeBasedIdGenerator(IdGenerator):
    def __init__(self, coordinator: InMemoryRangeCoordinator) -> None:
        self._coordinator = coordinator
        self._lock = threading.Lock()
        self._current = 0
        self._max = -1

    def next_id(self) -> int:
        with self._lock:
            if self._current > self._max:
                self._current, self._max = self._coordinator.allocate_range()
            allocated = self._current
            self._current += 1
            return allocated


# ---------------------------------------------------------------------------
# 4. Caching, Bloom Filter & Repository (Decorator Pattern)
# ---------------------------------------------------------------------------

class SimpleBloomFilter:
    """Lightweight Bloom filter to block 404 cache-penetration storms."""

    def __init__(self, bit_size: int = 1 << 16) -> None:
        self._size = bit_size
        self._bits = bytearray(bit_size // 8)
        self._lock = threading.Lock()

    def _hashes(self, item: str) -> tuple[int, int, int]:
        h1 = hash(("k1", item)) % self._size
        h2 = hash(("k2", item)) % self._size
        h3 = hash(("k3", item)) % self._size
        return h1, h2, h3

    def add(self, item: str) -> None:
        with self._lock:
            for idx in self._hashes(item):
                self._bits[idx >> 3] |= 1 << (idx & 7)

    def might_contain(self, item: str) -> bool:
        for idx in self._hashes(item):
            if not (self._bits[idx >> 3] & (1 << (idx & 7))):
                return False
        return True


class LRUCache:
    def __init__(self, capacity: int = 10_000) -> None:
        self._capacity = capacity
        self._store: OrderedDict[str, Optional[UrlMapping]] = OrderedDict()
        self._lock = threading.Lock()

    def get(self, key: str) -> tuple[bool, Optional[UrlMapping]]:
        with self._lock:
            if key not in self._store:
                return False, None
            self._store.move_to_end(key)
            return True, self._store[key]

    def put(self, key: str, value: Optional[UrlMapping]) -> None:
        with self._lock:
            self._store[key] = value
            self._store.move_to_end(key)
            if len(self._store) > self._capacity:
                self._store.popitem(last=False)


class UrlRepository(ABC):
    @abstractmethod
    def save(self, mapping: UrlMapping) -> None:
        """Persist mapping atomically; raise AliasAlreadyExistsError on conflict."""

    @abstractmethod
    def find_by_short_code(self, short_code: str) -> Optional[UrlMapping]:
        """Return UrlMapping if present, else None."""


class InMemoryDbUrlRepository(UrlRepository):
    def __init__(self) -> None:
        self._rows: Dict[str, UrlMapping] = {}
        self._lock = threading.Lock()

    def save(self, mapping: UrlMapping) -> None:
        with self._lock:
            if mapping.short_code in self._rows:
                raise AliasAlreadyExistsError(f"Alias '{mapping.short_code}' already exists")
            self._rows[mapping.short_code] = mapping

    def find_by_short_code(self, short_code: str) -> Optional[UrlMapping]:
        return self._rows.get(short_code)


class CachedUrlRepository(UrlRepository):
    """Cache-Aside Decorator with negative caching + per-key singleflight."""

    def __init__(self, delegate: UrlRepository, cache: LRUCache) -> None:
        self._delegate = delegate
        self._cache = cache
        self._inflight_locks: Dict[str, threading.Lock] = {}
        self._registry_lock = threading.Lock()

    def _get_key_lock(self, key: str) -> threading.Lock:
        with self._registry_lock:
            if key not in self._inflight_locks:
                self._inflight_locks[key] = threading.Lock()
            return self._inflight_locks[key]

    def save(self, mapping: UrlMapping) -> None:
        self._delegate.save(mapping)
        self._cache.put(mapping.short_code, mapping)

    def find_by_short_code(self, short_code: str) -> Optional[UrlMapping]:
        hit, val = self._cache.get(short_code)
        if hit:
            return val

        # Singleflight: only one thread hits DB per missing key
        key_lock = self._get_key_lock(short_code)
        with key_lock:
            hit, val = self._cache.get(short_code)
            if hit:
                return val
            val = self._delegate.find_by_short_code(short_code)
            self._cache.put(short_code, val)  # Negative-caches None on miss too
            return val


# ---------------------------------------------------------------------------
# 5. Rate Limiter (Token Bucket) & Service Layer
# ---------------------------------------------------------------------------

class TokenBucketRateLimiter:
    def __init__(self, capacity: int, refill_per_sec: float) -> None:
        self._capacity = capacity
        self._refill_per_sec = refill_per_sec
        self._buckets: Dict[str, tuple[float, float]] = {}
        self._lock = threading.Lock()

    def allow(self, client_key: str) -> bool:
        now = time.monotonic()
        with self._lock:
            tokens, last = self._buckets.get(client_key, (float(self._capacity), now))
            tokens = min(self._capacity, tokens + (now - last) * self._refill_per_sec)
            if tokens < 1.0:
                self._buckets[client_key] = (tokens, now)
                return False
            self._buckets[client_key] = (tokens - 1.0, now)
            return True


class UrlShortenerService:
    def __init__(
        self,
        id_generator: IdGenerator,
        repository: UrlRepository,
        bloom_filter: SimpleBloomFilter,
        rate_limiter: TokenBucketRateLimiter,
        obfuscator: Optional[FeistelObfuscator] = None,
    ) -> None:
        self._id_gen = id_generator
        self._repo = repository
        self._bloom = bloom_filter
        self._limiter = rate_limiter
        self._obfuscator = obfuscator or FeistelObfuscator()

    def shorten(
        self,
        long_url: str,
        client_id: str = "anon",
        custom_alias: Optional[str] = None,
        ttl_seconds: Optional[float] = None,
    ) -> str:
        if not self._limiter.allow(client_id):
            raise RateLimitExceededError("Too many shorten requests")
        if not (long_url.startswith("http://") or long_url.startswith("https://")):
            raise ValueError("URL must start with http:// or https://")

        now = time.time()
        expires_at = now + ttl_seconds if ttl_seconds is not None else None

        if custom_alias:
            short_code = custom_alias
        else:
            raw_id = self._id_gen.next_id()
            obfuscated = self._obfuscator.permute(raw_id)
            short_code = Base62Encoder.encode(obfuscated, min_len=7)

        mapping = UrlMapping(
            short_code=short_code,
            long_url=long_url,
            created_at=now,
            expires_at=expires_at,
        )
        self._repo.save(mapping)
        self._bloom.add(short_code)
        return short_code

    def resolve(self, short_code: str) -> str:
        if not self._bloom.might_contain(short_code):
            raise UrlNotFoundError(f"Short code '{short_code}' does not exist")

        mapping = self._repo.find_by_short_code(short_code)
        if mapping is None:
            raise UrlNotFoundError(f"Short code '{short_code}' does not exist")
        if mapping.is_expired():
            raise UrlExpiredError(f"Short code '{short_code}' has expired")
        return mapping.long_url


# ---------------------------------------------------------------------------
# 6. Verification Suite
# ---------------------------------------------------------------------------

def run_tests() -> None:
    coordinator = InMemoryRangeCoordinator(block_size=50)
    id_gen = RangeBasedIdGenerator(coordinator)
    db_repo = InMemoryDbUrlRepository()
    cache = LRUCache(capacity=100)
    cached_repo = CachedUrlRepository(db_repo, cache)
    bloom = SimpleBloomFilter()
    limiter = TokenBucketRateLimiter(capacity=200, refill_per_sec=100.0)

    service = UrlShortenerService(id_gen, cached_repo, bloom, limiter)

    # 1. Basic shorten & resolve + non-predictable 7-char codes
    c1 = service.shorten("https://example.com/very/long/path/1", client_id="u1")
    c2 = service.shorten("https://example.com/very/long/path/2", client_id="u1")
    assert len(c1) == 7 and len(c2) == 7 and c1 != c2
    assert service.resolve(c1) == "https://example.com/very/long/path/1"
    assert service.resolve(c2) == "https://example.com/very/long/path/2"

    # 2. Custom alias & collision handling
    alias = service.shorten("https://mybrand.io", client_id="u1", custom_alias="launch26")
    assert alias == "launch26"
    assert service.resolve("launch26") == "https://mybrand.io"
    try:
        service.shorten("https://other.io", client_id="u1", custom_alias="launch26")
        assert False, "Expected AliasAlreadyExistsError"
    except AliasAlreadyExistsError:
        pass

    # 3. Expiration (TTL)
    exp_code = service.shorten("https://temp.io", client_id="u1", ttl_seconds=0.05)
    time.sleep(0.06)
    try:
        service.resolve(exp_code)
        assert False, "Expected UrlExpiredError"
    except UrlExpiredError:
        pass

    # 4. Bloom filter blocks non-existent codes
    try:
        service.resolve("doesNotExist")
        assert False, "Expected UrlNotFoundError"
    except UrlNotFoundError:
        pass

    # 5. Concurrent uniqueness across threads & range boundaries (block_size=50)
    generated = []
    lock = threading.Lock()

    def worker(idx: int) -> None:
        code = service.shorten(f"https://concurrent.test/{idx}", client_id=f"worker-{idx}")
        with lock:
            generated.append(code)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(120)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(generated) == 120
    assert len(set(generated)) == 120, "Duplicate short code generated under concurrency!"
    print("All LLD verification checks passed (120 concurrent writes across 3 ID blocks).")


if __name__ == "__main__":
    run_tests()
