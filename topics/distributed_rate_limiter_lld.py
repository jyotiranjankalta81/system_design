"""Low-Level Design (LLD) reference implementation for a Distributed Rate Limiter.

Demonstrates:
- Strategy pattern (`RateLimiter`): TokenBucketLimiter, SlidingWindowCounterLimiter, SlidingWindowLogLimiter
- Atomic StateStore abstraction (`InMemoryAtomicStateStore`) mirroring Redis Lua script semantics
- Striped locking (`num_stripes=64`) for lock-contention-free per-key thread safety
- Decorator pattern (`ResilientRateLimiter`): Circuit Breaker + FAIL_OPEN/FAIL_CLOSED + Shadow mode
- Factory pattern (`RateLimiterFactory`) + Thread-safe `RuleRegistry` (hot-reload snapshot)
- Standard HTTP `X-RateLimit-*` & `Retry-After` response header generation
"""

from __future__ import annotations

import math
import threading
import time
from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass
from enum import Enum
from typing import Callable, Deque, Dict, Optional, Tuple


# ---------------------------------------------------------------------------
# 1. Domain Models, Enums & Decision Contract
# ---------------------------------------------------------------------------

class AlgorithmType(Enum):
    TOKEN_BUCKET = "TOKEN_BUCKET"
    SLIDING_WINDOW_COUNTER = "SLIDING_WINDOW_COUNTER"
    SLIDING_WINDOW_LOG = "SLIDING_WINDOW_LOG"


class FailureMode(Enum):
    FAIL_OPEN = "FAIL_OPEN"
    FAIL_CLOSED = "FAIL_CLOSED"


@dataclass(frozen=True)
class RateLimitRule:
    rule_id: str
    algorithm: AlgorithmType
    limit: int
    window_seconds: float = 60.0
    refill_rate_per_sec: Optional[float] = None
    failure_mode: FailureMode = FailureMode.FAIL_OPEN
    shadow_mode: bool = False


@dataclass(frozen=True)
class RateLimitDecision:
    allowed: bool
    limit: int
    remaining: int
    reset_after_ms: int
    retry_after_ms: int = 0
    shadow_blocked: bool = False

    def to_headers(self, now_epoch_sec: Optional[float] = None) -> Dict[str, str]:
        now_s = time.time() if now_epoch_sec is None else now_epoch_sec
        reset_epoch = math.ceil(now_s + self.reset_after_ms / 1000.0)
        headers = {
            "X-RateLimit-Limit": str(self.limit),
            "X-RateLimit-Remaining": str(max(0, self.remaining)),
            "X-RateLimit-Reset": str(reset_epoch),
        }
        if not self.allowed and self.retry_after_ms > 0:
            headers["Retry-After"] = str(max(1, math.ceil(self.retry_after_ms / 1000.0)))
        return headers


class StateStoreUnavailableError(RuntimeError):
    """Raised when the backing distributed store (e.g., Redis) times out or fails."""


# ---------------------------------------------------------------------------
# 2. Atomic State Store Abstraction (Mirrors Redis + Lua Scripts)
# ---------------------------------------------------------------------------

class RateLimitStateStore(ABC):
    """Abstraction over distributed atomic scripts (e.g., Redis EVALSHA)."""

    @abstractmethod
    def eval_token_bucket(
        self,
        key: str,
        capacity: int,
        refill_rate_per_ms: float,
        cost: int,
        ttl_ms: int,
    ) -> RateLimitDecision:
        """Atomically refill and consume tokens for `key`."""

    @abstractmethod
    def eval_sliding_window_counter(
        self,
        key: str,
        limit: int,
        window_ms: int,
        cost: int,
    ) -> RateLimitDecision:
        """Atomically evaluate weighted prev/curr window counters for `key`."""

    @abstractmethod
    def eval_sliding_window_log(
        self,
        key: str,
        limit: int,
        window_ms: int,
        cost: int,
    ) -> RateLimitDecision:
        """Atomically prune expired timestamps and record `cost` entries for `key`."""


class _StripedLock:
    """Distributes per-key synchronization across fixed lock stripes to avoid a global bottleneck."""

    def __init__(self, stripes: int = 64) -> None:
        self._locks = [threading.Lock() for _ in range(stripes)]

    def lock_for(self, key: str) -> threading.Lock:
        return self._locks[hash(key) % len(self._locks)]


@dataclass
class _TokenBucketState:
    tokens: float
    last_refill_ms: int
    expires_at_ms: int


@dataclass
class _WindowCounterState:
    prev_window_id: int
    prev_count: int
    curr_window_id: int
    curr_count: int


class InMemoryAtomicStateStore(RateLimitStateStore):
    """Thread-safe in-memory store executing the exact same logic as Redis Lua scripts."""

    def __init__(self, clock_ms: Optional[Callable[[], int]] = None) -> None:
        self._clock_ms = clock_ms or (lambda: int(time.monotonic() * 1000))
        self._stripes = _StripedLock(stripes=64)
        self._tb_state: Dict[str, _TokenBucketState] = {}
        self._swc_state: Dict[str, _WindowCounterState] = {}
        self._swl_state: Dict[str, Deque[int]] = {}

    def eval_token_bucket(
        self,
        key: str,
        capacity: int,
        refill_rate_per_ms: float,
        cost: int,
        ttl_ms: int,
    ) -> RateLimitDecision:
        if cost > capacity:
            return RateLimitDecision(
                allowed=False,
                limit=capacity,
                remaining=0,
                reset_after_ms=math.ceil(capacity / refill_rate_per_ms) if refill_rate_per_ms > 0 else 0,
                retry_after_ms=math.ceil(cost / refill_rate_per_ms) if refill_rate_per_ms > 0 else 1000,
            )

        with self._stripes.lock_for(key):
            now_ms = self._clock_ms()
            state = self._tb_state.get(key)
            if state is None or now_ms >= state.expires_at_ms:
                tokens = float(capacity)
            else:
                elapsed = max(0, now_ms - state.last_refill_ms)
                tokens = min(float(capacity), state.tokens + elapsed * refill_rate_per_ms)

            if tokens >= cost:
                tokens -= cost
                allowed = True
                retry_after_ms = 0
            else:
                allowed = False
                deficit = cost - tokens
                retry_after_ms = math.ceil(deficit / refill_rate_per_ms) if refill_rate_per_ms > 0 else 1000

            self._tb_state[key] = _TokenBucketState(
                tokens=tokens,
                last_refill_ms=now_ms,
                expires_at_ms=now_ms + ttl_ms,
            )
            reset_after_ms = (
                math.ceil((capacity - tokens) / refill_rate_per_ms)
                if refill_rate_per_ms > 0
                else 0
            )
            return RateLimitDecision(
                allowed=allowed,
                limit=capacity,
                remaining=int(tokens),
                reset_after_ms=reset_after_ms,
                retry_after_ms=retry_after_ms,
            )

    def eval_sliding_window_counter(
        self,
        key: str,
        limit: int,
        window_ms: int,
        cost: int,
    ) -> RateLimitDecision:
        with self._stripes.lock_for(key):
            now_ms = self._clock_ms()
            curr_win_id = now_ms // window_ms
            elapsed_in_win = now_ms % window_ms
            reset_after_ms = window_ms - elapsed_in_win

            state = self._swc_state.get(key)
            if state is None:
                prev_count, curr_count = 0, 0
            elif state.curr_window_id == curr_win_id:
                prev_count, curr_count = state.prev_count, state.curr_count
            elif state.curr_window_id == curr_win_id - 1:
                prev_count, curr_count = state.curr_count, 0
            else:
                prev_count, curr_count = 0, 0

            prev_weight = (window_ms - elapsed_in_win) / window_ms
            estimated = prev_count * prev_weight + curr_count

            if estimated + cost <= limit:
                curr_count += cost
                allowed = True
                remaining = max(0, int(limit - (estimated + cost)))
                retry_after_ms = 0
            else:
                allowed = False
                remaining = max(0, int(limit - estimated))
                if prev_count > 0:
                    # Time until weighted prev_count drops enough to fit `cost`
                    needed_drop = (estimated + cost) - limit
                    ms_to_shed = math.ceil((needed_drop / prev_count) * window_ms)
                    retry_after_ms = min(reset_after_ms, max(1, ms_to_shed))
                else:
                    retry_after_ms = reset_after_ms

            self._swc_state[key] = _WindowCounterState(
                prev_window_id=curr_win_id - 1,
                prev_count=prev_count,
                curr_window_id=curr_win_id,
                curr_count=curr_count,
            )
            return RateLimitDecision(
                allowed=allowed,
                limit=limit,
                remaining=remaining,
                reset_after_ms=reset_after_ms,
                retry_after_ms=retry_after_ms,
            )

    def eval_sliding_window_log(
        self,
        key: str,
        limit: int,
        window_ms: int,
        cost: int,
    ) -> RateLimitDecision:
        with self._stripes.lock_for(key):
            now_ms = self._clock_ms()
            cutoff = now_ms - window_ms
            log = self._swl_state.setdefault(key, deque())

            while log and log[0] <= cutoff:
                log.popleft()

            if len(log) + cost <= limit:
                for _ in range(cost):
                    log.append(now_ms)
                allowed = True
                remaining = limit - len(log)
                retry_after_ms = 0
            else:
                allowed = False
                remaining = max(0, limit - len(log))
                # Oldest request that must expire to free enough slots
                evict_idx = min(len(log) - 1, (len(log) + cost) - limit - 1) if log else -1
                retry_after_ms = max(1, (log[evict_idx] + window_ms) - now_ms) if evict_idx >= 0 else window_ms

            reset_after_ms = max(0, (log[0] + window_ms) - now_ms) if log else 0
            return RateLimitDecision(
                allowed=allowed,
                limit=limit,
                remaining=remaining,
                reset_after_ms=reset_after_ms,
                retry_after_ms=retry_after_ms,
            )


# ---------------------------------------------------------------------------
# 3. Strategy Pattern: Rate Limiter Algorithms
# ---------------------------------------------------------------------------

class RateLimiter(ABC):
    @abstractmethod
    def allow(self, key: str, cost: int = 1) -> RateLimitDecision:
        """Evaluate whether `cost` units for `key` are permitted."""


class TokenBucketLimiter(RateLimiter):
    def __init__(self, store: RateLimitStateStore, rule: RateLimitRule) -> None:
        self._store = store
        self._rule = rule
        rate_per_sec = (
            rule.refill_rate_per_sec
            if rule.refill_rate_per_sec is not None
            else rule.limit / rule.window_seconds
        )
        self._refill_per_ms = rate_per_sec / 1000.0
        full_refill_ms = math.ceil(rule.limit / self._refill_per_ms) if self._refill_per_ms > 0 else 60_000
        self._ttl_ms = max(60_000, full_refill_ms * 2)

    def allow(self, key: str, cost: int = 1) -> RateLimitDecision:
        return self._store.eval_token_bucket(
            key=f"tb:{self._rule.rule_id}:{key}",
            capacity=self._rule.limit,
            refill_rate_per_ms=self._refill_per_ms,
            cost=cost,
            ttl_ms=self._ttl_ms,
        )


class SlidingWindowCounterLimiter(RateLimiter):
    def __init__(self, store: RateLimitStateStore, rule: RateLimitRule) -> None:
        self._store = store
        self._rule = rule
        self._window_ms = int(rule.window_seconds * 1000)

    def allow(self, key: str, cost: int = 1) -> RateLimitDecision:
        return self._store.eval_sliding_window_counter(
            key=f"swc:{self._rule.rule_id}:{key}",
            limit=self._rule.limit,
            window_ms=self._window_ms,
            cost=cost,
        )


class SlidingWindowLogLimiter(RateLimiter):
    def __init__(self, store: RateLimitStateStore, rule: RateLimitRule) -> None:
        self._store = store
        self._rule = rule
        self._window_ms = int(rule.window_seconds * 1000)

    def allow(self, key: str, cost: int = 1) -> RateLimitDecision:
        return self._store.eval_sliding_window_log(
            key=f"swl:{self._rule.rule_id}:{key}",
            limit=self._rule.limit,
            window_ms=self._window_ms,
            cost=cost,
        )


# ---------------------------------------------------------------------------
# 4. Decorator Pattern: Circuit Breaker + Fail-Open/Closed + Shadow Mode
# ---------------------------------------------------------------------------

class SimpleCircuitBreaker:
    """Trips OPEN after consecutive store failures to protect request tail latency."""

    def __init__(
        self,
        failure_threshold: int = 3,
        recovery_timeout_ms: int = 5000,
        clock_ms: Optional[Callable[[], int]] = None,
    ) -> None:
        self._threshold = failure_threshold
        self._recovery_timeout_ms = recovery_timeout_ms
        self._clock_ms = clock_ms or (lambda: int(time.monotonic() * 1000))
        self._lock = threading.Lock()
        self._failures = 0
        self._opened_at_ms: Optional[int] = None

    def is_open(self) -> bool:
        with self._lock:
            if self._opened_at_ms is None:
                return False
            if self._clock_ms() - self._opened_at_ms >= self._recovery_timeout_ms:
                # Half-open probe allowed
                self._opened_at_ms = None
                self._failures = 0
                return False
            return True

    def record_success(self) -> None:
        with self._lock:
            self._failures = 0
            self._opened_at_ms = None

    def record_failure(self) -> None:
        with self._lock:
            self._failures += 1
            if self._failures >= self._threshold and self._opened_at_ms is None:
                self._opened_at_ms = self._clock_ms()


class ResilientRateLimiter(RateLimiter):
    """Decorates a RateLimiter with circuit breaking, fail-open/closed policy, and shadow mode."""

    def __init__(
        self,
        delegate: RateLimiter,
        rule: RateLimitRule,
        circuit_breaker: Optional[SimpleCircuitBreaker] = None,
    ) -> None:
        self._delegate = delegate
        self._rule = rule
        self._breaker = circuit_breaker or SimpleCircuitBreaker()

    def _fallback_decision(self) -> RateLimitDecision:
        allow = self._rule.failure_mode == FailureMode.FAIL_OPEN
        return RateLimitDecision(
            allowed=allow,
            limit=self._rule.limit,
            remaining=self._rule.limit if allow else 0,
            reset_after_ms=int(self._rule.window_seconds * 1000),
            retry_after_ms=0 if allow else 1000,
        )

    def allow(self, key: str, cost: int = 1) -> RateLimitDecision:
        if self._breaker.is_open():
            return self._fallback_decision()

        try:
            decision = self._delegate.allow(key, cost)
            self._breaker.record_success()
        except StateStoreUnavailableError:
            self._breaker.record_failure()
            return self._fallback_decision()

        if self._rule.shadow_mode and not decision.allowed:
            return RateLimitDecision(
                allowed=True,
                limit=decision.limit,
                remaining=0,
                reset_after_ms=decision.reset_after_ms,
                retry_after_ms=0,
                shadow_blocked=True,
            )
        return decision


# ---------------------------------------------------------------------------
# 5. Factory & Hot-Reloadable Rule Registry
# ---------------------------------------------------------------------------

class RateLimiterFactory:
    _BUILDERS = {
        AlgorithmType.TOKEN_BUCKET: TokenBucketLimiter,
        AlgorithmType.SLIDING_WINDOW_COUNTER: SlidingWindowCounterLimiter,
        AlgorithmType.SLIDING_WINDOW_LOG: SlidingWindowLogLimiter,
    }

    def __init__(self, store: RateLimitStateStore, breaker: Optional[SimpleCircuitBreaker] = None) -> None:
        self._store = store
        self._breaker = breaker or SimpleCircuitBreaker()

    def create(self, rule: RateLimitRule) -> RateLimiter:
        builder = self._BUILDERS[rule.algorithm]
        core = builder(self._store, rule)
        return ResilientRateLimiter(core, rule, self._breaker)


class RuleRegistry:
    """Lock-free snapshot reads via atomic reference swap on rule updates."""

    def __init__(self, factory: RateLimiterFactory) -> None:
        self._factory = factory
        self._snapshot: Dict[str, RateLimiter] = {}

    def reload(self, rules: Tuple[RateLimitRule, ...]) -> None:
        self._snapshot = {r.rule_id: self._factory.create(r) for r in rules}

    def check(self, rule_id: str, client_key: str, cost: int = 1) -> RateLimitDecision:
        limiter = self._snapshot.get(rule_id)
        if limiter is None:
            raise KeyError(f"Unknown rate limit rule: {rule_id}")
        return limiter.allow(client_key, cost)


# ---------------------------------------------------------------------------
# 6. Verification Suite
# ---------------------------------------------------------------------------

class _FakeClock:
    def __init__(self, start_ms: int = 1_000_000) -> None:
        self.now_ms = start_ms

    def __call__(self) -> int:
        return self.now_ms

    def advance(self, delta_ms: int) -> None:
        self.now_ms += delta_ms


class _FailingStore(RateLimitStateStore):
    def eval_token_bucket(self, *args, **kwargs) -> RateLimitDecision:
        raise StateStoreUnavailableError("Redis timeout")

    def eval_sliding_window_counter(self, *args, **kwargs) -> RateLimitDecision:
        raise StateStoreUnavailableError("Redis timeout")

    def eval_sliding_window_log(self, *args, **kwargs) -> RateLimitDecision:
        raise StateStoreUnavailableError("Redis timeout")


def run_tests() -> None:
    # 1. Token Bucket: Burst, Rejection, Retry-After, Weighted Cost & Lazy Refill
    clock = _FakeClock(start_ms=10_000)
    store = InMemoryAtomicStateStore(clock_ms=clock)
    registry = RuleRegistry(RateLimiterFactory(store))
    registry.reload((
        RateLimitRule("api_burst", AlgorithmType.TOKEN_BUCKET, limit=5, refill_rate_per_sec=2.0),
        RateLimitRule("smooth_min", AlgorithmType.SLIDING_WINDOW_COUNTER, limit=10, window_seconds=60.0),
        RateLimitRule("strict_otp", AlgorithmType.SLIDING_WINDOW_LOG, limit=3, window_seconds=10.0),
        RateLimitRule("shadow_rule", AlgorithmType.TOKEN_BUCKET, limit=1, refill_rate_per_sec=1.0, shadow_mode=True),
    ))

    # Consume 5 tokens (3 + 2)
    d1 = registry.check("api_burst", "user:1", cost=3)
    d2 = registry.check("api_burst", "user:1", cost=2)
    assert d1.allowed and d1.remaining == 2
    assert d2.allowed and d2.remaining == 0

    # 6th token denied with Retry-After header
    d3 = registry.check("api_burst", "user:1", cost=1)
    assert not d3.allowed and d3.retry_after_ms == 500
    headers = d3.to_headers(now_epoch_sec=1700000000.0)
    assert headers["X-RateLimit-Limit"] == "5"
    assert headers["X-RateLimit-Remaining"] == "0"
    assert headers["Retry-After"] == "1"

    # Advance 1000 ms at 2 tokens/sec -> 2 tokens refilled
    clock.advance(1000)
    d4 = registry.check("api_burst", "user:1", cost=2)
    assert d4.allowed and d4.remaining == 0

    # 2. Sliding Window Counter: Smooths 2x boundary spike
    clock_swc = _FakeClock(start_ms=60_000)  # Exact start of window 1
    swc_store = InMemoryAtomicStateStore(clock_ms=clock_swc)
    swc_reg = RuleRegistry(RateLimiterFactory(swc_store))
    swc_reg.reload((
        RateLimitRule("smooth", AlgorithmType.SLIDING_WINDOW_COUNTER, limit=10, window_seconds=60.0),
    ))
    clock_swc.advance(50_000)  # 50s into window 1
    for _ in range(8):
        assert swc_reg.check("smooth", "ip:1.2.3.4").allowed
    clock_swc.advance(20_000)  # 10s into window 2 -> 5/6 weight of prev(8) = 6.67
    for _ in range(3):
        assert swc_reg.check("smooth", "ip:1.2.3.4").allowed  # 6.67 + 3 = 9.67 <= 10
    assert not swc_reg.check("smooth", "ip:1.2.3.4").allowed  # 6.67 + 4 = 10.67 > 10

    # 3. Sliding Window Log: Exact rolling expiration
    for _ in range(3):
        assert registry.check("strict_otp", "phone:999").allowed
    denied = registry.check("strict_otp", "phone:999")
    assert not denied.allowed and denied.retry_after_ms == 10_000
    clock.advance(10_001)
    assert registry.check("strict_otp", "phone:999").allowed

    # 4. Shadow Mode: Allows request while flagging `shadow_blocked=True`
    assert registry.check("shadow_rule", "u:9").allowed
    shadow_hit = registry.check("shadow_rule", "u:9")
    assert shadow_hit.allowed and shadow_hit.shadow_blocked

    # 5. Circuit Breaker + Fail-Open vs Fail-Closed
    cb_clock = _FakeClock(start_ms=0)
    breaker = SimpleCircuitBreaker(failure_threshold=2, recovery_timeout_ms=5000, clock_ms=cb_clock)
    fail_factory = RateLimiterFactory(_FailingStore(), breaker=breaker)
    open_lim = fail_factory.create(RateLimitRule("open", AlgorithmType.TOKEN_BUCKET, limit=5, failure_mode=FailureMode.FAIL_OPEN))
    closed_lim = fail_factory.create(RateLimitRule("closed", AlgorithmType.TOKEN_BUCKET, limit=5, failure_mode=FailureMode.FAIL_CLOSED))
    assert open_lim.allow("k1").allowed is True
    assert closed_lim.allow("k1").allowed is False
    assert breaker.is_open()

    # 6. High-Concurrency Atomicity: 20 threads x 20 requests on limit=50 -> exactly 50 allowed
    conc_store = InMemoryAtomicStateStore()
    conc_reg = RuleRegistry(RateLimiterFactory(conc_store))
    conc_reg.reload((
        RateLimitRule("conc", AlgorithmType.TOKEN_BUCKET, limit=50, refill_rate_per_sec=0.0),
    ))
    allowed_count = 0
    count_lock = threading.Lock()

    def worker() -> None:
        nonlocal allowed_count
        local_ok = sum(1 for _ in range(20) if conc_reg.check("conc", "shared_tenant").allowed)
        with count_lock:
            allowed_count += local_ok

    threads = [threading.Thread(target=worker) for _ in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert allowed_count == 50, f"Expected exactly 50 allowed under concurrency, got {allowed_count}"
    print("All Distributed Rate Limiter LLD tests passed (Token Bucket, Sliding Window Counter/Log, Shadow, Circuit Breaker, 400 concurrent checks).")


if __name__ == "__main__":
    run_tests()
