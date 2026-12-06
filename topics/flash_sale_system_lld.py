"""Low-Level Design (LLD) reference implementation for a High-Throughput Flash Sale
System engineered for massive traffic spikes and zero overselling.

Demonstrates:
- `ClockSource` (`SimulatedMonotonicClock`, `SystemMonotonicClock`) for deterministic `t=0`
  launch gating and claim TTL expiration
- Dynamic sale activation (`dynamic_path_token` verification blocking pre-sale sniping)
- `AdmissionController`: per-window leaky/token-bucket admission rate gate (Virtual Waiting Room)
- `ShardedStockGate`:
  - Per-user idempotency / max-1-unit enforcement (`_claimed_users` guarded set)
  - `K` sharded stock buckets eliminating single-mutex contention, with cross-shard fallback
  - Short-TTL in-memory `sold_out` circuit breaker shielding Redis/DB from post-sellout floods
- `FlashOrderWorker`: async Kafka-like claim queue draining winning claims to an isolated
  `FlashOrdersDB` with `UNIQUE(sale_id, user_id)` backstop
- `expire_unpaid()`: safely recycles expired unpaid holds back to the stock gate and resets
  the `sold_out` circuit breaker
- 50-thread thundering herd simulation verifying zero overselling, 1-per-user limit, and
  unpaid claim recycling.
"""

from __future__ import annotations

import hashlib
import hmac
import queue
import threading
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
from typing import Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Errors & Clock Abstraction
# ---------------------------------------------------------------------------

class FlashSaleError(Exception):
    """Base error for flash sale operations."""


class SaleNotStartedError(FlashSaleError):
    """Raised when attempting to claim before t=0 or with invalid dynamic token."""


class QueuedWaitError(FlashSaleError):
    """Raised when virtual waiting room sheds excess burst traffic (HTTP 429)."""


class SoldOutError(FlashSaleError):
    """Raised immediately when stock is exhausted (HTTP 410)."""


class AlreadyClaimedError(FlashSaleError):
    """Raised when a user tries to exceed per-user purchase limit (HTTP 409)."""


class ClaimNotFoundError(FlashSaleError):
    """Raised when claim_id does not exist yet or is unknown."""


class ClaimExpiredError(FlashSaleError):
    """Raised when trying to pay for an expired claim."""


class ClockSource(ABC):
    @abstractmethod
    def now_ms(self) -> int:
        """Current monotonic timestamp in milliseconds."""


class SystemMonotonicClock(ClockSource):
    def now_ms(self) -> int:
        return time.monotonic_ns() // 1_000_000


class SimulatedMonotonicClock(ClockSource):
    def __init__(self, initial_ms: int = 10_000) -> None:
        self._lock = threading.Lock()
        self._now_ms = initial_ms

    def now_ms(self) -> int:
        with self._lock:
            return self._now_ms

    def advance(self, delta_ms: int) -> int:
        if delta_ms < 0:
            raise ValueError("Clock cannot move backward")
        with self._lock:
            self._now_ms += delta_ms
            return self._now_ms


# ---------------------------------------------------------------------------
# 2. Domain Config & Models
# ---------------------------------------------------------------------------

class ClaimStatus(Enum):
    QUEUED_HYDRATION = "QUEUED_HYDRATION"
    AWAITING_PAYMENT = "AWAITING_PAYMENT"
    PAID = "PAID"
    EXPIRED = "EXPIRED"


@dataclass
class FlashSaleConfig:
    sale_id: str
    sku_id: str
    total_stock: int
    start_time_ms: int
    claim_ttl_ms: int = 600_000
    num_shards: int = 8
    secret_key: str = "super-secret-sale-key"

    def expected_dynamic_token(self) -> str:
        msg = f"{self.sale_id}:{self.start_time_ms}".encode()
        return hmac.new(self.secret_key.encode(), msg, hashlib.sha256).hexdigest()[:16]


@dataclass
class ClaimTicket:
    claim_id: str
    sale_id: str
    user_id: str
    shard_id: int
    created_at_ms: int
    expires_at_ms: int
    status: ClaimStatus = ClaimStatus.QUEUED_HYDRATION
    order_id: Optional[str] = None


# ---------------------------------------------------------------------------
# 3. Admission Controller (Virtual Waiting Room / Sliding Window Rate Gate)
# ---------------------------------------------------------------------------

class AdmissionController:
    """Caps concurrent admission rate into the stock gate to prevent overload."""

    def __init__(self, max_admissions_per_sec: int) -> None:
        self._max_per_sec = max_admissions_per_sec
        self._lock = threading.Lock()
        self._current_sec_bucket: int = -1
        self._count: int = 0

    def try_admit(self, now_ms: int) -> bool:
        sec_bucket = now_ms // 1_000
        with self._lock:
            if sec_bucket != self._current_sec_bucket:
                self._current_sec_bucket = sec_bucket
                self._count = 0
            if self._count >= self._max_per_sec:
                return False
            self._count += 1
            return True


# ---------------------------------------------------------------------------
# 4. Sharded Atomic Stock Gate (Simulating Redis Sharded Buckets + Circuit Breaker)
# ---------------------------------------------------------------------------

class ShardedStockGate:
    """Thread-safe sharded stock gate with per-user uniqueness and fast sold-out cache."""

    def __init__(self, total_stock: int, num_shards: int, sold_out_cache_ttl_ms: int = 1_000) -> None:
        if total_stock <= 0 or num_shards <= 0:
            raise ValueError("total_stock and num_shards must be positive")
        self._num_shards = num_shards
        self._sold_out_cache_ttl_ms = sold_out_cache_ttl_ms

        # Distribute stock evenly across K shards
        base, rem = divmod(total_stock, num_shards)
        self._shard_stock: List[int] = [base + (1 if i < rem else 0) for i in range(num_shards)]
        self._shard_locks: List[threading.Lock] = [threading.Lock() for _ in range(num_shards)]

        # Per-user uniqueness gate (simulates Redis SETNX sale:user:{uid})
        self._user_lock = threading.Lock()
        self._claimed_users: Set[str] = set()

        # In-process RAM sold-out circuit breaker
        self._cb_lock = threading.Lock()
        self._sold_out_until_ms: int = 0

        # Metrics to prove circuit breaker shields stock shards
        self.shard_probe_calls: int = 0
        self.circuit_breaker_blocks: int = 0

    def is_sold_out_cached(self, now_ms: int) -> bool:
        with self._cb_lock:
            if now_ms < self._sold_out_until_ms:
                self.circuit_breaker_blocks += 1
                return True
            return False

    def clear_sold_out_cache(self) -> None:
        with self._cb_lock:
            self._sold_out_until_ms = 0

    def try_claim(self, user_id: str, now_ms: int) -> int:
        """Atomically claim 1 unit for `user_id`; returns winning `shard_id`."""
        if self.is_sold_out_cached(now_ms):
            raise SoldOutError("Sold out (fast-failed at local circuit breaker)")

        # Step 1: Reserve user eligibility atomically
        with self._user_lock:
            if user_id in self._claimed_users:
                raise AlreadyClaimedError(f"User {user_id} already claimed a unit")
            self._claimed_users.add(user_id)

        # Step 2: Hash user to starting shard, probe across shards on empty bucket
        start_shard = int(hashlib.blake2b(user_id.encode(), digest_size=4).hexdigest(), 16) % self._num_shards
        for offset in range(self._num_shards):
            sid = (start_shard + offset) % self._num_shards
            with self._shard_locks[sid]:
                self.shard_probe_calls += 1
                if self._shard_stock[sid] > 0:
                    self._shard_stock[sid] -= 1
                    return sid

        # All shards empty -> rollback user reservation and arm short-TTL sold-out cache!
        with self._user_lock:
            self._claimed_users.discard(user_id)
        with self._cb_lock:
            self._sold_out_until_ms = now_ms + self._sold_out_cache_ttl_ms
        raise SoldOutError("Sold out across all shards")

    def restore_unit(self, shard_id: int, user_id: str) -> None:
        """Restore 1 unpaid expired unit back to its shard and allow user retry/new buyer."""
        with self._shard_locks[shard_id]:
            self._shard_stock[shard_id] += 1
        with self._user_lock:
            self._claimed_users.discard(user_id)
        self.clear_sold_out_cache()

    def total_remaining(self) -> int:
        total = 0
        for sid in range(self._num_shards):
            with self._shard_locks[sid]:
                total += self._shard_stock[sid]
        return total


# ---------------------------------------------------------------------------
# 5. Async Order Hydration Worker & Isolated Flash DB
# ---------------------------------------------------------------------------

class FlashOrderWorker:
    """Consumes winning claims asynchronously and enforces SQL-level uniqueness."""

    def __init__(self, clock: ClockSource, gate: ShardedStockGate) -> None:
        self._clock = clock
        self._gate = gate
        self._queue: queue.Queue[ClaimTicket] = queue.Queue()
        self._db_lock = threading.Lock()
        self._claims_db: Dict[str, ClaimTicket] = {}
        self._unique_sale_user: Set[Tuple[str, str]] = set()

    def enqueue_claim(self, ticket: ClaimTicket) -> None:
        self._queue.put(ticket)

    def drain_queue(self, max_batch: Optional[int] = None) -> int:
        """Process queued claims into isolated Flash DB (simulates Kafka worker drain)."""
        processed = 0
        while not self._queue.empty():
            if max_batch is not None and processed >= max_batch:
                break
            ticket = self._queue.get_nowait()
            with self._db_lock:
                pair = (ticket.sale_id, ticket.user_id)
                if pair in self._unique_sale_user:
                    # DB unique constraint backstop!
                    continue
                self._unique_sale_user.add(pair)
                ticket.status = ClaimStatus.AWAITING_PAYMENT
                self._claims_db[ticket.claim_id] = ticket
                processed += 1
        return processed

    def get_claim(self, claim_id: str) -> ClaimTicket:
        with self._db_lock:
            t = self._claims_db.get(claim_id)
            if t is None:
                raise ClaimNotFoundError(f"Claim {claim_id} not yet hydrated or unknown")
            return t

    def complete_payment(self, claim_id: str) -> ClaimTicket:
        with self._db_lock:
            ticket = self._claims_db.get(claim_id)
            if ticket is None:
                raise ClaimNotFoundError(f"Unknown claim: {claim_id}")
            if ticket.status == ClaimStatus.PAID:
                return ticket  # Idempotent payment completion
            if ticket.status == ClaimStatus.EXPIRED:
                raise ClaimExpiredError(f"Claim {claim_id} already expired")
            if self._clock.now_ms() >= ticket.expires_at_ms:
                # Expired right before payment -> transition and restore stock
                ticket.status = ClaimStatus.EXPIRED
                self._unique_sale_user.discard((ticket.sale_id, ticket.user_id))
                self._gate.restore_unit(ticket.shard_id, ticket.user_id)
                raise ClaimExpiredError(f"Claim {claim_id} expired before payment")

            ticket.status = ClaimStatus.PAID
            ticket.order_id = f"f_ord_{uuid.uuid4().hex[:10]}"
            return ticket

    def expire_unpaid(self) -> int:
        """Recycle expired unpaid claims back into the Redis stock gate."""
        now = self._clock.now_ms()
        recycled = 0
        with self._db_lock:
            for ticket in self._claims_db.values():
                if ticket.status == ClaimStatus.AWAITING_PAYMENT and now >= ticket.expires_at_ms:
                    ticket.status = ClaimStatus.EXPIRED
                    self._unique_sale_user.discard((ticket.sale_id, ticket.user_id))
                    self._gate.restore_unit(ticket.shard_id, ticket.user_id)
                    recycled += 1
        return recycled

    def paid_count(self) -> int:
        with self._db_lock:
            return sum(1 for t in self._claims_db.values() if t.status == ClaimStatus.PAID)


# ---------------------------------------------------------------------------
# 6. Flash Sale Gateway Service
# ---------------------------------------------------------------------------

class FlashSaleService:
    def __init__(
        self,
        config: FlashSaleConfig,
        clock: Optional[ClockSource] = None,
        max_admissions_per_sec: int = 100_000,
    ) -> None:
        self._config = config
        self._clock = clock or SystemMonotonicClock()
        self._admission = AdmissionController(max_admissions_per_sec)
        self._gate = ShardedStockGate(config.total_stock, config.num_shards)
        self._worker = FlashOrderWorker(self._clock, self._gate)
        self._idem_lock = threading.Lock()
        self._idempotency: Dict[str, ClaimTicket] = {}

    def get_metadata(self) -> Dict[str, object]:
        now = self._clock.now_ms()
        remaining = self._gate.total_remaining()
        if now < self._config.start_time_ms:
            status = "UPCOMING"
            token = None
        elif remaining <= 0:
            status = "SOLD_OUT"
            token = self._config.expected_dynamic_token()
        else:
            status = "LIVE"
            token = self._config.expected_dynamic_token()
        return {
            "sale_id": self._config.sale_id,
            "server_time_ms": now,
            "start_time_ms": self._config.start_time_ms,
            "status": status,
            "dynamic_path_token": token,
        }

    def claim(self, user_id: str, dynamic_token: str, idempotency_key: str) -> ClaimTicket:
        now = self._clock.now_ms()

        # 1. Anti-sniping start time & HMAC token validation
        if now < self._config.start_time_ms:
            raise SaleNotStartedError("Sale has not started yet")
        if not hmac.compare_digest(dynamic_token, self._config.expected_dynamic_token()):
            raise SaleNotStartedError("Invalid dynamic sale path token")

        # 2. Idempotent retry check (before rate limit or stock gate!)
        with self._idem_lock:
            if idempotency_key in self._idempotency:
                return self._idempotency[idempotency_key]

        # 3. Fast local RAM Sold-Out check (before waiting room / stock gate)
        if self._gate.is_sold_out_cached(now):
            raise SoldOutError("Sold out (cached)")

        # 4. Virtual Waiting Room rate gate
        if not self._admission.try_admit(now):
            raise QueuedWaitError("High traffic; please retry shortly in waiting room")

        # 5. Atomic Sharded Stock Gate
        shard_id = self._gate.try_claim(user_id, now)
        ticket = ClaimTicket(
            claim_id=f"clm_{uuid.uuid4().hex[:10]}",
            sale_id=self._config.sale_id,
            user_id=user_id,
            shard_id=shard_id,
            created_at_ms=now,
            expires_at_ms=now + self._config.claim_ttl_ms,
        )
        with self._idem_lock:
            self._idempotency[idempotency_key] = ticket
        self._worker.enqueue_claim(ticket)
        return ticket

    def drain_orders(self) -> int:
        return self._worker.drain_queue()

    def complete_payment(self, claim_id: str) -> ClaimTicket:
        return self._worker.complete_payment(claim_id)

    def reap_expired(self) -> int:
        return self._worker.expire_unpaid()

    @property
    def gate(self) -> ShardedStockGate:
        return self._gate

    @property
    def worker(self) -> FlashOrderWorker:
        return self._worker


# ---------------------------------------------------------------------------
# 7. Verification Suite
# ---------------------------------------------------------------------------

def run_tests() -> None:
    clock = SimulatedMonotonicClock(initial_ms=10_000)
    config = FlashSaleConfig(
        sale_id="IPHONE-DROP-2026",
        sku_id="SKU-IP17",
        total_stock=10,
        start_time_ms=20_000,
        claim_ttl_ms=5_000,
        num_shards=4,
    )
    svc = FlashSaleService(config=config, clock=clock, max_admissions_per_sec=1_000)

    # Test 1: Pre-sale sniping blocked (even if attacker guesses token)
    meta_before = svc.get_metadata()
    assert meta_before["status"] == "UPCOMING" and meta_before["dynamic_path_token"] is None
    sniped_blocked = False
    try:
        svc.claim("bot_1", config.expected_dynamic_token(), "k-snipe")
    except SaleNotStartedError:
        sniped_blocked = True
    assert sniped_blocked

    # Advance to t=0 (launch time)
    clock.advance(10_000)  # now = 20_000
    meta_live = svc.get_metadata()
    assert meta_live["status"] == "LIVE"
    token = str(meta_live["dynamic_path_token"])

    # Wrong token rejected
    bad_tok = False
    try:
        svc.claim("bot_2", "wrong-token", "k-badtok")
    except SaleNotStartedError:
        bad_tok = True
    assert bad_tok

    # Test 2: Idempotent Claim + Per-User 1-Unit Enforcement
    t1 = svc.claim("alice", token, "idem-alice-1")
    t1_dup = svc.claim("alice", token, "idem-alice-1")
    assert t1.claim_id == t1_dup.claim_id

    dup_user_blocked = False
    try:
        svc.claim("alice", token, "idem-alice-2-diff-key")
    except AlreadyClaimedError:
        dup_user_blocked = True
    assert dup_user_blocked

    # Drain and pay for Alice
    assert svc.drain_orders() == 1
    paid_t1 = svc.complete_payment(t1.claim_id)
    assert paid_t1.status == ClaimStatus.PAID and paid_t1.order_id is not None

    # Test 3: 50-Thread Thundering Herd Competing for Remaining 9 Units -> ZERO Overselling!
    remaining_before = svc.gate.total_remaining()
    assert remaining_before == 9

    winners: List[ClaimTicket] = []
    sold_outs = 0
    res_lock = threading.Lock()
    barrier = threading.Barrier(50)

    def _hunter(idx: int) -> None:
        nonlocal sold_outs
        uid = f"user_{idx}"
        barrier.wait()
        try:
            tk = svc.claim(uid, token, f"key-{idx}")
            with res_lock:
                winners.append(tk)
        except SoldOutError:
            with res_lock:
                sold_outs += 1

    threads = [threading.Thread(target=_hunter, args=(i,)) for i in range(50)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()

    assert len(winners) == 9, f"Expected exact 9 winners, got {len(winners)}"
    assert sold_outs == 41
    assert svc.gate.total_remaining() == 0

    # Extra flood requests hit local RAM circuit breaker without probing shards!
    probes_before = svc.gate.shard_probe_calls
    cb_before = svc.gate.circuit_breaker_blocks
    for j in range(10):
        try:
            svc.claim(f"late_{j}", token, f"late-k-{j}")
            assert False, "Should have failed fast with SoldOutError"
        except SoldOutError:
            pass
    assert svc.gate.shard_probe_calls == probes_before
    assert svc.gate.circuit_breaker_blocks == cb_before + 10

    # Test 4: Unpaid Claim Expiry Recycles Stock Back to Pool ("Second-Wave Drop")
    svc.drain_orders()
    # Only first 4 winners pay; 5 winners abandon!
    for w in winners[:4]:
        svc.complete_payment(w.claim_id)
    assert svc.worker.paid_count() == 5  # Alice + 4 winners

    clock.advance(5_001)  # Past 5s claim_ttl_ms!
    recycled = svc.reap_expired()
    assert recycled == 5
    assert svc.gate.total_remaining() == 5

    # New buyer can now successfully claim recycled stock (circuit breaker cleared!)
    second_wave = svc.claim("lucky_late_user", token, "late-win-1")
    svc.drain_orders()
    svc.complete_payment(second_wave.claim_id)
    assert svc.worker.paid_count() == 6
    assert svc.gate.total_remaining() == 4

    print(
        "All Flash Sale LLD tests passed "
        "(Anti-Sniping Token Gate, Idempotent Claim, 1-Per-User Limit, "
        "50-Thread Thundering Herd Zero Overselling, Sold-Out Circuit Breaker, "
        "and Unpaid Claim Expiry Stock Recycling)."
    )


if __name__ == "__main__":
    run_tests()
