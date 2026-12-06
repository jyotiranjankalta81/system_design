"""Low-Level Design (LLD) reference implementation for a High-Concurrency Inventory
Management System with TTL Reservations, Deadlock-Free Multi-SKU Locking, Hot-SKU
Bucket Splitting, Multi-Warehouse Allocation, and Double-Entry Ledger Reconciliation.

Demonstrates:
- `ClockSource` (`SystemMonotonicClock`, `SimulatedMonotonicClock`) for deterministic TTL expiry tests
- `StockBucket` sharding per `(sku_id, warehouse_id)` to scale hot SKUs beyond single-row lock limits
- `WarehouseAllocationStrategy` (`ProximityFirstAllocator`): prefers single-warehouse fulfillment
  in preferred warehouse, falls back across buckets/warehouses
- Deadlock-free multi-SKU atomic reservations via canonical lock ordering `(sku_id, warehouse_id, bucket_id)`
- Strict Reservation State Machine (`RESERVED -> CONFIRMED | RELEASED | EXPIRED`) with
  idempotent retries and `ReservationExpiredError` on late confirmation
- Immutable double-entry `LedgerEntry` audit log with `verify_ledger_consistency()` invariant check
- High-concurrency multi-threaded stress tests (opposite-order multi-SKU locking + zero overselling).
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
import uuid
from abc import ABC, abstractmethod
from contextlib import ExitStack
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Tuple


# ---------------------------------------------------------------------------
# 1. Errors & Clock Abstraction
# ---------------------------------------------------------------------------

class InventoryError(Exception):
    """Base exception for inventory operations."""


class InsufficientStockError(InventoryError):
    """Raised when requested quantity cannot be allocated across buckets/warehouses."""


class ReservationNotFoundError(InventoryError):
    """Raised when referencing an unknown reservation_id."""


class ReservationExpiredError(InventoryError):
    """Raised when attempting to confirm an expired or released reservation."""


class IdempotencyConflictError(InventoryError):
    """Raised when a reservation_id is reused with different line items."""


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
# 2. Domain Models
# ---------------------------------------------------------------------------

class ReservationStatus(Enum):
    RESERVED = "RESERVED"
    CONFIRMED = "CONFIRMED"
    RELEASED = "RELEASED"
    EXPIRED = "EXPIRED"


@dataclass
class StockBucket:
    """Fine-grained inventory shard unit for (sku_id, warehouse_id, bucket_id)."""

    sku_id: str
    warehouse_id: str
    bucket_id: int
    available: int = 0
    reserved: int = 0
    version: int = 1
    lock: threading.RLock = field(default_factory=threading.RLock, repr=False, compare=False)

    @property
    def sort_key(self) -> Tuple[str, str, int]:
        return (self.sku_id, self.warehouse_id, self.bucket_id)


@dataclass
class AllocatedSlice:
    sku_id: str
    warehouse_id: str
    bucket_id: int
    qty: int


@dataclass
class Reservation:
    reservation_id: str
    request_hash: str
    status: ReservationStatus
    expires_at_ms: int
    created_at_ms: int
    slices: List[AllocatedSlice] = field(default_factory=list)


@dataclass(frozen=True)
class LedgerEntry:
    ledger_id: str
    sku_id: str
    warehouse_id: str
    bucket_id: int
    reference_id: str
    event_type: str
    delta_available: int
    delta_reserved: int
    timestamp_ms: int


# ---------------------------------------------------------------------------
# 3. Warehouse & Bucket Allocation Strategy
# ---------------------------------------------------------------------------

class AllocationStrategy(ABC):
    @abstractmethod
    def plan_allocation(
        self,
        sku_id: str,
        requested_qty: int,
        buckets: List[StockBucket],
        preferred_warehouse: Optional[str],
        routing_seed: str,
    ) -> List[Tuple[StockBucket, int]]:
        """Select (bucket, qty_to_take) pairs summing to requested_qty."""


class ProximityAndSpreadAllocator(AllocationStrategy):
    """Prefers single-warehouse fulfillment in preferred_warehouse, spreads load
    across hot-SKU buckets via deterministic hash + fallback probing."""

    def plan_allocation(
        self,
        sku_id: str,
        requested_qty: int,
        buckets: List[StockBucket],
        preferred_warehouse: Optional[str],
        routing_seed: str,
    ) -> List[Tuple[StockBucket, int]]:
        if requested_qty <= 0:
            raise ValueError("Requested quantity must be positive")

        # Group buckets by warehouse
        by_wh: Dict[str, List[StockBucket]] = {}
        for b in buckets:
            by_wh.setdefault(b.warehouse_id, []).append(b)

        wh_order = sorted(by_wh.keys())
        if preferred_warehouse and preferred_warehouse in by_wh:
            wh_order.remove(preferred_warehouse)
            wh_order.insert(0, preferred_warehouse)

        # First pass: try fulfilling completely from a single warehouse (saves shipping!)
        for wh in wh_order:
            wh_buckets = sorted(by_wh[wh], key=lambda b: b.bucket_id)
            total_wh_avail = sum(b.available for b in wh_buckets)
            if total_wh_avail >= requested_qty:
                return self._take_from_buckets(wh_buckets, requested_qty, routing_seed)

        # Second pass: split across warehouses if no single warehouse has enough
        total_global = sum(b.available for b in buckets)
        if total_global < requested_qty:
            raise InsufficientStockError(
                f"Insufficient stock for {sku_id}: requested {requested_qty}, available {total_global}"
            )

        remaining = requested_qty
        plan: List[Tuple[StockBucket, int]] = []
        for wh in wh_order:
            if remaining == 0:
                break
            wh_buckets = sorted(by_wh[wh], key=lambda b: b.bucket_id)
            wh_avail = sum(b.available for b in wh_buckets)
            if wh_avail <= 0:
                continue
            take_here = min(remaining, wh_avail)
            plan.extend(self._take_from_buckets(wh_buckets, take_here, routing_seed))
            remaining -= take_here
        return plan

    @staticmethod
    def _take_from_buckets(
        wh_buckets: List[StockBucket],
        qty: int,
        routing_seed: str,
    ) -> List[Tuple[StockBucket, int]]:
        n = len(wh_buckets)
        start_idx = int(hashlib.blake2b(routing_seed.encode(), digest_size=4).hexdigest(), 16) % n
        remaining = qty
        chosen: List[Tuple[StockBucket, int]] = []
        for offset in range(n):
            b = wh_buckets[(start_idx + offset) % n]
            if b.available <= 0:
                continue
            take = min(remaining, b.available)
            chosen.append((b, take))
            remaining -= take
            if remaining == 0:
                break
        if remaining > 0:
            raise InsufficientStockError("Concurrent bucket depletion during allocation")
        return chosen


# ---------------------------------------------------------------------------
# 4. Inventory Service Core
# ---------------------------------------------------------------------------

class InventoryService:
    def __init__(
        self,
        clock: Optional[ClockSource] = None,
        allocator: Optional[AllocationStrategy] = None,
    ) -> None:
        self._clock = clock or SystemMonotonicClock()
        self._allocator = allocator or ProximityAndSpreadAllocator()
        self._meta_lock = threading.RLock()
        self._buckets_by_sku: Dict[str, List[StockBucket]] = {}
        self._bucket_lookup: Dict[Tuple[str, str, int], StockBucket] = {}
        self._reservations: Dict[str, Reservation] = {}
        self._ledger: List[LedgerEntry] = []

    def _append_ledger(
        self,
        bucket: StockBucket,
        reference_id: str,
        event_type: str,
        delta_available: int,
        delta_reserved: int,
    ) -> None:
        self._ledger.append(
            LedgerEntry(
                ledger_id=uuid.uuid4().hex[:12],
                sku_id=bucket.sku_id,
                warehouse_id=bucket.warehouse_id,
                bucket_id=bucket.bucket_id,
                reference_id=reference_id,
                event_type=event_type,
                delta_available=delta_available,
                delta_reserved=delta_reserved,
                timestamp_ms=self._clock.now_ms(),
            )
        )

    def restock(
        self,
        sku_id: str,
        warehouse_id: str,
        qty: int,
        num_buckets: int = 1,
        reference_id: Optional[str] = None,
    ) -> None:
        """Add stock evenly across `num_buckets` shards for hot-SKU parallelism."""
        if qty <= 0 or num_buckets <= 0:
            raise ValueError("qty and num_buckets must be positive")
        ref = reference_id or f"restock_{uuid.uuid4().hex[:8]}"

        with self._meta_lock:
            sku_buckets = self._buckets_by_sku.setdefault(sku_id, [])
            for bid in range(num_buckets):
                key = (sku_id, warehouse_id, bid)
                if key not in self._bucket_lookup:
                    b = StockBucket(sku_id=sku_id, warehouse_id=warehouse_id, bucket_id=bid)
                    self._bucket_lookup[key] = b
                    sku_buckets.append(b)

            target_buckets = [self._bucket_lookup[(sku_id, warehouse_id, bid)] for bid in range(num_buckets)]
            base, rem = divmod(qty, num_buckets)
            for idx, b in enumerate(target_buckets):
                add = base + (1 if idx < rem else 0)
                if add == 0:
                    continue
                with b.lock:
                    b.available += add
                    b.version += 1
                    self._append_ledger(b, ref, "RESTOCK", delta_available=add, delta_reserved=0)

    def get_availability(self, sku_id: str) -> Tuple[int, int]:
        """Return (total_available, total_reserved) for a SKU."""
        with self._meta_lock:
            buckets = list(self._buckets_by_sku.get(sku_id, []))
        avail = 0
        resv = 0
        for b in buckets:
            with b.lock:
                avail += b.available
                resv += b.reserved
        return avail, resv

    def reserve(
        self,
        reservation_id: str,
        items: Dict[str, int],
        ttl_ms: int = 600_000,
        preferred_warehouse: Optional[str] = None,
    ) -> Reservation:
        """Atomically reserve multiple SKUs with deadlock-free canonical lock ordering."""
        if not items:
            raise ValueError("Reservation items cannot be empty")
        req_hash = hashlib.sha256(
            json.dumps(items, sort_keys=True).encode()
        ).hexdigest()

        with self._meta_lock:
            existing = self._reservations.get(reservation_id)
            if existing is not None:
                if existing.request_hash != req_hash:
                    raise IdempotencyConflictError("reservation_id reused with different items")
                return existing

            # Gather all candidate buckets for all requested SKUs and sort canonically!
            sorted_skus = sorted(items.keys())
            all_candidate_buckets: List[StockBucket] = []
            for sku in sorted_skus:
                sku_buckets = self._buckets_by_sku.get(sku, [])
                if not sku_buckets:
                    raise InsufficientStockError(f"Unknown SKU or zero stock: {sku}")
                all_candidate_buckets.extend(sku_buckets)

            all_candidate_buckets.sort(key=lambda b: b.sort_key)

            # Acquire all candidate bucket locks in strict canonical order -> ZERO deadlocks!
            with ExitStack() as stack:
                for b in all_candidate_buckets:
                    stack.enter_context(b.lock)

                planned: List[Tuple[StockBucket, int]] = []
                for sku in sorted_skus:
                    qty = items[sku]
                    sku_buckets = [b for b in all_candidate_buckets if b.sku_id == sku]
                    sku_plan = self._allocator.plan_allocation(
                        sku_id=sku,
                        requested_qty=qty,
                        buckets=sku_buckets,
                        preferred_warehouse=preferred_warehouse,
                        routing_seed=reservation_id,
                    )
                    planned.extend(sku_plan)

                # Apply atomic transition: available -= qty, reserved += qty
                now = self._clock.now_ms()
                slices: List[AllocatedSlice] = []
                for bucket, take_qty in planned:
                    assert bucket.available >= take_qty
                    bucket.available -= take_qty
                    bucket.reserved += take_qty
                    bucket.version += 1
                    self._append_ledger(
                        bucket,
                        reservation_id,
                        "RESERVE",
                        delta_available=-take_qty,
                        delta_reserved=take_qty,
                    )
                    slices.append(
                        AllocatedSlice(
                            sku_id=bucket.sku_id,
                            warehouse_id=bucket.warehouse_id,
                            bucket_id=bucket.bucket_id,
                            qty=take_qty,
                        )
                    )

                res = Reservation(
                    reservation_id=reservation_id,
                    request_hash=req_hash,
                    status=ReservationStatus.RESERVED,
                    expires_at_ms=now + ttl_ms,
                    created_at_ms=now,
                    slices=slices,
                )
                self._reservations[reservation_id] = res
                return res

    def confirm(self, reservation_id: str) -> Reservation:
        """Permanently deduct reserved stock upon payment confirmation."""
        with self._meta_lock:
            res = self._reservations.get(reservation_id)
            if res is None:
                raise ReservationNotFoundError(f"Unknown reservation: {reservation_id}")
            if res.status == ReservationStatus.CONFIRMED:
                return res  # Idempotent replay
            if res.status in (ReservationStatus.EXPIRED, ReservationStatus.RELEASED):
                raise ReservationExpiredError(
                    f"Cannot confirm reservation {reservation_id} in state {res.status.value}"
                )
            if self._clock.now_ms() >= res.expires_at_ms:
                self._transition_release_or_expire(res, ReservationStatus.EXPIRED, "EXPIRE")
                raise ReservationExpiredError(f"Reservation {reservation_id} expired before confirm")

            buckets = [
                self._bucket_lookup[(s.sku_id, s.warehouse_id, s.bucket_id)]
                for s in sorted(res.slices, key=lambda x: (x.sku_id, x.warehouse_id, x.bucket_id))
            ]
            with ExitStack() as stack:
                for b in buckets:
                    stack.enter_context(b.lock)
                for s in res.slices:
                    b = self._bucket_lookup[(s.sku_id, s.warehouse_id, s.bucket_id)]
                    assert b.reserved >= s.qty
                    b.reserved -= s.qty
                    b.version += 1
                    self._append_ledger(
                        b,
                        reservation_id,
                        "CONFIRM",
                        delta_available=0,
                        delta_reserved=-s.qty,
                    )
                res.status = ReservationStatus.CONFIRMED
                return res

    def release(self, reservation_id: str) -> Reservation:
        """Explicitly release a RESERVED hold back to available."""
        with self._meta_lock:
            res = self._reservations.get(reservation_id)
            if res is None:
                raise ReservationNotFoundError(f"Unknown reservation: {reservation_id}")
            if res.status in (ReservationStatus.RELEASED, ReservationStatus.EXPIRED):
                return res  # Idempotent release
            if res.status == ReservationStatus.CONFIRMED:
                raise InventoryError("Cannot release an already CONFIRMED reservation")
            return self._transition_release_or_expire(res, ReservationStatus.RELEASED, "RELEASE")

    def _transition_release_or_expire(
        self,
        res: Reservation,
        target_status: ReservationStatus,
        event_type: str,
    ) -> Reservation:
        sorted_slices = sorted(res.slices, key=lambda x: (x.sku_id, x.warehouse_id, x.bucket_id))
        with ExitStack() as stack:
            for s in sorted_slices:
                stack.enter_context(self._bucket_lookup[(s.sku_id, s.warehouse_id, s.bucket_id)].lock)
            for s in sorted_slices:
                b = self._bucket_lookup[(s.sku_id, s.warehouse_id, s.bucket_id)]
                assert b.reserved >= s.qty
                b.reserved -= s.qty
                b.available += s.qty
                b.version += 1
                self._append_ledger(
                    b,
                    res.reservation_id,
                    event_type,
                    delta_available=s.qty,
                    delta_reserved=-s.qty,
                )
            res.status = target_status
            return res

    def reap_expired(self) -> int:
        """Sweep expired RESERVED holds and return their stock to available."""
        now = self._clock.now_ms()
        expired_count = 0
        with self._meta_lock:
            for res in list(self._reservations.values()):
                if res.status == ReservationStatus.RESERVED and now >= res.expires_at_ms:
                    self._transition_release_or_expire(res, ReservationStatus.EXPIRED, "EXPIRE")
                    expired_count += 1
        return expired_count

    def verify_ledger_consistency(self) -> None:
        """Assert that double-entry ledger sums exactly match live bucket states."""
        with self._meta_lock:
            sums: Dict[Tuple[str, str, int], List[int]] = {}
            for entry in self._ledger:
                k = (entry.sku_id, entry.warehouse_id, entry.bucket_id)
                pair = sums.setdefault(k, [0, 0])
                pair[0] += entry.delta_available
                pair[1] += entry.delta_reserved

            for key, bucket in self._bucket_lookup.items():
                expected_avail, expected_resv = sums.get(key, [0, 0])
                assert bucket.available == expected_avail, (
                    f"Ledger mismatch avail for {key}: {bucket.available} != {expected_avail}"
                )
                assert bucket.reserved == expected_resv, (
                    f"Ledger mismatch resv for {key}: {bucket.reserved} != {expected_resv}"
                )
                assert bucket.available >= 0 and bucket.reserved >= 0


# ---------------------------------------------------------------------------
# 5. Verification Suite
# ---------------------------------------------------------------------------

def run_tests() -> None:
    clock = SimulatedMonotonicClock(initial_ms=100_000)
    inv = InventoryService(clock=clock)

    # Setup multi-warehouse + hot-SKU buckets
    inv.restock("SKU-HOT", "WH-WEST", 100, num_buckets=8)
    inv.restock("SKU-A", "WH-WEST", 10, num_buckets=1)
    inv.restock("SKU-B", "WH-EAST", 5, num_buckets=1)

    # Test 1: Proximity preference + single-warehouse fulfillment
    r1 = inv.reserve("res-1", {"SKU-A": 4, "SKU-B": 2}, ttl_ms=10_000, preferred_warehouse="WH-WEST")
    assert r1.status == ReservationStatus.RESERVED
    assert inv.get_availability("SKU-A") == (6, 4)
    assert inv.get_availability("SKU-B") == (3, 2)

    # Idempotent replay
    r1_dup = inv.reserve("res-1", {"SKU-A": 4, "SKU-B": 2})
    assert r1_dup is r1

    # Confirm R1
    inv.confirm("res-1")
    assert inv.get_availability("SKU-A") == (6, 0)
    assert inv.get_availability("SKU-B") == (3, 0)

    # Test 2: Multi-SKU Atomic Rollback on partial shortage
    failed_partial = False
    try:
        # SKU-A has 6, SKU-B only has 3 -> requesting 4 of SKU-B MUST NOT deduct SKU-A!
        inv.reserve("res-partial-fail", {"SKU-A": 2, "SKU-B": 4})
    except InsufficientStockError:
        failed_partial = True
    assert failed_partial
    assert inv.get_availability("SKU-A") == (6, 0), "Partial failure must not leak stock"

    # Test 3: TTL Expiration + Late Confirm Rejection
    r2 = inv.reserve("res-ttl", {"SKU-A": 3}, ttl_ms=5_000)
    assert inv.get_availability("SKU-A") == (3, 3)
    clock.advance(5_001)
    assert inv.reap_expired() == 1
    assert inv.get_availability("SKU-A") == (6, 0)

    expired_blocked = False
    try:
        inv.confirm("res-ttl")
    except ReservationExpiredError:
        expired_blocked = True
    assert expired_blocked

    # Test 4: Deadlock-Free Opposite-Order Multi-SKU Concurrency + Zero Oversell on Hot SKU
    inv.restock("SKU-X", "WH-1", 50, num_buckets=4)
    inv.restock("SKU-Y", "WH-1", 50, num_buckets=4)

    num_threads = 20
    barrier = threading.Barrier(num_threads)
    wins = 0
    losses = 0
    count_lock = threading.Lock()

    def _worker(idx: int) -> None:
        nonlocal wins, losses
        # Opposite request key orders to stress canonical deadlock prevention!
        items = {"SKU-X": 3, "SKU-Y": 3} if idx % 2 == 0 else {"SKU-Y": 3, "SKU-X": 3}
        barrier.wait()
        try:
            res = inv.reserve(f"conc-{idx}", items, ttl_ms=30_000)
            inv.confirm(res.reservation_id)
            with count_lock:
                wins += 1
        except InsufficientStockError:
            with count_lock:
                losses += 1

    threads = [threading.Thread(target=_worker, args=(i,)) for i in range(num_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5.0)
        assert not t.is_alive(), "Deadlock detected!"

    # 50 units / 3 per order = max 16 successful orders (48 units committed, 2 remaining)
    assert wins == 16 and losses == 4
    assert inv.get_availability("SKU-X") == (2, 0)
    assert inv.get_availability("SKU-Y") == (2, 0)

    # Test 5: Double-Entry Ledger Reconciliation Invariant
    inv.verify_ledger_consistency()

    print(
        "All Inventory Management LLD tests passed "
        "(Proximity Allocation, Multi-SKU Atomicity, TTL Expiry + Late Confirm Block, "
        "20-Thread Deadlock-Free Opposite-Order Race, Hot-SKU Bucket Splitting, "
        "and Double-Entry Ledger Reconciliation)."
    )


if __name__ == "__main__":
    run_tests()
