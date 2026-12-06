"""Low-Level Design (LLD) reference implementation for a BookMyShow / Ticketmaster
Event Ticketing System with Atomic Multi-Seat Locking, Lazy TTL Expiry, Contiguous
Best-Seat Search, Late-Payment Conflict Handling, and Live Seat-Map Diff Events.

Demonstrates:
- `ClockSource` (`SimulatedMonotonicClock`, `SystemMonotonicClock`)
- `ShowSeat` & `Booking` domain models with strict state transitions
- Atomic All-or-Nothing multi-seat hold (`hold_seats`):
  - Canonical `seat_id` sorting
  - Built-in lazy expiry check (`status == HELD and now >= hold_expires_ms`)
  - Per-user active-hold anti-hoarding guard (`MAX_ACTIVE_HOLDS_PER_SHOW`)
  - Idempotent retries via `Idempotency-Key`
- `ContiguousSeatFinder`: sliding-window algorithm for "Best N seats together" in a section/tier
- Payment-vs-Expiry race handling: if payment arrives after hold expired & seat was stolen,
  marks `REFUND_REQUIRED` and triggers refund callback—NEVER double-books!
- Live Seat-Map Diff Observer (`SeatMapDiffEvent`) simulating Redis Pub/Sub -> WebSocket push
- 30-thread concurrency test proving zero double-booking on overlapping seat requests.
"""

from __future__ import annotations

import threading
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Errors & Clock Abstraction
# ---------------------------------------------------------------------------

class TicketingError(Exception):
    """Base exception for ticketing operations."""


class SeatUnavailableError(TicketingError):
    """Raised when one or more requested seats are HELD or BOOKED."""

    def __init__(self, unavailable_seats: List[str]) -> None:
        self.unavailable_seats = unavailable_seats
        super().__init__(f"Seats unavailable: {unavailable_seats}")


class BookingNotFoundError(TicketingError):
    """Raised when booking_id is unknown."""


class HoldQuotaExceededError(TicketingError):
    """Raised when a user exceeds max active holds or max seats per booking."""


class BookingExpiredRefundError(TicketingError):
    """Raised when payment confirms after hold expired and seats were reclaimed by another user."""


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

class SeatStatus(Enum):
    AVAILABLE = "AVAILABLE"
    HELD = "HELD"
    BOOKED = "BOOKED"


class BookingStatus(Enum):
    HELD = "HELD"
    CONFIRMED = "CONFIRMED"
    RELEASED = "RELEASED"
    EXPIRED = "EXPIRED"
    REFUND_REQUIRED = "REFUND_REQUIRED"


@dataclass
class ShowSeat:
    show_id: str
    seat_id: str
    section: str
    row_label: str
    col_num: int
    price_cents: int
    status: SeatStatus = SeatStatus.AVAILABLE
    booking_id: Optional[str] = None
    hold_expires_ms: int = 0
    version: int = 1


@dataclass
class Booking:
    booking_id: str
    show_id: str
    user_id: str
    idempotency_key: str
    seat_ids: List[str]
    total_cents: int
    expires_at_ms: int
    status: BookingStatus = BookingStatus.HELD
    payment_tx_id: Optional[str] = None
    qr_tokens: List[str] = field(default_factory=list)


@dataclass(frozen=True)
class SeatMapDiffEvent:
    show_id: str
    seat_ids: List[str]
    new_status: SeatStatus
    timestamp_ms: int


# ---------------------------------------------------------------------------
# 3. Contiguous "Best N Seats" Finder
# ---------------------------------------------------------------------------

class ContiguousSeatFinder:
    """Finds N contiguous AVAILABLE seats in the same row without aisle gaps."""

    @staticmethod
    def find_best_contiguous(
        seats: List[ShowSeat],
        count: int,
        now_ms: int,
        preferred_section: Optional[str] = None,
    ) -> List[str]:
        if count <= 0:
            raise ValueError("Seat count must be positive")

        # Group effectively available seats by (section, row_label)
        rows: Dict[Tuple[str, str], List[ShowSeat]] = {}
        for s in seats:
            if preferred_section and s.section != preferred_section:
                continue
            effectively_avail = (
                s.status == SeatStatus.AVAILABLE
                or (s.status == SeatStatus.HELD and now_ms >= s.hold_expires_ms)
            )
            if effectively_avail:
                rows.setdefault((s.section, s.row_label), []).append(s)

        best_candidate: Optional[Tuple[Tuple[int, int, str], List[str]]] = None
        for (section, row_label), row_seats in rows.items():
            row_seats.sort(key=lambda x: x.col_num)
            if len(row_seats) < count:
                continue
            # Sliding window checking strict contiguity (col[i+1] == col[i] + 1)
            for i in range(len(row_seats) - count + 1):
                window = row_seats[i : i + count]
                is_contiguous = all(
                    window[j + 1].col_num == window[j].col_num + 1
                    for j in range(count - 1)
                )
                if not is_contiguous:
                    continue
                total_price = sum(w.price_cents for w in window)
                # Prefer lower price (or front row) and lexicographically earlier row
                score = (total_price, window[0].col_num, f"{section}:{row_label}")
                ids = [w.seat_id for w in window]
                if best_candidate is None or score < best_candidate[0]:
                    best_candidate = (score, ids)

        if best_candidate is None:
            raise SeatUnavailableError([f"NO_CONTIGUOUS_{count}_SEATS"])
        return best_candidate[1]


# ---------------------------------------------------------------------------
# 4. Booking & Seat-Locking Service
# ---------------------------------------------------------------------------

class BookingService:
    MAX_SEATS_PER_BOOKING = 6
    MAX_ACTIVE_HOLDS_PER_SHOW = 1

    def __init__(
        self,
        clock: Optional[ClockSource] = None,
        refund_callback: Optional[Callable[[str, str], None]] = None,
    ) -> None:
        self._clock = clock or SystemMonotonicClock()
        self._refund_callback = refund_callback
        self._show_locks: Dict[str, threading.RLock] = {}
        self._meta_lock = threading.Lock()
        self._shows: Dict[str, Dict[str, ShowSeat]] = {}
        self._bookings: Dict[str, Booking] = {}
        self._idempotency: Dict[str, str] = {}  # idempotency_key -> booking_id
        self._diff_listeners: List[Callable[[SeatMapDiffEvent], None]] = []

    def _get_show_lock(self, show_id: str) -> threading.RLock:
        with self._meta_lock:
            if show_id not in self._show_locks:
                self._show_locks[show_id] = threading.RLock()
            return self._show_locks[show_id]

    def subscribe_seat_diffs(self, listener: Callable[[SeatMapDiffEvent], None]) -> None:
        with self._meta_lock:
            self._diff_listeners.append(listener)

    def _emit_diff(self, show_id: str, seat_ids: List[str], status: SeatStatus, now_ms: int) -> None:
        event = SeatMapDiffEvent(show_id=show_id, seat_ids=list(seat_ids), new_status=status, timestamp_ms=now_ms)
        with self._meta_lock:
            listeners = list(self._diff_listeners)
        for cb in listeners:
            cb(event)

    def create_show(self, show_id: str, seats: List[ShowSeat]) -> None:
        lock = self._get_show_lock(show_id)
        with lock:
            self._shows[show_id] = {s.seat_id: s for s in seats}

    def get_seat_map(self, show_id: str) -> Dict[str, SeatStatus]:
        lock = self._get_show_lock(show_id)
        now = self._clock.now_ms()
        with lock:
            seats = self._shows[show_id]
            view: Dict[str, SeatStatus] = {}
            for sid, s in seats.items():
                if s.status == SeatStatus.HELD and now >= s.hold_expires_ms:
                    view[sid] = SeatStatus.AVAILABLE
                else:
                    view[sid] = s.status
            return view

    def hold_seats(
        self,
        show_id: str,
        user_id: str,
        seat_ids: List[str],
        idempotency_key: str,
        ttl_ms: int = 600_000,
    ) -> Booking:
        if not seat_ids:
            raise ValueError("Must select at least one seat")
        unique_sorted = sorted(set(seat_ids))
        if len(unique_sorted) != len(seat_ids):
            raise ValueError("Duplicate seat_ids in request")
        if len(unique_sorted) > self.MAX_SEATS_PER_BOOKING:
            raise HoldQuotaExceededError(f"Max {self.MAX_SEATS_PER_BOOKING} seats per booking")

        lock = self._get_show_lock(show_id)
        with lock:
            # 1. Idempotency check
            if idempotency_key in self._idempotency:
                return self._bookings[self._idempotency[idempotency_key]]

            now = self._clock.now_ms()
            show_seats = self._shows[show_id]

            # 2. Anti-hoarding: expire stale holds for this user first, then enforce quota
            active_user_holds = 0
            for b in self._bookings.values():
                if b.show_id == show_id and b.user_id == user_id and b.status == BookingStatus.HELD:
                    if now >= b.expires_at_ms:
                        self._expire_booking_locked(b, now)
                    else:
                        active_user_holds += 1
            if active_user_holds >= self.MAX_ACTIVE_HOLDS_PER_SHOW:
                raise HoldQuotaExceededError("User already has an active seat hold for this show")

            # 3. Validate ALL requested seats atomically (with lazy expiry!)
            unavailable: List[str] = []
            for sid in unique_sorted:
                seat = show_seats.get(sid)
                if seat is None:
                    unavailable.append(sid)
                    continue
                if seat.status == SeatStatus.BOOKED:
                    unavailable.append(sid)
                elif seat.status == SeatStatus.HELD and now < seat.hold_expires_ms:
                    unavailable.append(sid)

            if unavailable:
                raise SeatUnavailableError(unavailable)

            # 4. Reclaim any lazily-expired prior bookings on these seats, then lock!
            booking_id = f"bkg_{uuid.uuid4().hex[:10]}"
            expires_at = now + ttl_ms
            total_cents = 0

            for sid in unique_sorted:
                seat = show_seats[sid]
                if seat.status == SeatStatus.HELD and seat.booking_id and seat.booking_id in self._bookings:
                    prior = self._bookings[seat.booking_id]
                    if prior.status == BookingStatus.HELD:
                        prior.status = BookingStatus.EXPIRED
                seat.status = SeatStatus.HELD
                seat.booking_id = booking_id
                seat.hold_expires_ms = expires_at
                seat.version += 1
                total_cents += seat.price_cents

            booking = Booking(
                booking_id=booking_id,
                show_id=show_id,
                user_id=user_id,
                idempotency_key=idempotency_key,
                seat_ids=unique_sorted,
                total_cents=total_cents,
                expires_at_ms=expires_at,
            )
            self._bookings[booking_id] = booking
            self._idempotency[idempotency_key] = booking_id

        self._emit_diff(show_id, unique_sorted, SeatStatus.HELD, now)
        return booking

    def hold_best_available(
        self,
        show_id: str,
        user_id: str,
        count: int,
        idempotency_key: str,
        preferred_section: Optional[str] = None,
        ttl_ms: int = 600_000,
    ) -> Booking:
        lock = self._get_show_lock(show_id)
        with lock:
            if idempotency_key in self._idempotency:
                return self._bookings[self._idempotency[idempotency_key]]
            now = self._clock.now_ms()
            seats = list(self._shows[show_id].values())
            chosen_ids = ContiguousSeatFinder.find_best_contiguous(
                seats, count=count, now_ms=now, preferred_section=preferred_section
            )
            return self.hold_seats(show_id, user_id, chosen_ids, idempotency_key, ttl_ms=ttl_ms)

    def confirm_booking(self, booking_id: str, payment_tx_id: str) -> Booking:
        with self._meta_lock:
            b_ref = self._bookings.get(booking_id)
        if b_ref is None:
            raise BookingNotFoundError(f"Unknown booking: {booking_id}")

        lock = self._get_show_lock(b_ref.show_id)
        with lock:
            booking = self._bookings[booking_id]
            if booking.status == BookingStatus.CONFIRMED:
                return booking  # Idempotent confirm

            now = self._clock.now_ms()
            show_seats = self._shows[booking.show_id]

            # Check if ALL seats still belong to THIS booking_id (even if slightly past expiry before anyone stole them,
            # OR enforce strict expiry -> here we enforce: if stolen or already marked EXPIRED, trigger auto-refund!)
            still_owns_all = all(
                show_seats[sid].status == SeatStatus.HELD
                and show_seats[sid].booking_id == booking_id
                for sid in booking.seat_ids
            )
            if booking.status != BookingStatus.HELD or not still_owns_all:
                booking.status = BookingStatus.REFUND_REQUIRED
                if self._refund_callback:
                    self._refund_callback(booking_id, payment_tx_id)
                raise BookingExpiredRefundError(
                    f"Booking {booking_id} lost seat hold before confirmation; refund triggered"
                )

            # Transition HELD -> BOOKED atomically
            for sid in booking.seat_ids:
                seat = show_seats[sid]
                seat.status = SeatStatus.BOOKED
                seat.hold_expires_ms = 0
                seat.version += 1

            booking.status = BookingStatus.CONFIRMED
            booking.payment_tx_id = payment_tx_id
            booking.qr_tokens = [f"QR-{booking_id}-{sid}" for sid in booking.seat_ids]

        self._emit_diff(booking.show_id, booking.seat_ids, SeatStatus.BOOKED, now)
        return booking

    def release_booking(self, booking_id: str) -> Booking:
        with self._meta_lock:
            b_ref = self._bookings.get(booking_id)
        if b_ref is None:
            raise BookingNotFoundError(booking_id)

        lock = self._get_show_lock(b_ref.show_id)
        with lock:
            booking = self._bookings[booking_id]
            if booking.status in (BookingStatus.RELEASED, BookingStatus.EXPIRED):
                return booking
            if booking.status == BookingStatus.CONFIRMED:
                raise TicketingError("Cannot release a confirmed booking; use refund flow")
            now = self._clock.now_ms()
            released_seats = self._release_seats_locked(booking)
            booking.status = BookingStatus.RELEASED

        if released_seats:
            self._emit_diff(booking.show_id, released_seats, SeatStatus.AVAILABLE, now)
        return booking

    def reap_expired_holds(self) -> int:
        now = self._clock.now_ms()
        reaped = 0
        with self._meta_lock:
            show_ids = list(self._shows.keys())
        for show_id in show_ids:
            lock = self._get_show_lock(show_id)
            to_emit: List[str] = []
            with lock:
                for b in self._bookings.values():
                    if b.show_id == show_id and b.status == BookingStatus.HELD and now >= b.expires_at_ms:
                        to_emit.extend(self._expire_booking_locked(b, now))
                        reaped += 1
            if to_emit:
                self._emit_diff(show_id, to_emit, SeatStatus.AVAILABLE, now)
        return reaped

    def _release_seats_locked(self, booking: Booking) -> List[str]:
        show_seats = self._shows[booking.show_id]
        freed: List[str] = []
        for sid in booking.seat_ids:
            seat = show_seats[sid]
            if seat.status == SeatStatus.HELD and seat.booking_id == booking.booking_id:
                seat.status = SeatStatus.AVAILABLE
                seat.booking_id = None
                seat.hold_expires_ms = 0
                seat.version += 1
                freed.append(sid)
        return freed

    def _expire_booking_locked(self, booking: Booking, now: int) -> List[str]:
        booking.status = BookingStatus.EXPIRED
        return self._release_seats_locked(booking)


# ---------------------------------------------------------------------------
# 5. Verification Suite
# ---------------------------------------------------------------------------

def run_tests() -> None:
    clock = SimulatedMonotonicClock(initial_ms=10_000)
    refunds: List[Tuple[str, str]] = []
    diffs: List[SeatMapDiffEvent] = []

    svc = BookingService(clock=clock, refund_callback=lambda bid, tx: refunds.append((bid, tx)))
    svc.subscribe_seat_diffs(lambda ev: diffs.append(ev))

    # Build a show with Row A (1..6, with A3 missing/aisle gap? Let's make A1..A6 contiguous, B1..B4)
    seats: List[ShowSeat] = []
    for col in range(1, 7):
        seats.append(ShowSeat("SHOW-1", f"A{col}", "GOLD", "A", col, price_cents=1500))
    for col in range(1, 5):
        seats.append(ShowSeat("SHOW-1", f"B{col}", "SILVER", "B", col, price_cents=1000))
    svc.create_show("SHOW-1", seats)

    # Test 1: Hold + Idempotency + Anti-Hoarding Quota + Live Map Diffs
    b1 = svc.hold_seats("SHOW-1", "u1", ["A2", "A1"], idempotency_key="k-u1-1", ttl_ms=5_000)
    b1_dup = svc.hold_seats("SHOW-1", "u1", ["A1", "A2"], idempotency_key="k-u1-1", ttl_ms=5_000)
    assert b1.booking_id == b1_dup.booking_id
    assert b1.seat_ids == ["A1", "A2"]
    assert svc.get_seat_map("SHOW-1")["A1"] == SeatStatus.HELD

    # User u1 cannot hoard a second simultaneous hold
    hoard_blocked = False
    try:
        svc.hold_seats("SHOW-1", "u1", ["A3"], idempotency_key="k-u1-2")
    except HoldQuotaExceededError:
        hoard_blocked = True
    assert hoard_blocked

    # Test 2: All-or-Nothing Multi-Seat Conflict (u2 asks for [A2, A3] -> fails without locking A3!)
    conflict = False
    try:
        svc.hold_seats("SHOW-1", "u2", ["A2", "A3"], idempotency_key="k-u2-1")
    except SeatUnavailableError as exc:
        conflict = True
        assert exc.unavailable_seats == ["A2"]
    assert conflict
    assert svc.get_seat_map("SHOW-1")["A3"] == SeatStatus.AVAILABLE, "Partial lock must not leak A3"

    # Test 3: Contiguous Best-N Seats (A1, A2 held -> 3 contiguous in GOLD must pick [A3, A4, A5])
    b_contig = svc.hold_best_available("SHOW-1", "u3", count=3, preferred_section="GOLD", idempotency_key="k-u3-1")
    assert b_contig.seat_ids == ["A3", "A4", "A5"]
    svc.confirm_booking(b_contig.booking_id, "pay_u3")
    assert svc.get_seat_map("SHOW-1")["A3"] == SeatStatus.BOOKED

    # Test 4: Lazy Hold Expiry + Stolen Seat Late-Payment Auto-Refund!
    clock.advance(5_001)  # b1 ([A1, A2]) is now expired!
    # Even BEFORE reaper runs, u4 lazily reclaims A1!
    b4 = svc.hold_seats("SHOW-1", "u4", ["A1"], idempotency_key="k-u4-1", ttl_ms=10_000)
    assert b4.status == BookingStatus.HELD
    assert b1.status == BookingStatus.EXPIRED

    # Now u1's late payment callback arrives -> MUST NOT double-book; MUST trigger refund!
    late_refund_triggered = False
    try:
        svc.confirm_booking(b1.booking_id, "pay_late_u1")
    except BookingExpiredRefundError:
        late_refund_triggered = True
    assert late_refund_triggered
    assert refunds == [(b1.booking_id, "pay_late_u1")]
    assert svc.get_seat_map("SHOW-1")["A1"] == SeatStatus.HELD  # Still safely held by u4!
    svc.confirm_booking(b4.booking_id, "pay_u4")

    # Test 5: 30-Thread Concurrency Race on 1 Hot Seat ("B1") -> Strictly 1 Winner!
    barrier = threading.Barrier(30)
    winners: List[Booking] = []
    conflicts = 0
    w_lock = threading.Lock()

    def _racer(idx: int) -> None:
        nonlocal conflicts
        barrier.wait()
        try:
            bk = svc.hold_seats("SHOW-1", f"racer_{idx}", ["B1", "B2"], idempotency_key=f"race-{idx}")
            svc.confirm_booking(bk.booking_id, f"tx-{idx}")
            with w_lock:
                winners.append(bk)
        except SeatUnavailableError:
            with w_lock:
                conflicts += 1

    threads = [threading.Thread(target=_racer, args=(i,)) for i in range(30)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(winners) == 1 and conflicts == 29
    assert svc.get_seat_map("SHOW-1")["B1"] == SeatStatus.BOOKED
    assert len(diffs) > 0

    print(
        "All BookMyShow / Ticketmaster LLD tests passed "
        "(Atomic Multi-Seat Holds, Anti-Hoarding Quota, Contiguous Best-N Finder, "
        "Lazy Expiry, Stolen-Seat Late-Payment Auto-Refund, and 30-Thread Zero Double-Booking)."
    )


if __name__ == "__main__":
    run_tests()
