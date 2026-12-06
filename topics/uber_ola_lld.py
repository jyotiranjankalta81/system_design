"""Low-Level Design (LLD) reference implementation for an Uber / Ola Ride-Hailing
Dispatch & Geospatial Matching Engine.

Demonstrates:
- `ClockSource` (`SimulatedMonotonicClock`, `SystemMonotonicClock`) for stale GPS eviction
  and 15-second exclusive ride offer timeouts
- `HexGridGeoIndex` (modeling Uber H3 hexagonal cells with axial `(q, r)` coordinates):
  - `k_ring(center, k)` concentric hexagonal ring search
  - `O(1)` incremental cell migration (skips set moves when driver stays in same hex cell)
- `RoadNetworkETAService` & `SurgePricingEngine` (supply/demand per coarse cell)
- `DispatchMatcher` & `TripService`:
  - Stale driver filtering (`last_ping_ms` > `30s` excluded)
  - Atomic driver locking (`AVAILABLE -> OFFERED -> ON_TRIP`) preventing double-dispatch
  - `15s` exclusive offer TTL with automatic fallback to next-best candidate on decline/timeout
  - Idempotent ride creation & full trip lifecycle (`MATCHING -> OFFERING -> ACCEPTED -> IN_PROGRESS -> COMPLETED`)
- 20-rider concurrent dispatch race test verifying zero double-assignment of drivers.
"""

from __future__ import annotations

import math
import threading
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Errors & Clock Abstraction
# ---------------------------------------------------------------------------

class RideError(Exception):
    """Base exception for ride-hailing operations."""


class NoDriversAvailableError(RideError):
    """Raised when no eligible drivers are found within search rings."""


class OfferExpiredError(RideError):
    """Raised when a driver responds to an already-expired or superseded offer."""


class InvalidTripTransitionError(RideError):
    """Raised on illegal TripStatus transitions."""


class ClockSource(ABC):
    @abstractmethod
    def now_ms(self) -> int:
        """Current monotonic timestamp in milliseconds."""


class SystemMonotonicClock(ClockSource):
    def now_ms(self) -> int:
        return time.monotonic_ns() // 1_000_000


class SimulatedMonotonicClock(ClockSource):
    def __init__(self, initial_ms: int = 100_000) -> None:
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

@dataclass(frozen=True)
class GeoPoint:
    lat: float
    lng: float


class DriverStatus(Enum):
    OFFLINE = "OFFLINE"
    AVAILABLE = "AVAILABLE"
    OFFERED = "OFFERED"
    ON_TRIP = "ON_TRIP"


class TripStatus(Enum):
    MATCHING = "MATCHING"
    OFFERING = "OFFERING"
    ACCEPTED = "ACCEPTED"
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"
    CANCELLED = "CANCELLED"
    NO_DRIVERS = "NO_DRIVERS"


class OfferStatus(Enum):
    PENDING = "PENDING"
    ACCEPTED = "ACCEPTED"
    DECLINED = "DECLINED"
    EXPIRED = "EXPIRED"


@dataclass
class DriverState:
    driver_id: str
    location: GeoPoint
    status: DriverStatus = DriverStatus.AVAILABLE
    last_ping_ms: int = 0
    rating: float = 4.9
    active_trip_id: Optional[str] = None
    lock: threading.Lock = field(default_factory=threading.Lock, repr=False, compare=False)


@dataclass
class RideOffer:
    offer_id: str
    trip_id: str
    driver_id: str
    eta_sec: int
    fare_cents: int
    expires_at_ms: int
    status: OfferStatus = OfferStatus.PENDING


@dataclass
class Trip:
    trip_id: str
    rider_id: str
    idempotency_key: str
    pickup: GeoPoint
    dropoff: GeoPoint
    fare_cents: int
    surge_multiplier: float
    status: TripStatus = TripStatus.MATCHING
    driver_id: Optional[str] = None
    current_offer_id: Optional[str] = None
    rejected_driver_ids: Set[str] = field(default_factory=set)
    accepted_at_ms: Optional[int] = None


# ---------------------------------------------------------------------------
# 3. Geospatial Index (Hexagonal Grid modeling Uber H3 + k-ring)
# ---------------------------------------------------------------------------

class GeoIndex(ABC):
    @abstractmethod
    def upsert_driver(self, driver_id: str, loc: GeoPoint) -> Tuple[int, int]:
        """Insert or move driver in spatial index; return cell ID."""

    @abstractmethod
    def remove_driver(self, driver_id: str) -> None:
        """Remove driver from spatial index."""

    @abstractmethod
    def query_k_ring(self, loc: GeoPoint, k: int) -> List[str]:
        """Return all driver_ids within hexagonal ring distance <= k."""

    @abstractmethod
    def get_cell(self, loc: GeoPoint) -> Tuple[int, int]:
        """Map (lat, lng) to discrete hex cell coordinates."""


class HexGridGeoIndex(GeoIndex):
    """Flat-topped axial-coordinate hexagonal grid modeling H3 k-ring lookup."""

    HEX_DIRECTIONS: Tuple[Tuple[int, int], ...] = (
        (1, 0), (1, -1), (0, -1), (-1, 0), (-1, 1), (0, 1)
    )

    def __init__(self, hex_radius_km: float = 0.5) -> None:
        # ~111 km per degree latitude
        self._size_deg = hex_radius_km / 111.0
        self._lock = threading.RLock()
        self._cells: Dict[Tuple[int, int], Set[str]] = {}
        self._driver_cell: Dict[str, Tuple[int, int]] = {}
        self.cell_migrations: int = 0

    def get_cell(self, loc: GeoPoint) -> Tuple[int, int]:
        """Convert (lat, lng) -> axial hex (q, r) with cube rounding."""
        x = loc.lng * math.cos(math.radians(loc.lat))
        y = loc.lat
        q_frac = (2.0 / 3.0 * x) / self._size_deg
        r_frac = (-1.0 / 3.0 * x + math.sqrt(3.0) / 3.0 * y) / self._size_deg
        return self._axial_round(q_frac, r_frac)

    @staticmethod
    def _axial_round(qf: float, rf: float) -> Tuple[int, int]:
        sf = -qf - rf
        q = round(qf)
        r = round(rf)
        s = round(sf)
        q_diff = abs(q - qf)
        r_diff = abs(r - rf)
        s_diff = abs(s - sf)
        if q_diff > r_diff and q_diff > s_diff:
            q = -r - s
        elif r_diff > s_diff:
            r = -q - s
        return (int(q), int(r))

    def upsert_driver(self, driver_id: str, loc: GeoPoint) -> Tuple[int, int]:
        new_cell = self.get_cell(loc)
        with self._lock:
            old_cell = self._driver_cell.get(driver_id)
            if old_cell == new_cell:
                return new_cell  # Fast path: 90% of GPS pings stay in same cell!
            if old_cell is not None and old_cell in self._cells:
                self._cells[old_cell].discard(driver_id)
                if not self._cells[old_cell]:
                    del self._cells[old_cell]
            self._cells.setdefault(new_cell, set()).add(driver_id)
            self._driver_cell[driver_id] = new_cell
            self.cell_migrations += 1
            return new_cell

    def remove_driver(self, driver_id: str) -> None:
        with self._lock:
            old_cell = self._driver_cell.pop(driver_id, None)
            if old_cell is not None and old_cell in self._cells:
                self._cells[old_cell].discard(driver_id)
                if not self._cells[old_cell]:
                    del self._cells[old_cell]

    def query_k_ring(self, loc: GeoPoint, k: int) -> List[str]:
        center_q, center_r = self.get_cell(loc)
        cells: List[Tuple[int, int]] = []
        for dq in range(-k, k + 1):
            for dr in range(max(-k, -dq - k), min(k, -dq + k) + 1):
                cells.append((center_q + dq, center_r + dr))

        with self._lock:
            result: List[str] = []
            for c in cells:
                if c in self._cells:
                    result.extend(self._cells[c])
            return result


# ---------------------------------------------------------------------------
# 4. Road ETA & Surge Pricing Services
# ---------------------------------------------------------------------------

def haversine_km(a: GeoPoint, b: GeoPoint) -> float:
    r_earth = 6371.0
    dlat = math.radians(b.lat - a.lat)
    dlng = math.radians(b.lng - a.lng)
    sin_dlat = math.sin(dlat / 2.0)
    sin_dlng = math.sin(dlng / 2.0)
    h = sin_dlat * sin_dlat + math.cos(math.radians(a.lat)) * math.cos(math.radians(b.lat)) * sin_dlng * sin_dlng
    return 2.0 * r_earth * math.asin(min(1.0, math.sqrt(h)))


class ETAService(ABC):
    @abstractmethod
    def estimate_eta_sec(self, origin: GeoPoint, dest: GeoPoint, driver_id: Optional[str] = None) -> int:
        """Return estimated driving time in seconds."""


class RoadFactorETAService(ETAService):
    """Models road-network detours (e.g. river/one-way penalty overrides) over Haversine."""

    def __init__(self, avg_speed_kmh: float = 30.0) -> None:
        self._speed_kmh = avg_speed_kmh
        self._penalty_sec: Dict[str, int] = {}

    def set_detour_penalty(self, driver_id: str, extra_sec: int) -> None:
        """Simulate a driver separated by a river/highway median despite small straight-line distance."""
        self._penalty_sec[driver_id] = extra_sec

    def estimate_eta_sec(self, origin: GeoPoint, dest: GeoPoint, driver_id: Optional[str] = None) -> int:
        dist_km = haversine_km(origin, dest) * 1.3  # Manhattan/road circuity factor
        travel_sec = int((dist_km / self._speed_kmh) * 3600)
        penalty = self._penalty_sec.get(driver_id, 0) if driver_id else 0
        return max(30, travel_sec + penalty)


class SurgePricingEngine:
    """Computes bounded surge multipliers from supply/demand ratio per coarse cell."""

    def __init__(self, max_multiplier: float = 3.0) -> None:
        self._max_multiplier = max_multiplier
        self._demand_by_cell: Dict[Tuple[int, int], int] = {}
        self._lock = threading.Lock()

    def record_demand(self, cell: Tuple[int, int]) -> None:
        with self._lock:
            self._demand_by_cell[cell] = self._demand_by_cell.get(cell, 0) + 1

    def get_multiplier(self, cell: Tuple[int, int], available_supply: int) -> float:
        with self._lock:
            demand = self._demand_by_cell.get(cell, 0)
        if available_supply <= 0:
            return self._max_multiplier if demand > 0 else 1.0
        ratio = demand / float(available_supply)
        if ratio <= 1.0:
            return 1.0
        raw = 1.0 + 0.5 * (ratio - 1.0)
        return round(min(self._max_multiplier, raw), 2)


# ---------------------------------------------------------------------------
# 5. Dispatch Matcher & Trip Service
# ---------------------------------------------------------------------------

class RideDispatchService:
    STALE_PING_TTL_MS = 30_000
    OFFER_TTL_MS = 15_000
    BASE_FARE_CENTS = 300
    PER_KM_CENTS = 150

    def __init__(
        self,
        geo_index: Optional[GeoIndex] = None,
        eta_service: Optional[ETAService] = None,
        clock: Optional[ClockSource] = None,
    ) -> None:
        self._geo = geo_index or HexGridGeoIndex(hex_radius_km=0.5)
        self._eta = eta_service or RoadFactorETAService()
        self._clock = clock or SystemMonotonicClock()
        self._surge = SurgePricingEngine()

        self._meta_lock = threading.RLock()
        self._drivers: Dict[str, DriverState] = {}
        self._trips: Dict[str, Trip] = {}
        self._idempotency: Dict[str, str] = {}  # idempotency_key -> trip_id
        self._offers: Dict[str, RideOffer] = {}

    def ingest_driver_ping(
        self,
        driver_id: str,
        loc: GeoPoint,
        available: bool = True,
        rating: float = 4.9,
    ) -> None:
        now = self._clock.now_ms()
        with self._meta_lock:
            drv = self._drivers.get(driver_id)
            if drv is None:
                drv = DriverState(
                    driver_id=driver_id,
                    location=loc,
                    status=DriverStatus.AVAILABLE if available else DriverStatus.OFFLINE,
                    last_ping_ms=now,
                    rating=rating,
                )
                self._drivers[driver_id] = drv
            else:
                with drv.lock:
                    drv.location = loc
                    drv.last_ping_ms = now
                    if drv.status in (DriverStatus.AVAILABLE, DriverStatus.OFFLINE):
                        drv.status = DriverStatus.AVAILABLE if available else DriverStatus.OFFLINE

        if available:
            self._geo.upsert_driver(driver_id, loc)
        else:
            self._geo.remove_driver(driver_id)

    def estimate_fare(self, pickup: GeoPoint, dropoff: GeoPoint) -> Tuple[int, float]:
        cell = self._geo.get_cell(pickup)
        nearby_ids = self._geo.query_k_ring(pickup, k=2)
        now = self._clock.now_ms()
        supply = 0
        for did in nearby_ids:
            drv = self._drivers.get(did)
            if drv and drv.status == DriverStatus.AVAILABLE and (now - drv.last_ping_ms) <= self.STALE_PING_TTL_MS:
                supply += 1
        surge = self._surge.get_multiplier(cell, supply)
        dist_km = haversine_km(pickup, dropoff)
        raw_cents = self.BASE_FARE_CENTS + int(dist_km * self.PER_KM_CENTS)
        return int(round(raw_cents * surge)), surge

    def request_ride(
        self,
        rider_id: str,
        pickup: GeoPoint,
        dropoff: GeoPoint,
        idempotency_key: str,
    ) -> Trip:
        with self._meta_lock:
            if idempotency_key in self._idempotency:
                return self._trips[self._idempotency[idempotency_key]]
            fare_cents, surge = self.estimate_fare(pickup, dropoff)
            self._surge.record_demand(self._geo.get_cell(pickup))
            trip = Trip(
                trip_id=f"trp_{uuid.uuid4().hex[:10]}",
                rider_id=rider_id,
                idempotency_key=idempotency_key,
                pickup=pickup,
                dropoff=dropoff,
                fare_cents=fare_cents,
                surge_multiplier=surge,
            )
            self._trips[trip.trip_id] = trip
            self._idempotency[idempotency_key] = trip.trip_id

        self._dispatch_next_driver(trip)
        return trip

    def _dispatch_next_driver(self, trip: Trip) -> Optional[RideOffer]:
        now = self._clock.now_ms()
        # Expand H3 rings from k=1 up to k=3 until candidates are found
        candidate_ids: List[str] = []
        for k in (1, 2, 3):
            ids = self._geo.query_k_ring(trip.pickup, k=k)
            if ids:
                candidate_ids = ids
                break

        # Score candidates by actual Road ETA (filtering stale/offline/rejected drivers)
        scored: List[Tuple[Tuple[int, float], DriverState]] = []
        for did in candidate_ids:
            if did in trip.rejected_driver_ids:
                continue
            drv = self._drivers.get(did)
            if drv is None:
                continue
            if drv.status != DriverStatus.AVAILABLE:
                continue
            if (now - drv.last_ping_ms) > self.STALE_PING_TTL_MS:
                continue
            eta = self._eta.estimate_eta_sec(drv.location, trip.pickup, driver_id=did)
            scored.append(((eta, -drv.rating), drv))

        scored.sort(key=lambda pair: pair[0])

        # Try atomic CAS lock (AVAILABLE -> OFFERED) in ranked order!
        for (eta_sec, _), drv in scored:
            with drv.lock:
                if drv.status != DriverStatus.AVAILABLE:
                    continue  # Lost race to another concurrent rider!
                if (now - drv.last_ping_ms) > self.STALE_PING_TTL_MS:
                    continue
                drv.status = DriverStatus.OFFERED
                drv.active_trip_id = trip.trip_id

            offer = RideOffer(
                offer_id=f"off_{uuid.uuid4().hex[:10]}",
                trip_id=trip.trip_id,
                driver_id=drv.driver_id,
                eta_sec=eta_sec,
                fare_cents=trip.fare_cents,
                expires_at_ms=now + self.OFFER_TTL_MS,
            )
            with self._meta_lock:
                self._offers[offer.offer_id] = offer
                trip.status = TripStatus.OFFERING
                trip.current_offer_id = offer.offer_id
            return offer

        with self._meta_lock:
            trip.status = TripStatus.NO_DRIVERS
            trip.current_offer_id = None
        return None

    def respond_to_offer(self, offer_id: str, driver_id: str, accept: bool) -> Trip:
        now = self._clock.now_ms()
        with self._meta_lock:
            offer = self._offers.get(offer_id)
            if offer is None or offer.driver_id != driver_id:
                raise OfferExpiredError("Unknown offer")
            trip = self._trips[offer.trip_id]
            drv = self._drivers[driver_id]

            if offer.status != OfferStatus.PENDING or now >= offer.expires_at_ms:
                if offer.status == OfferStatus.PENDING:
                    self._expire_offer_locked(offer, trip, drv)
                raise OfferExpiredError(f"Offer {offer_id} expired or already handled")

            if accept:
                with drv.lock:
                    if drv.status != DriverStatus.OFFERED or drv.active_trip_id != trip.trip_id:
                        raise OfferExpiredError("Driver no longer holds offer")
                    drv.status = DriverStatus.ON_TRIP
                offer.status = OfferStatus.ACCEPTED
                trip.status = TripStatus.ACCEPTED
                trip.driver_id = driver_id
                trip.accepted_at_ms = now
                return trip

            # Driver declined -> release driver atomically and try next candidate!
            offer.status = OfferStatus.DECLINED
            trip.rejected_driver_ids.add(driver_id)
            with drv.lock:
                drv.status = DriverStatus.AVAILABLE
                drv.active_trip_id = None

        self._dispatch_next_driver(trip)
        return trip

    def _expire_offer_locked(self, offer: RideOffer, trip: Trip, drv: DriverState) -> None:
        offer.status = OfferStatus.EXPIRED
        trip.rejected_driver_ids.add(drv.driver_id)
        with drv.lock:
            if drv.status == DriverStatus.OFFERED and drv.active_trip_id == trip.trip_id:
                drv.status = DriverStatus.AVAILABLE
                drv.active_trip_id = None

    def expire_timed_out_offers(self) -> int:
        """Sweep 15s expired offers, release drivers, and cascade to next-best drivers."""
        now = self._clock.now_ms()
        trips_to_redispatch: List[Trip] = []
        with self._meta_lock:
            for offer in list(self._offers.values()):
                if offer.status == OfferStatus.PENDING and now >= offer.expires_at_ms:
                    trip = self._trips[offer.trip_id]
                    drv = self._drivers[offer.driver_id]
                    self._expire_offer_locked(offer, trip, drv)
                    if trip.status == TripStatus.OFFERING:
                        trips_to_redispatch.append(trip)

        for trip in trips_to_redispatch:
            self._dispatch_next_driver(trip)
        return len(trips_to_redispatch)

    def start_trip(self, trip_id: str) -> Trip:
        with self._meta_lock:
            trip = self._trips[trip_id]
            if trip.status != TripStatus.ACCEPTED:
                raise InvalidTripTransitionError(f"Cannot start trip in state {trip.status.value}")
            trip.status = TripStatus.IN_PROGRESS
            return trip

    def complete_trip(self, trip_id: str) -> Trip:
        with self._meta_lock:
            trip = self._trips[trip_id]
            if trip.status != TripStatus.IN_PROGRESS:
                raise InvalidTripTransitionError(f"Cannot complete trip in state {trip.status.value}")
            trip.status = TripStatus.COMPLETED
            if trip.driver_id and trip.driver_id in self._drivers:
                drv = self._drivers[trip.driver_id]
                with drv.lock:
                    drv.status = DriverStatus.AVAILABLE
                    drv.active_trip_id = None
            return trip

    def get_offer(self, offer_id: str) -> RideOffer:
        with self._meta_lock:
            return self._offers[offer_id]


# ---------------------------------------------------------------------------
# 6. Verification Suite
# ---------------------------------------------------------------------------

def run_tests() -> None:
    clock = SimulatedMonotonicClock(initial_ms=100_000)
    geo = HexGridGeoIndex(hex_radius_km=0.5)
    eta = RoadFactorETAService(avg_speed_kmh=30.0)
    dispatch = RideDispatchService(geo_index=geo, eta_service=eta, clock=clock)

    pickup = GeoPoint(37.7749, -122.4194)
    dropoff = GeoPoint(37.7897, -122.4014)

    # Test 1: Incremental H3 Cell Migration Optimization (same-cell ping skips set rewrite)
    dispatch.ingest_driver_ping("drv_same", GeoPoint(37.7750, -122.4195))
    migrations_before = geo.cell_migrations
    dispatch.ingest_driver_ping("drv_same", GeoPoint(37.7751, -122.4195))
    assert geo.cell_migrations == migrations_before, "Same-cell ping must not rewrite index sets"

    # Test 2: Road-Network ETA Beats Straight-Line Distance!
    # drv_same is closer as the crow flies, but behind a river/highway detour (+600s)!
    eta.set_detour_penalty("drv_same", extra_sec=600)
    dispatch.ingest_driver_ping("drv_fast", GeoPoint(37.7780, -122.4210))

    trip1 = dispatch.request_ride("rider_1", pickup, dropoff, idempotency_key="ride-1")
    trip1_dup = dispatch.request_ride("rider_1", pickup, dropoff, idempotency_key="ride-1")
    assert trip1.trip_id == trip1_dup.trip_id
    assert trip1.status == TripStatus.OFFERING
    offer1 = dispatch.get_offer(trip1.current_offer_id)  # type: ignore[arg-type]
    assert offer1.driver_id == "drv_fast", "Road ETA ranking must beat straight-line distance"

    # Test 3: Offer Timeout (15s) -> Releases drv_fast & Cascades to drv_same!
    clock.advance(15_001)
    # Late accept by drv_fast MUST fail!
    late_blocked = False
    try:
        dispatch.respond_to_offer(offer1.offer_id, "drv_fast", accept=True)
    except OfferExpiredError:
        late_blocked = True
    assert late_blocked

    # Expire & cascade -> or if respond_to_offer expired it, let's test explicit sweeper on a fresh ride!
    dispatch.ingest_driver_ping("drv_fast", GeoPoint(37.7780, -122.4210))  # refresh ping
    dispatch.ingest_driver_ping("drv_same", GeoPoint(37.7750, -122.4195))
    trip2 = dispatch.request_ride("rider_2", pickup, dropoff, idempotency_key="ride-2")
    offer2 = dispatch.get_offer(trip2.current_offer_id)  # type: ignore[arg-type]
    assert offer2.driver_id == "drv_fast"

    clock.advance(15_001)
    # Refresh drv_same ping before sweep so it isn't stale (>30s)
    dispatch.ingest_driver_ping("drv_same", GeoPoint(37.7750, -122.4195))
    cascaded = dispatch.expire_timed_out_offers()
    assert cascaded == 1
    assert trip2.status == TripStatus.OFFERING
    offer2_fallback = dispatch.get_offer(trip2.current_offer_id)  # type: ignore[arg-type]
    assert offer2_fallback.driver_id == "drv_same"

    # Accept, Start, Complete -> Driver becomes AVAILABLE again!
    dispatch.respond_to_offer(offer2_fallback.offer_id, "drv_same", accept=True)
    assert trip2.status == TripStatus.ACCEPTED
    dispatch.start_trip(trip2.trip_id)
    dispatch.complete_trip(trip2.trip_id)
    assert trip2.status == TripStatus.COMPLETED

    # Test 4: Stale Ping Eviction (>30s silence)
    clock.advance(35_000)
    trip_stale = dispatch.request_ride("rider_stale", pickup, dropoff, idempotency_key="ride-stale")
    assert trip_stale.status == TripStatus.NO_DRIVERS

    # Test 5: 20 Concurrent Riders Competing for 5 Fresh Drivers -> ZERO Double-Dispatch!
    live_dispatch = RideDispatchService(clock=SystemMonotonicClock())
    for i in range(5):
        live_dispatch.ingest_driver_ping(f"pool_drv_{i}", GeoPoint(37.7749 + i * 0.0005, -122.4194))

    barrier = threading.Barrier(20)
    offered_trips: List[Trip] = []
    t_lock = threading.Lock()

    def _rider(idx: int) -> None:
        barrier.wait()
        tr = live_dispatch.request_ride(f"r_{idx}", pickup, dropoff, idempotency_key=f"conc-{idx}")
        with t_lock:
            offered_trips.append(tr)

    threads = [threading.Thread(target=_rider, args=(i,)) for i in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    active_offers = [
        live_dispatch.get_offer(tr.current_offer_id)  # type: ignore[arg-type]
        for tr in offered_trips
        if tr.status == TripStatus.OFFERING and tr.current_offer_id is not None
    ]
    no_driver_trips = [tr for tr in offered_trips if tr.status == TripStatus.NO_DRIVERS]
    assigned_drivers = [o.driver_id for o in active_offers]

    assert len(active_offers) == 5, f"Expected 5 matched rides, got {len(active_offers)}"
    assert len(no_driver_trips) == 15
    assert len(set(assigned_drivers)) == 5, "Driver double-dispatched across riders!"

    print(
        "All Uber / Ola LLD tests passed "
        "(Incremental H3 Cell Migration, Road-ETA Ranking, 15s Offer Timeout & Cascade, "
        "Late-Accept Rejection, Stale Ping Eviction, and 20-Rider Zero Double-Dispatch Race)."
    )


if __name__ == "__main__":
    run_tests()
