# Movie Ticket Booking System — Low-Level Design Interview Guide

## 1. Clarifying Questions & Requirements

### Functional Requirements (FR)
1. **Catalog & Hierarchy**: Support `City -> Theatre -> Screen -> Seat` and `Movie -> Show` mappings. A `Screen` defines immutable physical `Seat` layout (`SILVER`, `GOLD`, `PLATINUM`), while a `Show` instantiates per-show mutable inventory (`ShowSeatState`).
2. **Search**: Search shows by city and movie title substring, sorted by start time.
3. **Two-Phase Seat Booking**:
   - **Phase 1 (`holdSeats`)**: Atomically reserve one or more seats for a user with a configurable TTL (e.g., 5 minutes) and compute a price quote.
   - **Phase 2 (`confirmBooking`)**: Validate hold ownership and expiry, charge payment via `PaymentGateway`, and convert seats from `HELD` to `BOOKED`.
4. **Cancellation & Expiry**: Cancelling a confirmed booking refunds payment and releases seats (`AVAILABLE`). Expired holds release seats either lazily on next access or proactively via `expireStaleHolds()`.

### Non-Functional Requirements (NFR) & Core Invariants
- **Zero Double-Booking**: A seat in a given `Show` can never be concurrently held or booked by two different users.
- **All-or-Nothing Multi-Seat Hold**: Either all requested seats in a hold are acquired, or none are modified.
- **Deadlock Freedom**: Concurrent requests for overlapping seats in opposite orders (e.g., `[A2, A1]` vs `[A1, A2]`) must never deadlock.
- **Deterministic Testability**: Injectable `java.time.Clock` enables exact TTL boundary testing without `Thread.sleep`.

---

## 2. Core Entities & Diagrams

### Class Diagram
```mermaid
classDiagram
    class City {
        -String cityId
        -String name
    }
    class Theatre {
        -String theatreId
        -String name
        -City city
        -Map~String, Screen~ screens
    }
    class Screen {
        -String screenId
        -String name
        -Map~String, Seat~ seatsById
    }
    class Seat {
        -String seatId
        -String rowLabel
        -int seatNumber
        -SeatCategory category
    }
    class Movie {
        -String movieId
        -String title
        -Duration duration
    }
    class Show {
        -String showId
        -Movie movie
        -Theatre theatre
        -Screen screen
        -Instant startTime
        -Map~String, ShowSeatState~ seatStates
    }
    class ShowSeatState {
        -Seat seat
        -ReentrantLock lock
        -SeatStatus status
        -String activeHoldId
        -String bookingId
    }
    class SeatHold {
        -String holdId
        -String showId
        -String userId
        -List~String~ seatIds
        -Instant expiresAt
        -HoldStatus status
    }
    class Booking {
        -String bookingId
        -String showId
        -String userId
        -List~String~ seatIds
        -BigDecimal totalAmount
        -Payment payment
        -BookingStatus status
    }
    class Payment {
        -String paymentId
        -BigDecimal amount
        -PaymentStatus status
    }
    class PricingStrategy {
        <<interface>>
        +calculatePrice(Show, List~Seat~) BigDecimal
    }
    class PaymentGateway {
        <<interface>>
        +charge(String, String, BigDecimal, Instant) Payment
        +refund(Payment, Instant) void
    }
    class MovieTicketBookingService {
        -Clock clock
        -Duration holdTtl
        -PricingStrategy pricingStrategy
        -PaymentGateway paymentGateway
        +holdSeats(String, String, List~String~) SeatHold
        +confirmBooking(String, String) Booking
        +cancelBooking(String, String) void
        +expireStaleHolds() int
    }

    Theatre --> City
    Theatre "1" *-- "*" Screen
    Screen "1" *-- "*" Seat
    Show --> Movie
    Show --> Theatre
    Show --> Screen
    Show "1" *-- "*" ShowSeatState
    ShowSeatState --> Seat
    Booking --> Payment
    MovieTicketBookingService --> PricingStrategy
    MovieTicketBookingService --> PaymentGateway
    MovieTicketBookingService ..> Show
    MovieTicketBookingService ..> SeatHold
    MovieTicketBookingService ..> Booking
```

### SeatHold & ShowSeatState Lifecycle
```mermaid
stateDiagram-v2
    [*] --> AVAILABLE
    AVAILABLE --> HELD : "holdSeats (TTL starts)"
    HELD --> AVAILABLE : "TTL expired / payment declined"
    HELD --> BOOKED : "confirmBooking (payment OK)"
    BOOKED --> AVAILABLE : "cancelBooking (refunded)"
```

---

## 3. SOLID Principles & Design Patterns Applied

| Principle / Pattern | Concrete Mapping | Why It Matters |
|---|---|---|
| **Single Responsibility (SRP)** | `Screen`/`Seat` hold physical layout; `ShowSeatState` manages per-show locking & status; `MovieTicketBookingService` orchestrates workflow; `PaymentGateway` handles charging/refunding. | Layout is shared across shows without duplicating seat geometry or polluting `Seat` with mutable lock state. |
| **Open/Closed (OCP)** | `PricingStrategy` (`CategoryPricingStrategy`, swappable at runtime) | Adding surge pricing, matinee discounts, or loyalty multipliers requires zero changes to `MovieTicketBookingService`. |
| **Dependency Inversion (DIP)** | Service depends on `PricingStrategy`, `PaymentGateway`, and `Clock` abstractions. | Enables unit testing with `MutableClock` and `SimulatedPaymentGateway` without external HTTP or wall-clock flakiness. |
| **Two-Phase Locking / Reservation Pattern** | `holdSeats()` creates a `SeatHold` with `expiresAt`; `confirmBooking()` transitions `ACTIVE -> CONFIRMED` or rolls back to `AVAILABLE` on failure/expiry. | Prevents users from losing seats mid-checkout while bounding inventory lockup with TTL. |

---

## 4. Thread Safety, Concurrency & Deadlock Prevention

1. **Fine-Grained Per-Seat Locks (`ShowSeatState.lock`)**:
   - Instead of a coarse global lock or show-level lock (which serializes bookings for unrelated seats `A1` and `Z10`), each `(Show, Seat)` pair has its own `ReentrantLock`.
2. **Deadlock Prevention via Canonical Lock Ordering**:
   - Suppose Thread 1 requests `["B2", "A1"]` and Thread 2 requests `["A1", "B2"]`. If locks were acquired in caller order, a circular wait (`B2 -> A1` vs `A1 -> B2`) would deadlock.
   - `canonicalizeSeatIds` deduplicates and sorts `seatIds` lexicographically (`["A1", "B2"]`) before acquiring locks in ascending order and releasing in reverse order inside `finally`. By imposing a strict total order on lock acquisition, Coffman's circular-wait condition is eliminated.
3. **Dual Expiry Mechanism (Lazy + Proactive)**:
   - **Lazy**: During `holdSeats`, `confirmBooking`, and `getSeatAvailabilitySnapshot`, `reclaimIfExpired` checks `clock.instant()` under the seat lock and immediately reclaims expired `HELD` seats. Thus, an expired hold can never be confirmed even if a background sweeper has not run yet.
   - **Proactive**: `expireStaleHolds()` scans holds and reclaims stale inventory so memory/availability stays fresh when seats are idle.
4. **Atomic Rollback on Payment Failure**:
   - Inside `confirmBooking`, seat locks remain held while verifying hold validity; if `PaymentGateway.charge` returns `FAILED`, `releaseHoldSeatsUnderLock` immediately frees the seats and marks the hold `CANCELLED`. *(Note: In high-scale distributed systems, payment I/O is done outside DB locks using optimistic versioning + saga compensation; in single-node LLD, holding per-seat locks or transitioning to `CONFIRMING` state prevents concurrent races.)*

---

## 5. Extensibility & Trade-offs

- **In-Memory Locks vs Distributed Locks**: Single-JVM `ReentrantLock` gives sub-microsecond contention handling. Across multiple service instances, replace `ShowSeatState` lock with Redis Redlock / Lua lease or PostgreSQL `SELECT ... FOR UPDATE NOWAIT` + `version` column.
- **Holding Locks Across Payment I/O**: Holding seat locks during `paymentGateway.charge` keeps state transitions trivial and atomic, at the cost of blocking conflicting requests for the duration of the payment call. Mitigation: introduce a `PAYMENT_IN_PROGRESS` hold status and release locks during external RPC, then finalize via optimistic CAS on `Booking`.
- **Seat Suggestion / Best-Available**: Adding contiguous seat-block search is an $O(R \cdot C)$ scan over `ShowSeatState` rows without touching locking semantics.

---

## 6. Complexity & Interview Rapid-Fire Q&A

### Time & Space Complexity
- **`holdSeats` / `confirmBooking` / `cancelBooking`**: $O(K \log K)$ to sort $K$ requested seats + $O(K)$ lock acquisitions and state updates.
- **`searchShows`**: $O(S)$ over registered shows (indexed by `(cityId, movieId)` map in production for $O(1)$ lookup).
- **`expireStaleHolds`**: $O(H \cdot K)$ over tracked holds (a min-heap / `DelayQueue` keyed by `expiresAt` reduces this to $O(E \log H)$ for $E$ expired holds).
- **Space**: $O(\text{Shows} \times \text{SeatsPerScreen} + \text{Holds} + \text{Bookings})$.

### Rapid-Fire Q&A
1. **Why sort seat IDs before locking?**
   To break Coffman's circular-wait condition and guarantee deadlock freedom when concurrent users select overlapping seats in different click orders.
2. **What happens if a user clicks "Pay" at `expiresAt - 1ms` and payment takes `500ms`?**
   If checked before payment, the hold is valid; in distributed systems, a grace buffer (e.g., 30s) or an idempotent payment authorization + automatic refund if seat confirmation fails protects the user.
3. **Why is `ShowSeatState` separate from `Seat`?**
   `Seat` is immutable physical metadata owned by `Screen`; `ShowSeatState` is per-`Show` mutable inventory. One `Screen` hosts dozens of `Show`s simultaneously.
4. **How do you prevent duplicate bookings on double-clicks?**
   Accept an idempotency key on `confirmBooking(holdId, userId, idempotencyKey)` and persist the `Booking` keyed by it (and check `hold.getStatus() == CONFIRMED` under lock).

---

## 7. Compile & Run

```bash
mkdir -p /tmp/lld_classes/86_movie_ticket_booking
javac -d /tmp/lld_classes/86_movie_ticket_booking /Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/86_movie_ticket_booking/MovieTicketBookingSystem.java
java -cp /tmp/lld_classes/86_movie_ticket_booking MovieTicketBookingSystem
```
