# Hotel Reservation System — Low-Level Design Interview Guide

## 1. Clarifying Questions & Requirements

### Clarifying Questions to Ask the Interviewer
1. **Booking Granularity**: Are stays night-based (`[checkIn, checkOut)` half-open date intervals) or hour-based? *(Assume night-based `[checkIn, checkOut)` so checkout on June 5 allows another guest to check in on June 5.)*
2. **Scope of Inventory**: Single hotel or multi-hotel chain with multiple room types (`SINGLE`, `DOUBLE`, `DELUXE`, `SUITE`)? *(Support multi-hotel with per-hotel room inventory.)*
3. **Pricing & Add-Ons**: Should room pricing vary by weekend/season and support optional add-ons (breakfast, airport pickup, spa, extra bed)? *(Yes — Strategy for nightly rates + Decorator for add-ons.)*
4. **Cancellation & Refunds**: Are cancellations penalized based on days remaining before check-in? *(Yes — pluggable `CancellationPolicy`.)*
5. **Concurrency Model**: Must we prevent double-booking when concurrent requests target the same room and overlapping dates? *(Yes — per-room `ReentrantLock` with canonical lock ordering for multi-room bookings.)*

### Functional Requirements (FR)
- **FR1**: Register hotels and rooms (`RoomType`, base nightly rate, floor, room number).
- **FR2**: Search available rooms in a hotel for `[checkIn, checkOut)` filtered optionally by `RoomType`.
- **FR3**: Create atomic reservations with optional add-ons, producing an itemized `Invoice` with subtotal, tax, and total.
- **FR4**: Support multi-room group reservations atomically (all-or-nothing) without deadlocks.
- **FR5**: Support `checkIn`, `checkOut`, and `cancelReservation` lifecycle transitions with refund calculation.

### Non-Functional Requirements (NFR) & Core Invariants
- **No Double Booking Invariant**: For any room $R$, no two active reservations (`CONFIRMED` or `CHECKED_IN`) may have overlapping date ranges:
  $$\text{overlap}(A, B) \iff A.\text{checkIn} < B.\text{checkOut} \land B.\text{checkIn} < A.\text{checkOut}$$
- **Deadlock Freedom**: Multi-room bookings acquire per-room locks sorted strictly by `roomId`.
- **Financial Precision**: All monetary calculations use `BigDecimal` with `RoundingMode.HALF_UP`.

---

## 2. Core Entities, Class Diagram & State Machine

```mermaid
classDiagram
    class HotelReservationService {
        -Map~String, Hotel~ hotels
        -Map~String, Reservation~ reservations
        -RoomPricingStrategy pricingStrategy
        -CancellationPolicy cancellationPolicy
        +registerHotel(Hotel)
        +searchAvailableRooms(hotelId, DateRange, RoomType) List~Room~
        +bookRoom(hotelId, roomId, Guest, DateRange, List~AddOnType~) Reservation
        +bookRooms(hotelId, List~String~, Guest, DateRange, List~AddOnType~) List~Reservation~
        +cancelReservation(reservationId, LocalDate) Invoice
        +checkIn(reservationId)
        +checkOut(reservationId)
    }

    class Hotel {
        -String hotelId
        -String name
        -String city
        -Map~String, Room~ rooms
        +addRoom(Room)
        +findAvailableRooms(DateRange, RoomType) List~Room~
    }

    class Room {
        -String roomId
        -String roomNumber
        -RoomType roomType
        -BigDecimal basePricePerNight
        -RoomStatus status
        -ReentrantLock lock
        -List~Reservation~ reservations
        +isAvailableFor(DateRange) boolean
    }

    class Reservation {
        -String reservationId
        -String hotelId
        -String roomId
        -Guest guest
        -DateRange dateRange
        -ReservationStatus status
        -Invoice invoice
    }

    class BookingComponent {
        <<interface>>
        +getCost() BigDecimal
        +getLineItems() List~LineItem~
    }

    class BaseRoomStay {
        -Room room
        -DateRange dateRange
        -RoomPricingStrategy strategy
    }

    class AddOnDecorator {
        <<abstract>>
        #BookingComponent wrapped
    }

    class RoomPricingStrategy {
        <<interface>>
        +priceForNight(Room, LocalDate) BigDecimal
    }

    class CancellationPolicy {
        <<interface>>
        +calculateRefund(Reservation, LocalDate) BigDecimal
    }

    HotelReservationService --> Hotel
    HotelReservationService --> Reservation
    HotelReservationService --> RoomPricingStrategy
    HotelReservationService --> CancellationPolicy
    Hotel "1" *-- "many" Room
    Room "1" o-- "many" Reservation
    BookingComponent <|.. BaseRoomStay
    BookingComponent <|.. AddOnDecorator
    AddOnDecorator o-- BookingComponent
    Reservation *-- Invoice
```

### Reservation Lifecycle State Machine

```mermaid
stateDiagram-v2
    [*] --> CONFIRMED : "bookRoom (atomic lock check)"
    CONFIRMED --> CHECKED_IN : "checkIn()"
    CONFIRMED --> CANCELLED : "cancelReservation() -> refund policy"
    CHECKED_IN --> CHECKED_OUT : "checkOut()"
    CHECKED_OUT --> [*]
    CANCELLED --> [*]
```

---

## 3. SOLID Principles & Design Patterns Applied

| Principle / Pattern | Concrete Mapping | Why It Matters |
|---|---|---|
| **Strategy Pattern** | `RoomPricingStrategy` (`StandardPricingStrategy`, `WeekendAndSeasonalPricingStrategy`), `CancellationPolicy` (`TieredCancellationPolicy`) | Swap pricing rules (holidays, weekends, corporate rates) and refund tiers without touching `HotelReservationService`. |
| **Decorator Pattern** | `BookingComponent` -> `BaseRoomStay` wrapped by `BreakfastAddOn`, `AirportPickupAddOn`, `SpaAccessAddOn`, `ExtraBedAddOn` | Dynamically compose arbitrary combinations of per-night and flat-fee add-ons while preserving itemized `LineItem` breakdowns for the `Invoice`. |
| **Single Responsibility (SRP)** | `DateRange` handles interval validation/overlap; `Room` owns its reservation list and lock; `HotelReservationService` orchestrates bookings and lifecycle | Prevents a monolithic "God Service" class. |
| **Open/Closed (OCP)** | Adding a new `AddOnType` or `RoomPricingStrategy` requires zero changes to `Reservation` or `Room` | Clean extension points for business logic. |
| **Dependency Inversion (DIP)** | `HotelReservationService` depends on `RoomPricingStrategy` and `CancellationPolicy` interfaces | Enables deterministic unit testing and runtime policy injection. |

---

## 4. Thread Safety, Concurrency & Deadlock Prevention

1. **Per-Room `ReentrantLock`**:
   - Why not `synchronized(service)`? A global lock serializes bookings for Room 101 and Room 505, hurting throughput.
   - Each `Room` owns its own fair/non-fair `ReentrantLock`. Searching availability acquires each candidate room's lock briefly (read snapshot), and booking acquires the target `Room`'s lock for the entire check-overlap + price-compute + reserve critical section.
2. **Deadlock Prevention in Multi-Room Group Bookings (`bookRooms`)**:
   - If Thread A books `[R1, R2]` and Thread B books `[R2, R1]`, naive locking order causes a classic AB-BA deadlock.
   - `bookRooms` deduplicates and sorts `Room` references canonically by `roomId` (`Comparator.comparing(Room::getRoomId)`) before acquiring locks in sequence, and unlocks in reverse order inside a `finally` block.
   - All-or-nothing atomicity: availability of **all** requested rooms is verified while holding **all** their locks before any `Reservation` is committed.
3. **Cancellation Race Safety**:
   - `cancelReservation` acquires `room.getLock()` before transitioning `CONFIRMED -> CANCELLED`, ensuring a concurrent `checkIn` or overlapping re-book observes consistent state.

---

## 5. Extensibility & Trade-offs

| Decision | Chosen Approach | Alternative | Trade-off |
|---|---|---|---|
| **Availability Index** | Per-room `List<Reservation>` scanned under `roomLock` | Interval Tree / `TreeMap<LocalDate, Reservation>` | List scan is $O(R)$ per room (tiny in practice: typically < 100 active future bookings per room) and trivial to maintain; a `TreeMap` by `checkIn` gives $O(\log R)$ overlap checks for multi-year horizons. |
| **Lock Granularity** | Per-room `ReentrantLock` | Optimistic CAS / DB unique exclusion constraint | In-memory per-room lock avoids retry storms under high contention on popular rooms; in a distributed DB deployment, pair with PostgreSQL `EXCLUDE USING gist` or versioned inventory rows (`room_night_inventory`). |
| **Pricing Composition** | Decorator (`BookingComponent`) | Flat `List<AddOn>` summed in a loop | Decorator showcases OOP composition cleanly and supports nested discount/tax decorators if needed later. |

---

## 6. Complexity Analysis & Interview Rapid-Fire Q&A

- **Time Complexity**:
  - `bookRoom`: $O(R_{\text{room}} + N_{\text{nights}} + A)$ where $R_{\text{room}}$ is active reservations on that room, $N_{\text{nights}}$ is stay length, $A$ is add-ons.
  - `bookRooms` ($k$ rooms): $O(k \log k + k \cdot (R_{\text{room}} + N_{\text{nights}}))$.
  - `searchAvailableRooms`: $O(M \cdot R_{\text{avg}})$ across $M$ rooms in the hotel.
- **Space Complexity**: $O(H + M + B)$ for hotels, rooms, and reservations.

### Rapid-Fire Q&A
- **Q1: Why half-open `[checkIn, checkOut)` intervals?**  
  *A:* Guest A checking out on `2026-06-05` leaves before afternoon check-in; Guest B checking in on `2026-06-05` has no conflict because `A.checkOut == B.checkIn` evaluates `A.checkIn < B.checkOut && B.checkIn < A.checkOut` to `false`.
- **Q2: How would you scale this to millions of rooms across multiple app servers?**  
  *A:* Partition by `hotelId` / `roomId` in a relational DB with a `room_nightly_locks (room_id, stay_date)` table having a composite primary key `(room_id, stay_date)` — inserting one row per night inside a DB transaction guarantees zero double-booking across distributed nodes.
- **Q3: What if a guest modifies dates on an existing reservation?**  
  *A:* Acquire `roomLock`, temporarily exclude the existing reservation's own ID during the overlap check, recompute the `Invoice` delta, and update atomically.

---

## 7. Compile & Run

```bash
mkdir -p /tmp/lld_classes/91_hotel_reservation
javac -d /tmp/lld_classes/91_hotel_reservation /Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/91_hotel_reservation/HotelReservationSystem.java
java -cp /tmp/lld_classes/91_hotel_reservation HotelReservationSystem
```
