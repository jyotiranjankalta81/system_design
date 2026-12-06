# Multi-Floor Parking Lot — Low-Level Design Interview Guide

## 1. Clarifying Questions & Requirements

### Functional Requirements (FR)
1. **Multi-Floor & Multi-Spot Topology**: Support multiple `ParkingFloor` levels, each containing heterogeneous `ParkingSpot` types (`MOTORCYCLE`, `COMPACT`, `LARGE`, `ELECTRIC`).
2. **Vehicle Hierarchy & Compatibility**: Support `Motorcycle`, `Car`, `Truck`, and `ElectricCar`. Smaller vehicles may upgrade to larger spots when preferred spots are full, while trucks require `LARGE` spots.
3. **Multi-Gate Entry & Exit**: Multiple `EntryGate` and `ExitGate` terminals operate concurrently on different floors.
4. **Pluggable Spot Allocation**: Support runtime-swappable `SpotAllocationStrategy` implementations (`NearestFirstAllocationStrategy`, `BestFitAllocationStrategy`).
5. **Pluggable Pricing + EV Charging Add-on**: Support `HourlyPricingStrategy`, `FlatPlusHourlyPricingStrategy`, and an `EVChargingAddonPricingStrategy` decorator for EVs using charging spots.
6. **Live Availability & Ticket Lifecycle**: Track per-floor/per-type spot availability in real time and prevent duplicate entry or double payment of the same ticket.

### Non-Functional Requirements (NFR)
- **Thread Safety Under Concurrent Gates**: Two vehicles entering simultaneously through different gates must never reserve the same `ParkingSpot`.
- **Low Contention**: Avoid a single coarse global lock across the entire lot; use spot-level locking and lock-free atomic counters.
- **Testability**: Inject `java.time.Clock` so fee calculations are deterministic without `Thread.sleep`.

### Core Invariants
1. **Mutual Exclusion on Spots**: At any instant, a `ParkingSpot` holds at most one `Vehicle`.
2. **Single Active Ticket per License Plate**: A vehicle already inside the lot cannot obtain a second active ticket until it exits.
3. **Idempotent / Atomic Exit**: A `ParkingTicket` can transition from `ACTIVE` to `PAID` at most once; spot release and counter increment occur atomically with payment verification.
4. **Counter Consistency**: Sum of available spots across floors equals `totalSpots - activeTickets`.

---

## 2. Core Entities & Diagrams

### Core Entities
- **`Vehicle` (`Motorcycle`, `Car`, `Truck`, `ElectricCar`) + `VehicleFactory`**: Encapsulates vehicle type, normalized license plate, and EV charging preference.
- **`ParkingSpot`**: Leaf resource with `spotId`, `floorNumber`, `distanceFromEntrance`, `SpotType`, charger flag, and a per-spot `ReentrantLock`.
- **`ParkingFloor`**: Groups spots on a floor and maintains `EnumMap<SpotType, AtomicInteger>` availability counters.
- **`ParkingTicket` & `Receipt`**: Ticket tracks entry timestamp, assigned spot, charging flag, and `TicketStatus` (`ACTIVE` -> `PAID`), guarded by a per-ticket `ReentrantLock`.
- **`EntryGate` & `ExitGate`**: Gate facades delegating to `ParkingLot`.
- **`ParkingLot`**: Coordinates admission, active-plate uniqueness, spot allocation, exit settlement, and strategy injection.

### Mermaid Class Diagram

```mermaid
classDiagram
    class ParkingLot {
        -String name
        -List~ParkingFloor~ floors
        -Map~String, ParkingTicket~ tickets
        -Map~String, String~ activePlateToTicket
        -SpotAllocationStrategy allocationStrategy
        -PricingStrategy pricingStrategy
        +admitVehicle(Vehicle, String, int) ParkingTicket
        +quoteFee(String) BigDecimal
        +exitVehicle(String, String, BigDecimal) Receipt
    }

    class ParkingFloor {
        -int floorNumber
        -List~ParkingSpot~ spots
        -EnumMap~SpotType, AtomicInteger~ availableCounts
        +getAvailableCount(SpotType) int
    }

    class ParkingSpot {
        -String spotId
        -int floorNumber
        -int distanceFromEntrance
        -SpotType spotType
        -ReentrantLock lock
        +tryOccupy(Vehicle) boolean
        +vacate() Vehicle
    }

    class Vehicle {
        <<abstract>>
        -String licensePlate
        -VehicleType type
    }

    class VehicleFactory {
        +create(VehicleType, String) Vehicle
    }

    class SpotAllocationStrategy {
        <<interface>>
        +allocateSpot(List~ParkingFloor~, Vehicle, int) Optional~ParkingSpot~
    }

    class NearestFirstAllocationStrategy
    class BestFitAllocationStrategy

    class PricingStrategy {
        <<interface>>
        +calculateFee(ParkingTicket, Instant) BigDecimal
    }

    class HourlyPricingStrategy
    class FlatPlusHourlyPricingStrategy
    class EVChargingAddonPricingStrategy {
        -PricingStrategy baseStrategy
    }

    class EntryGate {
        -String gateId
        -int floorNumber
        +enter(Vehicle) ParkingTicket
    }

    class ExitGate {
        -String gateId
        +quote(String) BigDecimal
        +exit(String, BigDecimal) Receipt
    }

    ParkingLot "1" *-- "many" ParkingFloor
    ParkingFloor "1" *-- "many" ParkingSpot
    ParkingLot --> SpotAllocationStrategy
    ParkingLot --> PricingStrategy
    SpotAllocationStrategy <|.. NearestFirstAllocationStrategy
    SpotAllocationStrategy <|.. BestFitAllocationStrategy
    PricingStrategy <|.. HourlyPricingStrategy
    PricingStrategy <|.. FlatPlusHourlyPricingStrategy
    PricingStrategy <|.. EVChargingAddonPricingStrategy
    EVChargingAddonPricingStrategy o-- PricingStrategy
    EntryGate --> ParkingLot
    ExitGate --> ParkingLot
    VehicleFactory ..> Vehicle
```

### Ticket Lifecycle State Diagram

```mermaid
stateDiagram-v2
    [*] --> ACTIVE : "admitVehicle (spot reserved)"
    ACTIVE --> ACTIVE : "quoteFee (read-only)"
    ACTIVE --> PAID : "exitVehicle (payment >= fee, spot vacated)"
    PAID --> [*] : "Receipt issued"
```

---

## 3. SOLID Principles & Design Patterns Applied

| Principle / Pattern | Concrete Mapping | Why It Matters |
|---|---|---|
| **Single Responsibility (SRP)** | `ParkingSpot` manages physical occupancy; `ParkingFloor` tracks floor counters; `PricingStrategy` computes fees; `EntryGate`/`ExitGate` act as terminal facades. | Changes to tariff rules do not touch spot locking or gate orchestration. |
| **Open/Closed (OCP)** | New allocation algorithms implement `SpotAllocationStrategy`; new fee models implement `PricingStrategy` or wrap an existing one. | Zero modification to `ParkingLot.admitVehicle` or `exitVehicle`. |
| **Liskov Substitution (LSP)** | `Motorcycle`, `Car`, `Truck`, and `ElectricCar` are all substitutable for `Vehicle` across gates and strategies. | Gate workflows remain type-agnostic. |
| **Interface Segregation (ISP)** | `SpotAllocationStrategy` and `PricingStrategy` are focused single-method interfaces. | Allocation strategies need not know anything about billing or `Clock`. |
| **Dependency Inversion (DIP)** | `ParkingLot` depends on `SpotAllocationStrategy`, `PricingStrategy`, and `java.time.Clock` abstractions. | Enables runtime strategy swapping and deterministic clock-based testing. |
| **Strategy Pattern** | `NearestFirstAllocationStrategy`, `BestFitAllocationStrategy`, `HourlyPricingStrategy`, `FlatPlusHourlyPricingStrategy`. | Decouples placement and pricing policies from core lot state. |
| **Decorator Pattern** | `EVChargingAddonPricingStrategy` wraps any `PricingStrategy` and adds flat + hourly EV charging fees when `ticket.isChargingSession()` is true. | Avoids class explosion (e.g., `HourlyWithEV`, `FlatPlusHourlyWithEV`). |
| **Simple Factory Pattern** | `VehicleFactory.create(VehicleType, String)` | Centralizes vehicle instantiation and subtype defaults. |

---

## 4. Thread Safety, Concurrency & Deadlock Prevention

1. **Per-Spot Fine-Grained Locking (`ParkingSpot.lock`)**:
   - Allocation strategies scan candidate spots without holding a global lock and attempt optimistic reservation via `candidate.tryOccupy(vehicle)`.
   - Inside `tryOccupy`, `ParkingSpot` acquires its own `ReentrantLock`, verifies `parkedVehicle == null`, assigns the vehicle, and unlocks immediately. If another gate thread won the race, `tryOccupy` returns `false` and the strategy tries the next candidate.
2. **Duplicate Plate Guard (`activePlateToTicket` `ConcurrentHashMap`)**:
   - `admitVehicle` atomically inserts `(plate, "PENDING-" + uuid)` via `putIfAbsent`.
   - If allocation fails (`ParkingLotFullException`), the pending marker is cleaned up with `remove(plate, pendingMarker)` so it never clobbers another thread's entry.
3. **Per-Ticket Exit Serialization (`ParkingTicket.stateLock`)**:
   - Concurrent `exitVehicle` calls on the same `ticketId` (e.g., user scans ticket at two exit kiosks simultaneously) serialize on `ticket.getStateLock()`. Only the first succeeds; the second observes `TicketStatus.PAID` and throws `InvalidTicketException`.
4. **Deadlock Prevention**:
   - A thread holds **at most one** `ParkingSpot.lock` at a time during entry.
   - During exit, lock acquisition follows a strict single-direction order: `ticket.stateLock` -> `spot.lock` (never `spot.lock` -> `ticket.stateLock`), eliminating circular wait.

---

## 5. Extensibility & Trade-offs

- **Optimistic Candidate Scan vs. PriorityBlockingQueue per Floor**:
  - *Current approach*: Scanning spot list + sorting candidates takes $O(S \log S)$ per entry, which is negligible for a parking lot ($S \le 10,000$) and makes dynamic strategy swapping (`NearestFirst` <-> `BestFit`) trivial without rebuilding multiple priority heaps.
  - *Trade-off*: For mega-airports with 50,000+ spots and high arrival bursts, maintaining per-`(Floor, SpotType)` min-heaps ordered by distance (protected by a lock or `ConcurrentSkipListSet`) reduces allocation to $O(\log S)$ at the cost of extra index synchronization when swapping strategies.
- **Real-Time Availability Counters (`AtomicInteger`)**:
  - Counters may lag by a microsecond between `tryOccupy` and `decrementAvailable`, which is acceptable for display boards while `tryOccupy` remains the single source of truth.
- **Distributed Multi-Node Extension**:
  - In a multi-node deployment behind a load balancer, replace in-memory `ReentrantLock` with PostgreSQL `SELECT ... FOR UPDATE SKIP LOCKED` on the `parking_spot` table or Redis Lua reservation leases.

---

## 6. Complexity & Interview Rapid-Fire Q&A

### Time & Space Complexity
- **Admit Vehicle (`NearestFirst` / `BestFit`)**: $O(S \log S)$ worst-case where $S$ is total spots (sorting compatible free spots), $O(1)$ space overhead per spot beyond candidate list ($O(S)$).
- **Exit Vehicle**: $O(1)$ lookup via `ConcurrentHashMap<String, ParkingTicket>` + $O(1)$ spot vacate and counter increment.
- **Available Spot Query**: $O(F)$ where $F$ is number of floors (using `AtomicInteger` counters).

### Rapid-Fire Q&A
1. **Q: How do you prevent two gates from assigning the same spot at the exact same millisecond?**
   - *A*: `ParkingSpot.tryOccupy(vehicle)` acquires the spot's `ReentrantLock`, checks `parkedVehicle == null`, and claims it atomically. If a concurrent thread wins, `tryOccupy` returns `false` and the allocation loop moves to the next candidate spot.
2. **Q: What happens if `ParkingLot` throws `ParkingLotFullException` after inserting into `activePlateToTicket`?**
   - *A*: A `try/catch` block removes the exact `pendingMarker` via `activePlateToTicket.remove(plate, pendingMarker)` so the plate is not permanently blocked from re-entering when a spot frees up.
3. **Q: Why use `EVChargingAddonPricingStrategy` as a Decorator instead of subclassing `HourlyPricingStrategy`?**
   - *A*: Composition lets EV charging fees stack cleanly on top of *any* base pricing rule (`Hourly`, `FlatPlusHourly`, weekend surge) without duplicating base tariff logic.
4. **Q: How do you ensure pricing tests are deterministic without `Thread.sleep`?**
   - *A*: Inject `java.time.Clock` into `ParkingLot`. Tests pass a `MutableClock` and call `clock.advance(...)` to verify exact minute-to-hour ceiling rounding.

---

## 7. Compile & Run

```bash
mkdir -p /tmp/lld_classes/76_parking_lot
javac -d /tmp/lld_classes/76_parking_lot /Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/76_parking_lot/ParkingLotSystem.java
java -cp /tmp/lld_classes/76_parking_lot ParkingLotSystem
```
