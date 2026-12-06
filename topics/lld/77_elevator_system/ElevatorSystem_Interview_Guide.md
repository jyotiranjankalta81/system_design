# Multi-Elevator System — Low-Level Design Interview Guide

## 1. Clarifying Questions & Requirements

### Functional Requirements (FR)
1. **Multi-Elevator Fleet**: Manage multiple `ElevatorCar` units operating across configurable `[minFloor, maxFloor]` bounds.
2. **External & Internal Requests**: Support hall calls (`ExternalRequest(floor, Direction)`) and cabin destination buttons (`InternalRequest(elevatorId, destinationFloor)`).
3. **Elevator State Machine**: Model `IDLE`, `MOVING_UP`, `MOVING_DOWN`, and `MAINTENANCE` states cleanly.
4. **Pluggable Dispatch Strategy**: Support `ElevatorSchedulerStrategy` implementations (`ScanLookSchedulerStrategy`, `NearestIdleSchedulerStrategy`) swappable at runtime.
5. **Door & Safety Overload Handling**: Doors open upon arrival at a scheduled stop, close before moving, and refuse to close/move (`OVERLOAD_HOLD`) when `currentLoadKg > maxCapacityKg`.
6. **Maintenance Isolation**: Elevators in `MAINTENANCE` clear pending stops and are skipped by the dispatcher.

### Non-Functional Requirements (NFR)
- **Thread-Safe Request Dispatch & Stepping**: Concurrent passengers pressing hall/cabin buttons while the simulation clock steps elevators must not drop stops or corrupt `TreeSet` queues.
- **No Starvation / Directional Sweep**: LOOK/SCAN guarantees requests in one direction complete before reversing, avoiding oscillation.

### Core Invariants
1. **Bounds Safety**: No stop outside `[minFloor, maxFloor]` is ever accepted.
2. **Overload Safety**: An overloaded elevator (`currentLoadKg > maxCapacityKg`) MUST keep `doorState == OPEN` and MUST NOT change floors.
3. **Maintenance Isolation**: A `MAINTENANCE` elevator rejects new stops and is excluded from scheduling.
4. **Convergence**: Every accepted stop is eventually visited unless the car enters `MAINTENANCE`.

---

## 2. Core Entities & Diagrams

### Core Entities
- **`ElevatorCar`**: Owns `currentFloor`, `ElevatorState`, `DoorState`, `currentLoadKg`, `upStops` (`TreeSet` ascending), `downStops` (`TreeSet` descending), and a per-car `ReentrantLock`.
- **`ElevatorController`**: Routes `ExternalRequest` via `ElevatorSchedulerStrategy`, routes `InternalRequest` by `elevatorId`, and steps the fleet.
- **`ElevatorSnapshot`**: Immutable point-in-time DTO read by schedulers so selection logic never holds multiple car locks simultaneously.
- **`ExternalRequest` & `InternalRequest`**: Value objects representing hall and cabin button presses.

### Mermaid Class Diagram

```mermaid
classDiagram
    class ElevatorController {
        -List~ElevatorCar~ elevators
        -Map~Integer, ElevatorCar~ byId
        -ElevatorSchedulerStrategy schedulerStrategy
        +handleExternalRequest(ExternalRequest) int
        +handleInternalRequest(InternalRequest) void
        +stepAll() void
    }

    class ElevatorCar {
        -int id
        -int currentFloor
        -ElevatorState state
        -DoorState doorState
        -TreeSet~Integer~ upStops
        -TreeSet~Integer~ downStops
        -ReentrantLock lock
        +addStop(int) void
        +step() StepOutcome
        +getSnapshot() ElevatorSnapshot
    }

    class ElevatorSchedulerStrategy {
        <<interface>>
        +selectElevator(List~ElevatorCar~, ExternalRequest) Optional~ElevatorCar~
    }

    class ScanLookSchedulerStrategy
    class NearestIdleSchedulerStrategy
    class ElevatorSnapshot

    ElevatorController "1" *-- "many" ElevatorCar
    ElevatorController --> ElevatorSchedulerStrategy
    ElevatorSchedulerStrategy <|.. ScanLookSchedulerStrategy
    ElevatorSchedulerStrategy <|.. NearestIdleSchedulerStrategy
    ElevatorSchedulerStrategy ..> ElevatorSnapshot
```

### Elevator State Machine Diagram

```mermaid
stateDiagram-v2
    [*] --> IDLE : "init at initialFloor"
    IDLE --> MOVING_UP : "addStop(floor > currentFloor)"
    IDLE --> MOVING_DOWN : "addStop(floor < currentFloor)"
    MOVING_UP --> MOVING_DOWN : "upStops empty and downStops non-empty"
    MOVING_DOWN --> MOVING_UP : "downStops empty and upStops non-empty"
    MOVING_UP --> IDLE : "upStops empty and downStops empty"
    MOVING_DOWN --> IDLE : "downStops empty and upStops empty"
    IDLE --> MAINTENANCE : "enterMaintenance()"
    MOVING_UP --> MAINTENANCE : "enterMaintenance()"
    MOVING_DOWN --> MAINTENANCE : "enterMaintenance()"
    MAINTENANCE --> IDLE : "exitMaintenance()"
```

---

## 3. SOLID Principles & Design Patterns Applied

| Principle / Pattern | Concrete Mapping | Why It Matters |
|---|---|---|
| **Single Responsibility (SRP)** | `ElevatorCar` handles kinematics, doors, and stop queues; `ElevatorSchedulerStrategy` handles global car selection; `ElevatorController` coordinates routing. | Kinematics and scheduling evolve independently. |
| **Open/Closed (OCP)** | New dispatch policies (e.g., `DestinationDispatchStrategy`, `EnergyOptimalStrategy`) implement `ElevatorSchedulerStrategy` without modifying `ElevatorController`. | Zero ripple effect on existing fleet logic. |
| **Dependency Inversion (DIP)** | `ElevatorController` depends on `ElevatorSchedulerStrategy`, not concrete algorithms. | Allows runtime strategy swaps under load. |
| **Strategy Pattern** | `ScanLookSchedulerStrategy` vs `NearestIdleSchedulerStrategy`. | Separates LOOK directional cost scoring from nearest-idle heuristics. |
| **State Machine Pattern (Enum + Guarded Transitions)** | `ElevatorState` (`IDLE`, `MOVING_UP`, `MOVING_DOWN`, `MAINTENANCE`) and `DoorState` (`OPEN`, `CLOSED`) inside `ElevatorCar`. | Keeps directional transition invariants (`refreshDirectionAfterStopLocked`) localized and atomic under `car.lock`. |
| **Snapshot / Immutable DTO** | `ElevatorSnapshot` returned by `ElevatorCar.getSnapshot()`. | Schedulers inspect consistent state without leaking mutable `TreeSet` internals or holding locks across cars. |

---

## 4. Thread Safety, Concurrency & Deadlock Prevention

1. **Per-Elevator `ReentrantLock`**:
   - All mutations to `upStops`, `downStops`, `currentFloor`, `state`, `doorState`, and `currentLoadKg` happen under `car.lock`.
   - `TreeSet` is not thread-safe, so encapsulating both `upStops` and `downStops` behind `car.lock` ensures atomic insertion and direction initialization.
2. **Snapshot-Based Scheduling (Zero Multi-Lock Hold)**:
   - `ScanLookSchedulerStrategy` calls `car.getSnapshot()` on each elevator sequentially, acquiring and releasing **one lock at a time**.
   - Then `ElevatorController` calls `chosen.addStop(floor)`. Because no two car locks are ever held simultaneously, **deadlock is structurally impossible**.
3. **TOCTOU Retry on Concurrent Maintenance**:
   - Between reading `ElevatorSnapshot` and calling `chosen.addStop(...)`, another thread could put `chosen` into `MAINTENANCE`.
   - `ElevatorController.handleExternalRequest` catches `ElevatorUnavailableException` and retries selection (up to 3 attempts), gracefully failing over to another operational car.

---

## 5. Extensibility & Trade-offs

- **LOOK vs. SCAN**:
  - *Choice*: Implemented **LOOK** (reverses at highest/lowest requested stop rather than traveling all the way to `maxFloor`/`minFloor`), saving unnecessary empty travel.
  - *Trade-off*: In a building with continuous heavy traffic at the top floor, a pure SCAN/LOOK sweep prevents starvation because opposite-direction requests wait in the secondary `TreeSet` until the current sweep finishes.
- **Destination Dispatch (Future Extension)**:
  - Adding `ExternalRequest(sourceFloor, destinationFloor)` lets a `DestinationControlStrategy` cluster passengers with shared destinations into the same car before boarding.
- **Event-Driven Timer vs. Deterministic `step()`**:
  - Separating `step()` from a background `ScheduledExecutorService` keeps unit and stress tests fast and deterministic while supporting real-time ticking in production by scheduling `controller::stepAll` every 1 second.

---

## 6. Complexity & Interview Rapid-Fire Q&A

### Time & Space Complexity
- **Add Stop (`TreeSet.add`)**: $O(\log F)$ where $F$ is the number of floors in the building.
- **Schedule External Request**: $O(E)$ where $E$ is the number of elevators ($O(1)$ per snapshot).
- **Step Elevator (`TreeSet.remove(currentFloor)`)**: $O(\log F)$ per stop arrival, $O(1)$ on intermediate floors.
- **Space**: $O(E \cdot F)$ worst-case across all pending stop sets.

### Rapid-Fire Q&A
1. **Q: Why two `TreeSet`s (`upStops` ascending, `downStops` descending) instead of a single `PriorityQueue`?**
   - *A*: `TreeSet` deduplicates identical floor presses automatically (multiple passengers pressing floor 7 creates one stop) and gives ordered $O(\log F)$ traversal (`first()` / `last()`) without re-heapifying on direction reversal.
2. **Q: Why does `ScanLookSchedulerStrategy` read `ElevatorSnapshot` instead of locking all elevators?**
   - *A*: Locking all elevators during selection serializes the entire building and risks deadlocks if lock ordering varies. Snapshot reads take nanoseconds per car and retry on rare maintenance races.
3. **Q: How is door overload enforced?**
   - *A*: `setLoadKg` immediately opens the door if `load > maxCapacityKg`, and `step()` checks `currentLoadKg > maxCapacityKg` at the very top—returning `OVERLOAD_HOLD` before `doorState == OPEN` can transition to `CLOSED`.

---

## 7. Compile & Run

```bash
mkdir -p /tmp/lld_classes/77_elevator_system
javac -d /tmp/lld_classes/77_elevator_system /Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/77_elevator_system/ElevatorSystemDemo.java
java -cp /tmp/lld_classes/77_elevator_system ElevatorSystemDemo
```
