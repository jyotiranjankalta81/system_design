# Vending Machine — Low-Level Design Interview Guide

## 1. Clarifying Questions & Requirements

### Functional Requirements (FR)
1. **Inventory & Shelves**: Support multiple `ItemShelf` slots identified by alphanumeric codes (`A1`, `B1`), each holding an `Item` (name, price in integer cents) and quantity.
2. **Denominations & Escrow**: Accept coins and notes (`Denomination` enum in cents) into a temporary escrow before commitment.
3. **State-Driven Workflow**: Enforce strict lifecycle transitions (`IDLE` -> `HAS_MONEY` -> `DISPENSING` -> `IDLE` or `OUT_OF_STOCK`).
4. **Exact Change Making with Rollback**: Verify that `CashRegister + escrow` can produce exact change *before* dispensing. If not, reject selection (`InsufficientChangeException`) and allow full escrow refund (`cancelAndRefund`).
5. **Restocking & Cash Loading**: Allow operator restocking (which transitions `OUT_OF_STOCK` -> `IDLE`) and cash float replenishment.

### Non-Functional Requirements (NFR)
- **Thread Safety**: Concurrent callers attempting to buy the last item must serialize via `ReentrantLock` so stock never goes negative and cash accounting stays exact.
- **Zero Floating-Point Drift**: Represent all monetary values as integer cents (`int`).
- **Optimality of Change**: Handle non-canonical denomination sets where a naive greedy algorithm fails.

### Core Invariants
1. **Inventory Non-Negativity**: `ItemShelf.quantity >= 0` at all times.
2. **Cash Conservation**: `register_after = register_before + paid - change` for every committed purchase; cancelled or failed purchases alter neither `CashRegister` nor `ItemShelf`.
3. **State-Operation Integrity**: Dispensing cannot occur without sufficient funds and a valid precomputed change plan; money cannot be inserted when `OUT_OF_STOCK` or `DISPENSING`.

---

## 2. Core Entities & Diagrams

### Core Entities
- **`VendingMachine`**: Context holding `ReentrantLock`, `Inventory`, `CashRegister`, `escrow`, and current `VendingState`.
- **`VendingState` (`IdleState`, `HasMoneyState`, `DispensingState`, `OutOfStockState`)**: Encapsulates valid actions per state.
- **`Inventory` & `ItemShelf` & `Item`**: Slot catalog and quantity management.
- **`CashRegister` & `BoundedChangeMaker`**: Tracks available denomination counts and computes minimum-coin change using bounded dynamic programming.
- **`DispenseResult`**: Immutable receipt containing dispensed `Item`, change denomination breakdown, and total change cents.

### Mermaid Class Diagram

```mermaid
classDiagram
    class VendingMachine {
        -ReentrantLock lock
        -Inventory inventory
        -CashRegister cashRegister
        -EnumMap~Denomination, Integer~ escrow
        -VendingState currentState
        +insertDenomination(Denomination) void
        +selectItem(String) void
        +dispense() DispenseResult
        +purchaseAtomically(String, List~Denomination~) DispenseResult
        +cancelAndRefund() Map~Denomination, Integer~
    }

    class VendingState {
        <<interface>>
        +getName() StateName
        +insertDenomination(VendingMachine, Denomination) void
        +selectItem(VendingMachine, String) void
        +dispense(VendingMachine) DispenseResult
        +cancelAndRefund(VendingMachine) Map~Denomination, Integer~
    }

    class IdleState
    class HasMoneyState
    class DispensingState
    class OutOfStockState

    class Inventory {
        -Map~String, ItemShelf~ shelves
        +getShelf(String) ItemShelf
        +hasAnyStock() boolean
    }

    class ItemShelf {
        -String code
        -Item item
        -int quantity
    }

    class CashRegister {
        -EnumMap~Denomination, Integer~ counts
        +snapshotWith(Map) Map
        +deductAll(Map) void
    }

    class BoundedChangeMaker {
        +computeChange(int, Map) Optional~Map~
    }

    VendingMachine *-- Inventory
    VendingMachine *-- CashRegister
    VendingMachine --> VendingState
    VendingState <|.. IdleState
    VendingState <|.. HasMoneyState
    VendingState <|.. DispensingState
    VendingState <|.. OutOfStockState
    Inventory "1" *-- "many" ItemShelf
    HasMoneyState ..> BoundedChangeMaker
```

### State Machine Diagram

```mermaid
stateDiagram-v2
    [*] --> OUT_OF_STOCK : "empty machine"
    OUT_OF_STOCK --> IDLE : "addShelf or restock with qty > 0"
    IDLE --> HAS_MONEY : "insertDenomination"
    HAS_MONEY --> HAS_MONEY : "insertDenomination (accumulate)"
    HAS_MONEY --> IDLE : "cancelAndRefund (stock > 0)"
    HAS_MONEY --> DISPENSING : "selectItem (funds >= price and change plan exists)"
    DISPENSING --> IDLE : "dispense (stock > 0)"
    DISPENSING --> OUT_OF_STOCK : "dispense (last item sold)"
```

---

## 3. SOLID Principles & Design Patterns Applied

| Principle / Pattern | Concrete Mapping | Why It Matters |
|---|---|---|
| **Single Responsibility (SRP)** | `BoundedChangeMaker` only solves bounded coin-change; `CashRegister` tracks physical note/coin inventory; `VendingState` implementations govern transitions. | Change-making algorithm can be swapped without touching state transitions. |
| **Open/Closed (OCP)** | Adding a `MaintenanceState` or promotional `DiscountState` only requires implementing `VendingState`. | Existing states remain untouched. |
| **Liskov Substitution (LSP)** | Every `VendingState` honors the same contract (`IdleState`, `HasMoneyState`, `DispensingState`, `OutOfStockState`). | `VendingMachine` delegates blindly to `currentState`. |
| **State Pattern** | `VendingState` hierarchy replaces fragile nested `if/else` state flags across every public method. | Eliminates illegal transition bugs (e.g., inserting coins mid-dispense). |

---

## 4. Thread Safety, Concurrency & Deadlock Prevention

1. **Single Coarse Machine Lock (`VendingMachine.lock`)**:
   - A physical vending machine serves one customer interaction at a time. Guarding all state, inventory, escrow, and cash register mutations with one `ReentrantLock` is both domain-accurate and deadlock-free (no lock ordering cycles exist).
2. **Atomic Multi-Step Purchase (`purchaseAtomically`)**:
   - Under concurrent threads, calling `insert -> select -> dispense` as separate unlocked calls would allow Thread B to interleave after Thread A inserts money!
   - `purchaseAtomically` holds `machineLock` across the entire `insert -> select -> dispense` pipeline and automatically rolls back `escrow` in `catch` if stock ran out or change failed.
3. **Two-Phase Commit for Change**:
   - Phase 1 (`HasMoneyState.selectItem`): Computes `pendingChangePlan` against `cashRegister.snapshotWith(escrow)` *without* mutating `cashRegister` or `shelf`.
   - Phase 2 (`DispensingState.dispense`): Atomically commits escrow into `cashRegister`, deducts `pendingChangePlan`, and decrements `shelf`.

---

## 5. Extensibility & Trade-offs

- **Bounded Dynamic Programming vs. Greedy Change-Making**:
  - *Greedy failure case*: Suppose `change = 60` cents and register has `{25: 1, 20: 3}`. Greedy picks `25` and fails on the remaining `35` cents. Bounded DP finds `{20: 3}` cleanly.
  - *Trade-off*: DP runs in $O(\text{targetCents} \times \sum \text{coinCounts})$. For small machine change amounts (e.g., $\le 2000$ cents, capped per-denomination count $\le \text{targetCents} / \text{denomValue}$), this runs in microseconds; for huge cash values, binary splitting of coin counts reduces the inner loop from $O(\text{count})$ to $O(\log \text{count})$.
- **Wait-Free Read Queries vs. Locked Queries**:
  - Status getters acquire `lock` briefly to present a consistent point-in-time view (`getRegisterTotalCents`, `getTotalItemsRemaining`).

---

## 6. Complexity & Interview Rapid-Fire Q&A

### Time & Space Complexity
- **Insert / Cancel / Restock**: $O(D)$ where $D = 6$ denominations.
- **Select Item (`BoundedChangeMaker`)**: $O(T \cdot \sum \min(c_i, \lfloor T / v_i \rfloor))$ time and $O(T)$ space, where $T$ is `changeNeeded` in cents.
- **Dispense**: $O(D)$ time, $O(1)$ space.

### Rapid-Fire Q&A
1. **Q: Why combine `escrow` with `cashRegister` inside `snapshotWith` when planning change?**
   - *A*: If a user inserts two quarters and a dime for a 35c item, the machine can use one of the user's own quarters as part of the 25c change if needed—without committing the escrow prematurely if change still fails.
2. **Q: Why does `new EnumMap<>(Collections.emptyMap())` fail in Java?**
   - *A*: `EnumMap(Map)` needs at least one key to reflectively extract the `Enum` class when given a generic `Map`. Always construct `new EnumMap<>(Denomination.class)` and call `putAll`.
3. **Q: How do you prevent interleaving when 12 threads buy concurrently?**
   - *A*: `purchaseAtomically` holds `VendingMachine.lock` across insert, select, and dispense, ensuring one thread's coins cannot be hijacked by another thread's selection.

---

## 7. Compile & Run

```bash
mkdir -p /tmp/lld_classes/78_vending_machine
javac -d /tmp/lld_classes/78_vending_machine /Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/78_vending_machine/VendingMachineDemo.java
java -cp /tmp/lld_classes/78_vending_machine VendingMachineDemo
```
