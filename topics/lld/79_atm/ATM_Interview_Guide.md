# ATM System — Low-Level Design Interview Guide

## 1. Clarifying Questions & Requirements

### Functional Requirements (FR)
1. **Session & Authentication State Machine**: Enforce strict card session states: `IDLE` -> `CARD_INSERTED` -> `AUTHENTICATED` -> `TRANSACTION` -> `AUTHENTICATED` -> `IDLE`.
2. **PIN Verification & Lockout**: Lock the `Card` permanently after `N` (e.g., 3) consecutive invalid PIN attempts and reset the ATM session to `IDLE`.
3. **Banking Operations**: Support Balance Inquiry, Cash Withdrawal, Cash Deposit, and Account-to-Account Transfer.
4. **Denomination Dispensing Chain**: Dispense cash using `$100 -> $50 -> $20 -> $10` notes via Chain of Responsibility, cascading or backtracking across note denominations when higher notes are depleted.
5. **Atomic Failure Rollback**: If physical cash dispensing fails (insufficient notes, non-dispensable amount, or hardware jam), roll back the account debit atomically.

### Non-Functional Requirements (NFR)
- **Thread-Safe Banking & Concurrent Transfers**: Multiple ATMs and transfer threads operating on shared accounts must never deadlock or lose funds.
- **Compensating Rollback**: Avoid partial failure states where a user's balance drops without receiving cash.

### Core Invariants
1. **Conservation of Money**: Across all concurrent transfers and withdrawals, $\sum \text{accountBalances} = \text{initialTotal} + \text{deposits} - \text{successfulWithdrawals}$.
2. **Account Non-Negativity**: Account balance never drops below `0`.
3. **Lockout Permanence**: Once `Card.locked == true`, no subsequent PIN attempt or card insertion succeeds.
4. **Dispenser Note Consistency**: `CashDispenserChain` deducts notes only when the entire requested amount can be satisfied cleanly.

---

## 2. Core Entities & Diagrams

### Core Entities
- **`ATM`**: Context holding `atmLock`, `BankService`, `CashDispenserChain`, active `Card`, `pendingRequest`, and current `ATMState`.
- **`ATMState` (`IdleState`, `CardInsertedState`, `AuthenticatedState`, `TransactionState`)**: Enforces valid state transitions.
- **`CashDispenserHandler` / `NoteDispenser` / `CashDispenserChain`**: Chain of Responsibility from `$100` down to `$10` with backtracking (`take = maxUsable .. 0`) so combinations like `$60 = 3x$20` succeed even when a `$50` is present without `$10`s!
- **`BankService`, `Account`, `Card`**: Core banking registry, per-account locks, canonical transfer locking, and per-card PIN lockout.

### Mermaid Class Diagram

```mermaid
classDiagram
    class ATM {
        -String atmId
        -BankService bankService
        -CashDispenserChain dispenserChain
        -ATMState currentState
        +insertCard(Card) void
        +enterPin(String) void
        +selectTransaction(TransactionRequest) void
        +executeTransaction() TransactionResult
        +ejectCard() Card
    }

    class ATMState {
        <<interface>>
        +getName() StateName
        +insertCard(ATM, Card) void
        +enterPin(ATM, String) void
        +selectTransaction(ATM, TransactionRequest) void
        +executeTransaction(ATM) TransactionResult
        +ejectCard(ATM) Card
    }

    class IdleState
    class CardInsertedState
    class AuthenticatedState
    class TransactionState

    class CashDispenserChain {
        -ReentrantLock lock
        -CashDispenserHandler head
        +dispenseCash(int) Map~NoteDenomination, Integer~
    }

    class CashDispenserHandler {
        <<abstract>>
        -CashDispenserHandler next
        #canSatisfy(int, Map) boolean
    }

    class NoteDispenser {
        -NoteDenomination denomination
        -int noteCount
    }

    class BankService {
        -Map~String, Account~ accounts
        -Map~String, Card~ cards
        +transfer(String, String, long) void
    }

    class Account {
        -String accountId
        -long balance
        -ReentrantLock lock
    }

    ATM --> ATMState
    ATM --> BankService
    ATM --> CashDispenserChain
    ATMState <|.. IdleState
    ATMState <|.. CardInsertedState
    ATMState <|.. AuthenticatedState
    ATMState <|.. TransactionState
    CashDispenserChain *-- CashDispenserHandler
    CashDispenserHandler <|-- NoteDispenser
    BankService "1" *-- "many" Account
```

### ATM Session State Diagram

```mermaid
stateDiagram-v2
    [*] --> IDLE
    IDLE --> CARD_INSERTED : "insertCard (card not locked)"
    CARD_INSERTED --> IDLE : "ejectCard or max failed PINs (lock card)"
    CARD_INSERTED --> AUTHENTICATED : "enterPin (valid)"
    AUTHENTICATED --> TRANSACTION : "selectTransaction"
    TRANSACTION --> AUTHENTICATED : "executeTransaction (commit or rollback)"
    AUTHENTICATED --> IDLE : "ejectCard"
```

---

## 3. SOLID Principles & Design Patterns Applied

| Principle / Pattern | Concrete Mapping | Why It Matters |
|---|---|---|
| **Single Responsibility (SRP)** | `Card` owns PIN verification & lockout; `Account` owns balance locking; `CashDispenserChain` owns note inventory & breakdown; `ATMState` owns UI/terminal workflow. | Banking rules and hardware dispenser rules stay cleanly decoupled. |
| **Open/Closed (OCP)** | Adding `$5` or `$200` notes only adds another `NoteDispenser` node to `CashDispenserChain`. | Zero changes to `ATM` or `TransactionState`. |
| **State Pattern** | `IdleState`, `CardInsertedState`, `AuthenticatedState`, `TransactionState`. | Prevents unauthenticated withdrawals or mid-transaction card ejection. |
| **Chain of Responsibility** | `NoteDispenser($100) -> NoteDispenser($50) -> NoteDispenser($20) -> NoteDispenser($10)`. | Separates each denomination's dispensing responsibility while supporting backtracking if downstream notes cannot cover a greedy remainder. |

---

## 4. Thread Safety, Concurrency & Deadlock Prevention

1. **Canonical Lock Ordering in `BankService.transfer` (Deadlock Prevention)**:
   - Concurrent threads executing `transfer("S-1", "S-2", 10)` and `transfer("S-2", "S-1", 10)` would deadlock if each locked `from` then `to`.
   - Ordering acquisition lexicographically by `accountId` (`first = min(fromId, toId)`, `second = max(fromId, toId)`) establishes a strict global lock hierarchy, making AB-BA deadlocks impossible.
2. **Compensating Rollback on Withdrawal Failure**:
   - In `TransactionState.executeTransaction`, `account.withdraw(amount)` debits the balance first (ensuring sufficient funds before touching hardware).
   - If `dispenserChain.dispenseCash((int) amount)` throws `CashDispenseException` (e.g., mechanical jam or missing note combination), `catch` immediately executes `account.deposit(amount)` to restore the exact balance.
3. **Per-ATM `ReentrantLock` + Per-Card `ReentrantLock`**:
   - An ATM terminal serves one physical user at a time (`atmLock`), while `Account` and `Card` locks protect shared banking state when the same account is accessed concurrently across multiple ATMs or online transfers.

---

## 5. Extensibility & Trade-offs

- **Backtracking Chain of Responsibility vs. Pure Greedy**:
  - *Example*: Suppose an ATM has `1x $50`, `3x $20`, and `0x $10`, and a user withdraws `$60`. A naive greedy `$50` dispenser leaves `$10` (which fails downstream). Because `NoteDispenser.canSatisfy` tries `take = maxUsable` down to `0`, it backtracks `take = 0` on `$50` and delegates `$60` to `$20`, which succeeds with `3x $20`!
  - *Trade-off*: Worst-case exponential in chain depth if unbounded, but with only 4 fixed denominations (`$100, $50, $20, $10`) and `take` bounded by `remaining / denom`, backtracking is tiny and instantaneous.
- **Compensating Debit/Credit vs. Two-Phase Reserve**:
  - In distributed banking microservices, an explicit `PENDING` ledger hold (Saga / Two-Phase Reserve) is preferred over instant debit + credit so interim balance queries never briefly dip during a jam. In an in-memory LLD, `account.withdraw` + compensating `account.deposit` keeps the `Account` model concise while preserving strict atomicity on failure.

---

## 6. Complexity & Interview Rapid-Fire Q&A

### Time & Space Complexity
- **Account Deposit / Withdraw / Transfer**: $O(1)$ time and space.
- **PIN Verification**: $O(1)$ time and space.
- **Cash Dispense Chain**: $O(1)$ in practice for 4 fixed denominations (bounded backtracking depth $\le 4$).

### Rapid-Fire Q&A
1. **Q: How does `BankService.transfer` avoid AB-BA deadlocks?**
   - *A*: By locking the lexicographically smaller `accountId` first (`fromId.compareTo(toId) < 0`), every thread acquires locks in the exact same global order.
2. **Q: Why debit the account *before* dispensing cash instead of dispensing first?**
   - *A*: Checking & debiting balance first avoids physically counting/ejecting cash for an overdrawn account; if the hardware later jams, a digital compensating credit (`account.deposit`) is 100% reliable, whereas un-dispensing cash that already left the cassette is impossible.
3. **Q: What happens if a user enters 3 wrong PINs?**
   - *A*: `Card.verifyPin` sets `locked = true`, throws `CardLockedException`, and `CardInsertedState` clears `activeCard` and transitions the ATM back to `IDLE`.

---

## 7. Compile & Run

```bash
mkdir -p /tmp/lld_classes/79_atm
javac -d /tmp/lld_classes/79_atm /Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/79_atm/ATMSystem.java
java -cp /tmp/lld_classes/79_atm ATMSystem
```
