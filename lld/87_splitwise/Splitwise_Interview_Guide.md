# Splitwise Expense Sharing & Debt Simplification — Low-Level Design Interview Guide

## 1. Clarifying Questions & Requirements

### Functional Requirements (FR)
1. **User & Group Management**: Register users, create groups, add members, and track both group-scoped and global expenses.
2. **Flexible Expense Splitting**: Support `EQUAL`, `EXACT`, and `PERCENTAGE` splits with pluggable strategies.
3. **Pairwise Balance Sheet**: Track net amounts owed between any two users `(A, B)`, automatically netting reciprocal debts.
4. **Settle-Up Workflow**: Allow a debtor to settle a partial or full debt directly with a creditor.
5. **Debt Simplification**: Compute a minimal set of settlement transactions across a group or the global ledger so every user reaches zero balance with minimal transfers.

### Non-Functional Requirements (NFR) & Core Invariants
- **Exact Monetary Arithmetic**: Represent money in integer `long` cents (never `double`/`float`) so rounding drift cannot corrupt balances.
- **Split Sum Invariant**: For every expense, $\sum_{i} \text{split}_i = \text{totalCents}$ strictly, with deterministic remainder cent allocation.
- **Zero-Sum Ledger Invariant**: Across all users at any quiescent point, $\sum_{u} \text{netBalance}(u) = 0$.
- **Deadlock-Free Concurrency**: Concurrent `addExpense` and `settleUp` calls across overlapping user subsets must never deadlock or lose updates.

---

## 2. Core Entities & Diagrams

### Class Diagram
```mermaid
classDiagram
    class User {
        -String userId
        -String name
        -String email
    }
    class Group {
        -String groupId
        -String name
        -Set~String~ memberIds
        -List~Expense~ expenses
    }
    class Expense {
        -String expenseId
        -String groupId
        -String paidByUserId
        -long totalCents
        -List~Split~ splits
        -Instant createdAt
    }
    class Split {
        -String userId
        -long amountCents
    }
    class SplitStrategy {
        <<interface>>
        +calculateSplits(long, List~SplitInput~) List~Split~
    }
    class EqualSplitStrategy {
        +calculateSplits(long, List~SplitInput~) List~Split~
    }
    class ExactSplitStrategy {
        +calculateSplits(long, List~SplitInput~) List~Split~
    }
    class PercentageSplitStrategy {
        +calculateSplits(long, List~SplitInput~) List~Split~
    }
    class BalanceSheet {
        -ConcurrentHashMap~String, ReentrantLock~ userLocks
        -ConcurrentHashMap~String, ConcurrentHashMap~ ledger
        +recordExpense(String, List~Split~) void
        +addDebt(String, String, long) void
        +getAllNetPairwiseSnapshot() Map~String, Long~
    }
    class DebtSimplifier {
        +simplify(Map~String, Long~) List~SettlementTransaction~
    }
    class SplitwiseService {
        -BalanceSheet globalBalanceSheet
        -DebtSimplifier debtSimplifier
        +addExpense(...) Expense
        +settleUp(String, String, long) void
        +simplifyDebts() List~SettlementTransaction~
    }

    SplitStrategy <|.. EqualSplitStrategy
    SplitStrategy <|.. ExactSplitStrategy
    SplitStrategy <|.. PercentageSplitStrategy
    Expense "1" *-- "*" Split
    Group "1" *-- "*" Expense
    SplitwiseService --> BalanceSheet
    SplitwiseService --> DebtSimplifier
    SplitwiseService ..> SplitStrategy
```

---

## 3. SOLID Principles & Design Patterns Applied

| Principle / Pattern | Concrete Mapping | Why It Matters |
|---|---|---|
| **Strategy Pattern (OCP)** | `SplitStrategy` with `EqualSplitStrategy`, `ExactSplitStrategy`, `PercentageSplitStrategy` | Adding `RatioSplitStrategy` or `ItemizedSplitStrategy` requires zero changes to `SplitwiseService` or `BalanceSheet`. |
| **Single Responsibility (SRP)** | `SplitStrategy` computes shares; `BalanceSheet` maintains thread-safe pairwise ledger; `DebtSimplifier` runs min-cash-flow graph reduction; `SplitwiseService` coordinates validation & group membership. | Each component can be tested, reasoned about, and scaled independently. |
| **Defensive Invariant Enforcement** | `SplitwiseService.addExpense` re-verifies `sum == totalCents` even after delegating to `SplitStrategy`. | Protects the zero-sum ledger invariant against buggy third-party strategy implementations. |

### Remainder Cents & Hamilton (Largest Remainder) Method
- **`EqualSplitStrategy`**: Sorts participants by `userId` ascending, gives `base = totalCents / n`, and adds `+1` cent to the first `totalCents % n` users. This guarantees caller-order independence (`[u3, u1, u2]` produces the exact same split as `[u1, u2, u3]`).
- **`PercentageSplitStrategy`**: Uses `BigDecimal` to compute exact fractional cents, allocates `floor(exact)`, and distributes leftover cents in descending order of fractional remainder (tie-breaking by ascending `userId`). This guarantees `sum == totalCents` and minimizes rounding error to $< 1$ cent per person.

---

## 4. Thread Safety, Concurrency & Deadlock Prevention

1. **Canonical Pairwise Storage**:
   - Instead of storing both `ledger[A][B]` and `ledger[B][A]` (which risks divergence on partial failures), `BalanceSheet` stores only `(min(A, B), max(A, B))`, where positive means `max` owes `min` and negative means `min` owes `max`. Zero balances are pruned (`merge` returning `null`).
2. **Deadlock-Free Canonical Lock Ordering**:
   - Every user has a `ReentrantLock` in `userLocks`.
   - When `recordExpense(payer, splits)` or `addDebt(u1, u2, delta)` runs, all involved `userId`s are deduplicated and sorted lexicographically (`Collections.sort`). Locks are acquired in ascending order and released in reverse order in `finally`.
   - Because all threads follow the same global total order on `userId`, circular wait is impossible.
3. **Consistent Snapshot Reads**:
   - `getAllNetPairwiseSnapshot()` and `getBalancesForUser()` acquire locks in canonical order so readers never observe a half-applied multi-way expense.

---

## 5. Debt Simplification Algorithm & Trade-offs

### Greedy Min-Cash-Flow (Dual Max-Heaps)
1. Compute `netBalance[u] = totalPaid - totalOwed` for each user $u$.
2. Partition non-zero balances into two `PriorityQueue` max-heaps: `creditors` (`bal > 0`) and `debtors` (`-bal > 0`).
3. Repeatedly pop largest creditor $C$ and largest debtor $D$, emit transaction `D -> C : min(C, D)`, and push back any remaining balance.

- **Complexity**: $O(N \log N)$ time, $O(N)$ space, producing at most $N - 1$ transactions for $N$ users.
- **Trade-off (Greedy vs Optimal NP-Complete)**: Finding the absolute minimum number of transactions when subsets sum to zero (e.g., two disjoint zero-sum sub-groups) is NP-complete (Subset Sum reduction). Dual max-heap greedy runs in $O(N \log N)$ and is standard in production; for small groups ($N \le 15$), backtracking over exact zero-sum subsets can further reduce transaction count if desired.

---

## 6. Complexity & Interview Rapid-Fire Q&A

- **`addExpense` (with $K$ participants)**: $O(K \log K)$ for sorting splits/locks + $O(K)$ ledger updates.
- **`settleUp`**: $O(1)$ (2 locks acquired in canonical order, 1 map merge).
- **`simplifyDebts` ($N$ users)**: $O(N \log N)$ heap operations after $O(E)$ edge aggregation.

### Rapid-Fire Q&A
1. **Why store integer cents instead of `BigDecimal` or `double`?**
   `double` suffers IEEE-754 binary representation drift (`0.1 + 0.2 != 0.3`). Integer `long` cents (or minor currency units) are exact, fast, and work cleanly with integer division/modulo for remainder distribution.
2. **How do you handle multi-currency expenses?**
   Tag `Expense` with `Currency` and either maintain per-currency `BalanceSheet` partitions or convert at transaction time using an FX rate snapshot into a base ledger currency.
3. **What if an expense is edited or deleted later?**
   Keep an immutable append-only expense log (event sourcing) and apply a compensating reverse expense (`-splits`), preserving auditability without mutating history.

---

## 7. Compile & Run

```bash
mkdir -p /tmp/lld_classes/87_splitwise
javac -d /tmp/lld_classes/87_splitwise /Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/87_splitwise/SplitwiseSystem.java
java -cp /tmp/lld_classes/87_splitwise SplitwiseSystem
```
