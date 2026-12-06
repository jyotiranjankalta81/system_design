# In-Memory Database — Low-Level Design Interview Guide

## 1. Clarifying Questions & Requirements

### Clarifying Questions to Ask the Interviewer
1. **Data Model:** Should the database enforce typed relational schemas (`INT`, `LONG`, `STRING`, `DOUBLE`, `BOOLEAN`) with primary keys, or schemaless JSON documents? *(Design choice: Strongly-typed `Schema` + `Column` constraints with flexible partial updates).*
2. **Indexing & Queries:** Do we need both $O(1)$ equality lookups and $O(\log N)$ range queries (`BETWEEN`, `>`, `<`)? *(Design choice: `SecondaryIndex` abstraction with `HashIndex` and `BTreeIndex` backed by `TreeMap`).*
3. **Transaction Semantics:** Should transactions support multi-table atomicity, read-your-own-writes, and concurrent isolation? *(Design choice: Explicit `BEGIN`/`COMMIT`/`ROLLBACK` with transaction-local write buffers, optimistic row-version validation, and undo-log safeguard).*
4. **Concurrency & Deadlocks:** How do we handle two transactions touching the same tables in opposite orders (`A -> B` and `B -> A`)? *(Design choice: Canonical lexicographical table lock ordering at `COMMIT` time).*

### Functional Requirements (FR)
- Create/drop tables with typed `Schema`, primary key, `NOT NULL`, and `UNIQUE` constraints.
- CRUD operations (`insert`, `getByPk`, `update`, `delete`, `select(Filter)`).
- Composable filter predicates: `eq`, `neq`, `gt`, `gte`, `lt`, `lte`, `between`, `and`, `or`, `not`.
- Secondary indexes (`HASH` and `BTREE`) maintained automatically across writes and leveraged by an index-aware query planner.
- Explicit transactions (`beginTransaction`, `commit`, `rollback`) with read-your-own-writes and atomic multi-table commit/rollback.

### Non-Functional Requirements & Core Invariants (NFR)
- **ACID Atomicity & Consistency:** Partial failures (e.g., `UNIQUE` violation in a second table during commit) must roll back all earlier mutations in the same transaction via an undo log.
- **No Lost Updates:** Concurrent updates to the same row are caught via optimistic row-version checking (`TransactionConflictException`).
- **Deadlock Freedom:** Locks are never held across arbitrary user pauses; at `commit()`, write locks are acquired strictly in sorted `tableName` order.

---

## 2. Core Entities & Mermaid Diagrams

### Class Diagram
```mermaid
classDiagram
    class InMemoryDatabase {
        -ConcurrentHashMap~String, Table~ tables
        +createTable(name, schema) Table
        +createIndex(tableName, columnName, type) void
        +beginTransaction() Transaction
        +commit(tx) void
        +rollback(tx) void
    }

    class Table {
        -String name
        -Schema schema
        -ReentrantReadWriteLock rwLock
        -Map~Object, Row~ rows
        -Map~String, SecondaryIndex~ indexes
        +createIndex(columnName, type) void
        +getByPk(pk) Optional~Row~
        +select(filter) List~Row~
    }

    class Schema {
        -Map~String, Column~ columns
        -String primaryKeyColumn
        +normalizeAndValidate(input) Map
    }

    class Row {
        -Map~String, Object~ values
        -long version
    }

    class SecondaryIndex {
        <<interface>>
        +supportsRange() boolean
        +add(value, primaryKey) void
        +remove(value, primaryKey) void
        +lookupEquals(value) Set~Object~
        +lookupRange(low, lowInc, high, highInc) Set~Object~
    }

    class HashIndex {
        -Map~Object, Set~Object~~ index
    }

    class BTreeIndex {
        -TreeMap~Object, Set~Object~~ tree
    }

    class Filter {
        <<interface>>
        +matches(row, schema) boolean
        +and(other) Filter
        +or(other) Filter
        +not() Filter
    }

    class Transaction {
        -String txId
        -TransactionStatus status
        -Map stagedByTable
        -Map observedVersions
        +getByPk(table, pk) Optional~Row~
        +select(table, filter) List~Row~
        +insert(table, values) void
        +update(table, pk, values) void
        +delete(table, pk) void
    }

    InMemoryDatabase "1" --> "*" Table : manages
    InMemoryDatabase ..> Transaction : coordinates
    Table "1" *-- "1" Schema : enforces
    Table "1" --> "*" Row : stores
    Table "1" --> "*" SecondaryIndex : maintains
    SecondaryIndex <|.. HashIndex
    SecondaryIndex <|.. BTreeIndex
    Table ..> Filter : plans & evaluates
```

### Transaction Lifecycle State Diagram
```mermaid
stateDiagram-v2
    [*] --> ACTIVE : "beginTransaction()"
    ACTIVE --> ACTIVE : "insert / update / delete (staged locally)"
    ACTIVE --> COMMITTED : "commit() passes OCC + constraints"
    ACTIVE --> ROLLED_BACK : "rollback() or conflict/constraint failure"
    COMMITTED --> [*]
    ROLLED_BACK --> [*]
```

---

## 3. SOLID Principles & Design Patterns Applied

| Pattern / Principle | Where Applied | Why It Matters |
|---|---|---|
| **Strategy Pattern** | `SecondaryIndex` (`HashIndex`, `BTreeIndex`) | Allows swapping or adding index structures (e.g., inverted text index) without changing `Table` mutation logic. |
| **Specification / Composite Pattern** | `Filter` (`EqFilter`, `RangeFilter`, `AndFilter`, `OrFilter`, `NotFilter`) | Enables arbitrary boolean filter trees (`and`/`or`/`not`) that both execute row predicates and inspect AST nodes for index planning. |
| **Unit of Work / Write Buffer** | `Transaction` (`stagedByTable`, `observedVersions`) | Isolates uncommitted writes from concurrent readers, enables $O(1)$ rollback, and supports read-your-own-writes. |
| **Optimistic Concurrency Control (OCC)** | `Row.version` + `observedVersions` validation in `commit()` | Avoids holding long-lived write locks while user code runs business logic between `BEGIN` and `COMMIT`. |
| **Facade Pattern** | `InMemoryDatabase` | Provides a unified API over schemas, tables, secondary indexes, and multi-table transaction commits. |

---

## 4. Thread Safety, Concurrency & Deadlock Prevention

1. **Per-Table `ReentrantReadWriteLock`:**
   - Concurrent `select()` and `getByPk()` calls acquire `readLock()`, allowing high read throughput without blocking each other.
   - Mutations (`insert`, `update`, `delete`, `createIndex`, and `commit`) acquire `writeLock()`.
2. **Deadlock Prevention via Canonical Lock Ordering:**
   - Suppose `tx1` transfers from `checking -> savings` and `tx2` transfers from `savings -> checking`.
   - At `commit(tx)`, `InMemoryDatabase` collects all tables touched by `tx` (both read and written), sorts their names lexicographically (`["checking", "savings"]`), and acquires `writeLock()` in that exact global order.
   - Because circular wait is impossible, multi-table transactions can **never** deadlock.
3. **No Locks Held Across User Transaction Execution:**
   - `Transaction` only briefly takes `readLock()` during `getByPk`/`select` to read committed state and record `observedVersions`. Locks are never held between transaction steps, preventing client-induced lock starvation.
4. **Atomic All-or-Nothing Commit with Undo Log:**
   - Before mutating any table, Phase 1 validates all `observedVersions` against committed `Row.version`.
   - Phase 2 records an `UndoEntry(table, pk, previousRow)` for every mutation. If a `UNIQUE` constraint fails on Table 2 after Table 1 was updated, the `catch` block replays `undoLog` in reverse to restore both rows and secondary indexes.

---

## 5. Extensibility & Trade-offs

- **Optimistic Concurrency Control vs. Two-Phase Locking (2PL):**
  - *Trade-off:* OCC gives zero blocking during transaction reads/staging and zero deadlocks, at the cost of `TransactionConflictException` retries under heavy contention on the exact same row (observed in our stress test: 334 commits, 266 conflicts across 12 threads hammering 6 accounts).
  - *Alternative:* Pessimistic 2PL with lock timeouts if high-contention hot-row retries are undesirable.
- **Query Planner Extensions:**
  - Currently supports index pushdown for `EqFilter`, `RangeFilter` (on `BTreeIndex`), `AndFilter` intersection, and `OrFilter` union. Could be extended with cost-based cardinality estimation (choosing the index with the smallest bucket size first).
- **Snapshot Isolation (MVCC):**
  - `Row` already carries a monotonic `version`; storing a bounded version chain per primary key would enable repeatable-read snapshots across long-running `select()` scans without blocking writers.

---

## 6. Time/Space Complexity & Interview Rapid-Fire Q&A

| Operation | Time Complexity | Space Complexity | Notes |
|---|---|---|---|
| `getByPk` | $O(1)$ avg | $O(1)$ | HashMap lookup under `readLock` |
| `select` with `HashIndex` (`eq`) | $O(K)$ where $K$ = matching rows | $O(K)$ | Avoids $O(N)$ full table scan |
| `select` with `BTreeIndex` (`between`) | $O(\log N + K)$ | $O(K)$ | `TreeMap.subMap` range traversal |
| `select` unindexed | $O(N)$ | $O(K)$ | Full scan of `Table.rows` |
| `insert` / `update` / `delete` | $O(I \log N)$ with $I$ B-tree indexes | $O(C)$ | Updates row map + $I$ secondary indexes |
| `rollback` | $O(1)$ | $O(1)$ | Discards local staged buffer |

### Rapid-Fire Interview Q&A
- **Q: How do you ensure `UNIQUE` constraints work with `NULL` values?**
  - *A:* Following SQL semantics, `null` values are tracked separately from unique conflict checks so multiple rows can have `null` in a `UNIQUE` nullable column, while non-null duplicates are rejected in $O(1)$ via the auto-created `HashIndex`.
- **Q: Why sort `touchedTableNames` at `commit()` instead of acquiring locks eagerly during `tx.update()`?**
  - *A:* Eager locking during `tx.update()` cannot predict which tables the caller will touch next (`checking` first, then `savings` vs. `savings` first, then `checking`), which causes classic AB-BA deadlocks. Deferring write-lock acquisition to `commit()` lets us sort all touched tables globally.
- **Q: What happens if a transaction inserts a row and then updates or deletes that same uncommitted row before `commit()`?**
  - *A:* `Transaction` folds staged operations per `(tableName, pk)` in `stagedByTable` (`INSERT + UPDATE -> INSERT`, `INSERT + DELETE -> removed from buffer`, `DELETE + INSERT -> UPDATE`), so read-your-own-writes and commit stay completely consistent.

---

## 7. Compile & Run

```bash
mkdir -p /tmp/lld_classes/97_in_memory_database
javac -d /tmp/lld_classes/97_in_memory_database lld/97_in_memory_database/InMemoryDatabase.java
java -cp /tmp/lld_classes/97_in_memory_database InMemoryDatabase
```
