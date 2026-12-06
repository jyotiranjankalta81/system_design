# 98. Design a Database Connection Pool — Complete LLD Interview Guide

> **Priority:** P1 | **Key Concepts:** Object Pool Pattern, Dynamic Proxy / Wrapper (`AutoCloseable`), `ReentrantLock` + `Condition` Bounded Waiting, In-Flight Slot Reservation, Idle & Max-Lifetime Eviction, Leak Detection  
> **Code:** [DatabaseConnectionPool.java](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/98_database_connection_pool/DatabaseConnectionPool.java)

---

## 1. Interview Clarifying Questions & Requirements

### Questions to Ask in the First 5 Minutes
1. **Pool Bounds:** Should the pool pre-warm `minPoolSize` connections and cap total open connections at `maxPoolSize`? *(Yes.)*
2. **Exhaustion Behavior:** When all `maxPoolSize` connections are busy, should callers block up to `acquireTimeoutMs` and then throw `PoolExhaustedTimeoutException`? *(Yes.)*
3. **Return Mechanism:** How do callers return a connection? *(Via `try (DbConnection c = pool.borrow())` — calling `c.close()` returns the underlying `PhysicalConnection` to the pool instead of closing the socket!)*
4. **Validation & Eviction:** Should the pool validate connections (`isValid()` / `SELECT 1`), evict idle connections past `idleTimeoutMs` (keeping `minPoolSize`), and retire connections past `maxLifetimeMs`? *(Yes.)*
5. **Safety Guards:** What about double-close (`c.close()` called twice) and connection leak detection (borrowed longer than `leakThresholdMs`)? *(Both handled.)*

---

## 2. Core Entities & Class Diagram

```mermaid
classDiagram
    class DbConnection {
        <<interface>>
        +getConnectionId() String
        +executeQuery(String sql) String
        +executeUpdate(String sql) int
        +isValid() boolean
        +close()
    }

    class PooledConnection {
        -ConnectionPool pool
        -PhysicalConnection physical
        -AtomicBoolean returned
        -long borrowedAtMs
        +close()
        +executeQuery(String sql)
    }

    class PhysicalConnection {
        -String connectionId
        -long createdAtMs
        -long lastUsedAtMs
        -boolean valid
        -boolean physicallyClosed
        +physicalClose()
    }

    class ConnectionFactory {
        <<interface>>
        +create() PhysicalConnection
    }

    class ConnectionPool {
        -PoolConfig config
        -ConnectionFactory factory
        -Deque~PhysicalConnection~ idle
        -Set~PooledConnection~ active
        -int creatingCount
        -ReentrantLock lock
        -Condition availableCondition
        +borrow() DbConnection
        +release(PooledConnection)
        +evictStaleConnections()
        +close()
    }

    class PoolConfig {
        +int minPoolSize
        +int maxPoolSize
        +long acquireTimeoutMs
        +long idleTimeoutMs
        +long maxLifetimeMs
        +long leakThresholdMs
    }

    DbConnection <|.. PooledConnection
    PooledConnection --> PhysicalConnection : wraps
    PooledConnection --> ConnectionPool : returns on close
    ConnectionPool o-- PhysicalConnection : manages
    ConnectionPool --> ConnectionFactory : creates via
    ConnectionPool --> PoolConfig
    ConnectionPool --> LeakListener : alerts
```

---

## 3. Design Patterns & Concurrency Architecture

### Key Design Patterns
1. **Object Pool (`ConnectionPool`):** Reuses expensive TCP/TLS database connections instead of opening/closing per query.
2. **Proxy / Wrapper (`PooledConnection implements DbConnection`):**
   - Intercepts `close()` to call `pool.release(this)` rather than `physical.physicalClose()`.
   - Guards post-close usage (`ensureOpen()`) so a caller who keeps a stale reference after `close()` cannot corrupt a connection now loaned to another thread!
   - Guards **double-close** via `AtomicBoolean returned.compareAndSet(false, true)`.
3. **Builder (`PoolConfig.Builder`):** Validates invariants (`0 <= minPoolSize <= maxPoolSize`, timeouts > 0).
4. **Factory (`ConnectionFactory`) & Observer (`LeakListener`):** Decouples connection creation and leak alerting from pooling mechanics.

### Crucial Concurrency Insight: Creating Connections *Outside* the Pool Lock!
- **Anti-pattern:** Holding `poolLock` while calling `factory.create()` (TCP handshake + auth can take 50–200 ms, stalling all `release()` calls!).
- **Correct Pattern (In-Flight Slot Reservation):**
  1. Under `lock`: check `idle.size() + active.size() + creatingCount < maxPoolSize`.
  2. Increment `creatingCount++` and **release `lock`**.
  3. Call `factory.create()` **outside the lock**.
  4. Re-acquire `lock`: decrement `creatingCount--`; if creation failed or pool closed, `signalAll()` and clean up; otherwise register in `active`.
- **Bounded Waiting with `Condition.awaitNanos(remainingNanos)`:**
  - Loops `while (remainingNanos > 0)` to handle **spurious wakeups** and accurate deadline tracking until an idle connection appears or capacity opens.

---

## 4. Failure Modes & Edge Cases Handled

| Edge Case | How `DatabaseConnectionPool.java` Handles It |
| :--- | :--- |
| **Broken connection returned** | `release()` checks `isValid()` and `maxLifetimeMs`; invalid/expired connections are physically closed and a replacement slot is signaled (`availableCondition.signal()`). |
| **Double `close()` by caller** | `AtomicBoolean.compareAndSet(false, true)` ensures a connection is only returned once and `active` count never underflows. |
| **Use-after-close by caller** | `PooledConnection` marks `returned = true`; subsequent `executeQuery()` throws `IllegalStateException`. |
| **Caller thread interrupted while waiting** | Restores interrupt flag and throws `PoolException` cleanly without leaking slot counts. |
| **Pool shutdown with active borrows** | Marks `closed = true`, drains & physically closes idle connections, wakes all waiters (`signalAll()`); any in-flight `PooledConnection` that closes later is physically closed instead of re-queued. |

---

## 5. Complexity & Interview Rapid-Fire Q&A

- **`borrow()` (idle hit):** $O(1)$ (`ArrayDeque.pollLast()` — LIFO keeps warm connections hot and lets unused ones idle out!).
- **`release()`:** $O(1)$.
- **Background Reaper (`evictStaleConnections`):** $O(\text{poolSize})$.

**Q1: Why LIFO (`pollLast` / `addLast`) instead of FIFO for idle connections?**  
*A:* LIFO concentrates traffic on the most recently used connections so the remaining ones stay idle continuously and can be cleanly evicted down to `minPoolSize` during off-peak periods.

**Q2: Why validate on borrow or use an async housekeeper instead of validating every query?**  
*A:* Validating every query adds a network round-trip. HikariCP skips validation if the connection was used within the last ~500 ms (`connectionTestQuery` / `isValid(timeout)` only after idle gap).

---

## 6. How to Compile & Run

```bash
javac -d /tmp/lld_98 lld/98_database_connection_pool/DatabaseConnectionPool.java
java -cp /tmp/lld_98 DatabaseConnectionPool
```
