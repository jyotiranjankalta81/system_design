# Logging Framework — Low-Level Design (LLD #81) Interview Guide

---

## 1. Clarifying Questions & Requirements

### Clarifying Questions to Ask in an Interview
1. **Synchronous vs. Asynchronous Logging:** Should callers block on disk/network I/O, or should logging support non-blocking asynchronous buffering? *(Support both synchronous appenders and a bounded `AsyncAppender` with configurable backpressure.)*
2. **Log Levels & Filtering:** Which log levels are needed, and can levels be changed dynamically at runtime? *(Yes: `TRACE < DEBUG < INFO < WARN < ERROR < FATAL < OFF`, dynamically updatable via `volatile LogLevel`.)*
3. **Logger Hierarchy & Additivity:** Should named loggers (e.g., `com.acme.orders`) inherit log levels from parent loggers (`com.acme`, `ROOT`) and propagate logs upward? *(Yes, hierarchical logger tree with `additive` toggle.)*
4. **Sinks & Formats:** Which destinations and output formats are required? *(Console, File, In-Memory, plus pluggable `LogFormatter` strategies for Plain Text and JSON.)*
5. **Backpressure & Shutdown Guarantees:** What happens when an async queue fills up or the JVM shuts down? *(Configurable `OverflowPolicy`: `DROP_NEWEST`, `DROP_OLDEST`, `CALLER_RUNS`, `BLOCK_WITH_TIMEOUT_THEN_CALLER_RUNS`, plus `flush()` barrier and `close()` queue drain.)*
6. **Context Propagation:** Do we need correlation/request IDs per thread? *(Yes, `ThreadLocal` `LogContext` / MDC snapshot captured at log-call time on the producer thread.)*

### Functional Requirements (FR)
- **FR1:** Support severity-ordered log levels (`TRACE`, `DEBUG`, `INFO`, `WARN`, `ERROR`, `FATAL`, `OFF`).
- **FR2:** Route log events through a Chain of Responsibility (`LoggerHandler` per level) and custom `LogFilter` predicates.
- **FR3:** Format `LogRecord`s via pluggable `LogFormatter` strategies (`PlainTextFormatter`, `JsonFormatter`).
- **FR4:** Emit formatted records to multiple `LogAppender` observers (`ConsoleAppender`, `InMemoryAppender`, `FileAppender`, `AsyncAppender`).
- **FR5:** Capture `ThreadLocal` MDC (`LogContext`) on the caller thread before async handoff.
- **FR6:** Provide `flush()` synchronization barriers and graceful `shutdown()` draining all queued records.

### Non-Functional Requirements & Core Invariants (NFR)
- **NFR1 — Non-Blocking Fast Path:** Level check (`msgLevel.isEnabledFor(effectiveLevel)`) avoids allocating `LogRecord` or capturing MDC when disabled.
- **NFR2 — Thread Safety:** Multiple producer threads can log concurrently without interleaved lines, lost records (under non-dropping policies), or `ConcurrentModificationException`.
- **NFR3 — Bounded Memory:** `AsyncAppender` enforces a strict queue capacity so slow I/O cannot cause an `OutOfMemoryError`.
- **NFR4 — Appender Isolation:** Failure in one downstream appender does not prevent delivery to sibling appenders.
- **Core Invariant 1:** `AsyncAppender` preserves FIFO per producer and never drops a `flush()` barrier even under `DROP_OLDEST`.
- **Core Invariant 2:** `LoggerManager.getLogger(name)` resolves ancestor prefixes iteratively so `ConcurrentHashMap.computeIfAbsent` never triggers a recursive update.

---

## 2. Core Entities & Mermaid Diagrams

### Class Diagram

```mermaid
classDiagram
    class LogLevel {
        <<enumeration>>
        TRACE
        DEBUG
        INFO
        WARN
        ERROR
        FATAL
        OFF
        +severity() int
        +isEnabledFor(LogLevel threshold) boolean
    }

    class LogRecord {
        -Instant timestamp
        -LogLevel level
        -String loggerName
        -String threadName
        -String message
        -Throwable throwable
        -Map~String,String~ mdc
    }

    class LogFormatter {
        <<interface>>
        +format(LogRecord record) String
    }

    class PlainTextFormatter
    class JsonFormatter

    class LogAppender {
        <<interface>>
        +name() String
        +append(LogRecord record) void
        +flush() void
        +close() void
    }

    class AbstractFormattedAppender {
        -volatile LogFormatter formatter
        -volatile LogLevel threshold
        #writeFormatted(LogRecord record, String line) void
    }

    class ConsoleAppender
    class InMemoryAppender
    class FileAppender
    class AsyncAppender {
        -Deque~QueueItem~ queue
        -ReentrantLock queueLock
        -Condition notEmpty
        -Condition notFull
        -OverflowPolicy overflowPolicy
        +flush() void
        +close() void
    }

    class LoggerHandler {
        <<abstract>>
        -LogLevel handledLevel
        -LoggerHandler next
        +setNext(LoggerHandler next) LoggerHandler
        +handle(LogRecord, LogLevel, List~LogFilter~, List~LogAppender~) void
    }

    class Logger {
        -String name
        -Logger parent
        -volatile LogLevel level
        -volatile boolean additive
        -CopyOnWriteArrayList~LogAppender~ appenders
        -CopyOnWriteArrayList~LogFilter~ filters
        +log(LogLevel, String, Throwable) void
    }

    class LoggerManager {
        -ConcurrentHashMap~String,Logger~ loggers
        -Logger rootLogger
        +getLogger(String name) Logger
        +shutdown() void
    }

    LogFormatter <|.. PlainTextFormatter
    LogFormatter <|.. JsonFormatter
    LogAppender <|.. AbstractFormattedAppender
    LogAppender <|.. AsyncAppender
    AbstractFormattedAppender <|-- ConsoleAppender
    AbstractFormattedAppender <|-- InMemoryAppender
    AbstractFormattedAppender <|-- FileAppender
    AbstractFormattedAppender --> LogFormatter : "uses"
    AsyncAppender o-- LogAppender : "delegates to"
    LoggerManager *-- Logger : "manages hierarchy"
    Logger --> LoggerHandler : "dispatches through"
    Logger o-- LogAppender : "notifies"
    Logger ..> LogRecord : "creates"
    LogRecord --> LogLevel : "has"
```

### AsyncAppender Lifecycle State Diagram

```mermaid
stateDiagram-v2
    [*] --> ACTIVE : "Start worker thread"
    ACTIVE --> ACTIVE : "Enqueue / Drain LogRecord"
    ACTIVE --> FLUSHING : "Insert flush barrier"
    FLUSHING --> ACTIVE : "Worker drains up to barrier and counts down"
    ACTIVE --> DRAINING : "close() sets closed=true and signals"
    DRAINING --> TERMINATED : "Queue empty and delegates flushed/closed"
    TERMINATED --> [*]
```

---

## 3. SOLID Principles & Design Patterns Applied

| Principle / Pattern | Where Applied | Why It Matters |
|---|---|---|
| **Single Responsibility (SRP)** | `LogRecord` (data), `LogFormatter` (serialization), `LogAppender` (I/O sink), `LoggerHandler` (level routing), `LogContext` (MDC) | Formatting changes (e.g., JSON fields) do not touch file I/O or async queuing. |
| **Open/Closed (OCP)** | `LogFormatter`, `LogAppender`, `LogFilter`, `OverflowPolicy` | New sinks (e.g., Kafka/HTTP appender) or formats (e.g., XML) plug in without modifying `Logger`. |
| **Liskov Substitution (LSP)** | `AsyncAppender` and `ConsoleAppender`/`FileAppender` all implement `LogAppender` | Callers treat sync and async appenders identically. |
| **Interface Segregation (ISP)** | `LogFilter` (single predicate) vs. `LogFormatter` vs. `LogAppender` | Filters do not depend on formatting or stream lifecycle methods. |
| **Dependency Inversion (DIP)** | `Logger` depends on `LogAppender` and `LogFilter` abstractions; `AbstractFormattedAppender` depends on `LogFormatter` | High-level logging logic is decoupled from concrete console/file sinks. |
| **Chain of Responsibility** | `TraceHandler -> DebugHandler -> InfoHandler -> WarnHandler -> ErrorHandler -> FatalHandler` | Cleanly separates level dispatch along a chain (`LoggerHandler`). |
| **Observer / Pub-Sub** | `Logger` maintains `CopyOnWriteArrayList<LogAppender>` | Multiple independent sinks observe each accepted `LogRecord`. |
| **Strategy** | `LogFormatter` (`PlainTextFormatter`, `JsonFormatter`) and `OverflowPolicy` | Swappable formatting and queue-saturation policies at configuration/runtime. |
| **Decorator / Active Object** | `AsyncAppender` wrapping `List<LogAppender>` | Adds asynchronous bounded buffering transparently around any downstream `LogAppender`. |

---

## 4. Thread Safety, Concurrency & Deadlock Prevention

1. **Bounded Queue with `ReentrantLock` + Dual `Condition`s (`AsyncAppender`):**
   - `queueLock` protects the `ArrayDeque<QueueItem>`.
   - `notEmpty` wakes the single background `drainLoop` thread when items or flush barriers arrive.
   - `notFull` wakes producers waiting under `BLOCK_WITH_TIMEOUT_THEN_CALLER_RUNS`.
   - **Important:** Under `CALLER_RUNS` (or timeout fallback), `queueLock` is **released before** calling `dispatchToDelegates(record)` so slow downstream I/O never stalls other threads enqueueing or draining!
2. **Wait-Free / Lock-Free Read Path (`Logger`):**
   - `appenders` and `filters` use `CopyOnWriteArrayList`, making the hot logging path lock-free during iteration while supporting rare runtime reconfiguration safely.
   - `level` and `additive` are `volatile`, ensuring immediate visibility across threads when log levels are tuned dynamically.
3. **Hierarchical Lookup Without `ConcurrentHashMap` Recursive Update Bug:**
   - `LoggerManager.getLogger("a.b.c")` resolves ancestor prefixes (`"a"`, `"a.b"`, `"a.b.c"`) iteratively with `computeIfAbsent` rather than calling `getLogger(parent)` inside `computeIfAbsent`, avoiding `IllegalStateException: Recursive update`.
4. **Thread-Safe Appender Writes & Deadlock Avoidance:**
   - Each leaf appender (`ConsoleAppender`, `InMemoryAppender`, `FileAppender`) guards its sink with its own private lock and never acquires another appender's lock (single-lock leaf hierarchy -> no lock-ordering cycles).
   - `LogContext` uses `ThreadLocal`, captured into an immutable `Map` inside `LogRecord` *before* handing off to `AsyncAppender`, so worker threads see the producer's MDC without cross-thread sharing.
5. **Flush Barrier & Graceful Shutdown:**
   - `flush()` enqueues a synthetic `QueueItem` carrying a `CountDownLatch(1)` and awaits it; because the worker drains FIFO, barrier completion proves every prior record was written and flushed.
   - `close()` flips `closed` atomically, signals `notEmpty` and `notFull`, joins the worker thread until the queue drains completely, and then flushes/closes all delegates.

---

## 5. Extensibility & Trade-offs

- **Single Worker Thread vs. Multi-Worker in `AsyncAppender`:**
  - *Chosen:* Single drain thread per `AsyncAppender` guarantees strict per-file/per-stream ordering without extra reordering buffers.
  - *Alternative:* Partitioned sharded queues if throughput to multiple independent files becomes CPU-bound.
- **`CopyOnWriteArrayList` vs. `ReadWriteLock` on `Logger`:**
  - *Chosen:* `CopyOnWriteArrayList` gives zero-lock iteration on the 99.99% log-read path at the cost of array copy on rare `addAppender` calls.
- **`ArrayDeque` + `ReentrantLock` vs. `ArrayBlockingQueue`:**
  - *Chosen:* Custom `ReentrantLock` + `Condition` lets `DROP_OLDEST` inspect `peekFirst()` so it never evicts a `flush()` barrier, and cleanly supports all four `OverflowPolicy` variants atomically.
- **Formatting Location (Producer vs. Async Worker):**
  - *Chosen:* Formatting happens inside downstream `AbstractFormattedAppender` on the async worker thread (except `CALLER_RUNS`), keeping expensive JSON escaping off latency-sensitive request threads. *Trade-off:* `LogRecord` fields must be immutable (and MDC snapshotted) on the caller thread.

---

## 6. Time & Space Complexity + Interview Rapid-Fire Q&A

### Complexity Analysis
- **Disabled Log Call:** $O(h)$ where $h$ is hierarchy depth (typically $1\text{--}5$) to resolve `getEffectiveLevel()`, $O(1)$ space (zero `LogRecord` allocation).
- **Async Enqueue (`AsyncAppender.append`):** $O(1)$ amortized time under `queueLock`.
- **Memory Footprint:** Bounded by `O(capacity)` queued `LogRecord`s in `AsyncAppender` and `O(maxEntries)` in `InMemoryAppender`.

### Rapid-Fire Q&A
1. **Q: Why snapshot MDC on the caller thread?**
   *A:* `ThreadLocal` is bound to the caller thread. When `AsyncAppender` executes on a background thread, the caller's `ThreadLocal` is invisible (or already cleared/reused for another request).
2. **Q: How do you prevent `DROP_OLDEST` from dropping a `flush()` barrier?**
   *A:* Check `oldest.isBarrier()` before polling; if a barrier is at the head, drop the incoming record (or skip) rather than breaking a caller awaiting `flush()`.
3. **Q: What happens if a downstream appender throws an exception?**
   *A:* `AsyncAppender.dispatchToDelegates` isolates each delegate in a `try/catch` so a broken network/disk sink never breaks sibling appenders or crashes the worker thread.
4. **Q: Why avoid calling `getLogger(parent)` inside `ConcurrentHashMap.computeIfAbsent`?**
   *A:* Java's `ConcurrentHashMap` throws `IllegalStateException: Recursive update` if the mapping function mutates or triggers another `computeIfAbsent` on the same map (especially if hashes collide into the same bin). Resolving prefixes iteratively eliminates this entirely.

---

## 7. Compile & Run Instructions

```bash
mkdir -p /tmp/lld_classes/81_logging_framework
javac -d /tmp/lld_classes/81_logging_framework /Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/81_logging_framework/LoggingFramework.java
java -cp /tmp/lld_classes/81_logging_framework LoggingFramework
```
