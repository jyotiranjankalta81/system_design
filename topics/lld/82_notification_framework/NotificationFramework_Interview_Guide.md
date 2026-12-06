# Notification Framework — Low-Level Design (LLD #82) Interview Guide

---

## 1. Clarifying Questions & Requirements

### Clarifying Questions to Ask in an Interview
1. **Supported Channels:** Which delivery channels must be supported initially and added easily later? *(EMAIL, SMS, PUSH, SLACK, extensible via `NotificationChannelSender`.)*
2. **User Preferences & Compliance:** Do we enforce per-channel opt-in, global opt-out, and missing contact checks? *(Yes, evaluated before template rendering and dispatch.)*
3. **Prioritization & Async Execution:** Should `CRITICAL` alerts (e.g., OTPs, fraud alerts) preempt `LOW` priority marketing messages? *(Yes, `PriorityBlockingQueue` ordered by priority rank + FIFO sequence.)*
4. **Retries & Failure Handling:** How do we distinguish retryable provider outages from invalid addresses? *(Typed exceptions: `TransientDeliveryException` triggers exponential backoff retry; `PermanentDeliveryException` fails fast to a Dead Letter Queue.)*
5. **Duplicate Submissions / At-Most-Once Protection:** What if an upstream caller retries an API request with the same `idempotencyKey`? *(Atomic deduplication in `IdempotencyStore` ensures only one dispatch occurs.)*
6. **Templates:** Do different channels use different subject/body templates with variable substitution? *(Yes, `TemplateEngine` keyed by `(templateId, channel)` with strict placeholder validation.)*

### Functional Requirements (FR)
- **FR1:** Dispatch notifications asynchronously across `EMAIL`, `SMS`, `PUSH`, and `SLACK`.
- **FR2:** Respect user global opt-out and per-channel enablement before rendering/sending.
- **FR3:** Render channel-specific templates (`{{variable}}`) with validation on missing variables.
- **FR4:** Prioritize dispatch using `CRITICAL > HIGH > NORMAL > LOW`, preserving FIFO order within the same priority.
- **FR5:** Retry transient errors with exponential backoff; route permanent errors and exhausted retries to a `DeadLetterQueue` (`DLQ`) supporting batch replay.
- **FR6:** Deduplicate concurrent/repeated requests sharing an `idempotencyKey`.
- **FR7:** Emit lifecycle events (`onDelivered`, `onRetry`, `onDeadLettered`, `onSkipped`, `onDeduplicated`) to registered `NotificationObserver`s.

### Non-Functional Requirements & Core Invariants (NFR)
- **NFR1 — Non-Blocking Submission:** `submit(request)` returns a `CompletableFuture<DeliveryReceipt>` immediately without blocking callers on external provider I/O.
- **NFR2 — Thread Safety:** Concurrent submissions with identical `idempotencyKey` never cause double-sends.
- **NFR3 — Observability & Auditability:** Every request reaches a terminal receipt status (`DELIVERED`, `SKIPPED_OPT_OUT`, `DEDUPLICATED`, or `DEAD_LETTERED`).
- **Core Invariant 1:** `PermanentDeliveryException` never triggers retries (`attempts == 1`).
- **Core Invariant 2:** `DeadLetterQueue.reprocessAll()` drains a point-in-time batch before submitting replays so immediate re-failures do not cause an infinite replay loop.

---

## 2. Core Entities & Mermaid Diagrams

### Class Diagram

```mermaid
classDiagram
    class NotificationChannel {
        <<enumeration>>
        EMAIL
        SMS
        PUSH
        SLACK
    }

    class NotificationPriority {
        <<enumeration>>
        CRITICAL
        HIGH
        NORMAL
        LOW
        +rank() int
    }

    class DeliveryStatus {
        <<enumeration>>
        PENDING
        DISPATCHING
        DELIVERED
        RETRY_SCHEDULED
        DEAD_LETTERED
        SKIPPED_OPT_OUT
        DEDUPLICATED
    }

    class NotificationChannelSender {
        <<interface>>
        +channel() NotificationChannel
        +send(NotificationRequest, RenderedNotification) int
    }

    class BaseChannelSender
    class RetryingChannelSender {
        -NotificationChannelSender delegate
        -ExponentialBackoffRetryPolicy retryPolicy
        +send(NotificationRequest, RenderedNotification) int
    }

    class ChannelSenderFactory {
        -EnumMap~NotificationChannel,NotificationChannelSender~ senders
        +register(NotificationChannelSender) void
        +getSender(NotificationChannel) NotificationChannelSender
    }

    class NotificationObserver {
        <<interface>>
        +onDelivered(NotificationRequest, DeliveryReceipt) void
        +onRetry(NotificationRequest, int, long, Throwable) void
        +onDeadLettered(DeadLetterEntry) void
        +onSkipped(NotificationRequest, String) void
        +onDeduplicated(NotificationRequest) void
    }

    class IdempotencyStore {
        -ConcurrentHashMap~String,CompletableFuture~ inflightOrDone
        +tryAcquire(String, CompletableFuture) boolean
    }

    class DeadLetterQueue {
        -ConcurrentLinkedDeque~DeadLetterEntry~ entries
        +enqueue(DeadLetterEntry) void
        +reprocessAll(NotificationDispatcher) List~CompletableFuture~
    }

    class NotificationDispatcher {
        -PriorityBlockingQueue~PrioritizedTask~ queue
        -UserPreferencesRepository preferencesRepo
        -TemplateEngine templateEngine
        -ChannelSenderFactory senderFactory
        +submit(NotificationRequest) CompletableFuture~DeliveryReceipt~
        +shutdownAndAwait(long, TimeUnit) void
    }

    NotificationChannelSender <|.. BaseChannelSender
    NotificationChannelSender <|.. RetryingChannelSender
    RetryingChannelSender o-- NotificationChannelSender : "decorates"
    ChannelSenderFactory o-- NotificationChannelSender : "manages"
    NotificationDispatcher --> ChannelSenderFactory : "resolves sender"
    NotificationDispatcher --> IdempotencyStore : "deduplicates"
    NotificationDispatcher --> DeadLetterQueue : "routes failures"
    NotificationDispatcher o-- NotificationObserver : "notifies"
```

### Notification Delivery Lifecycle State Diagram

```mermaid
stateDiagram-v2
    [*] --> PENDING : "submit(request)"
    PENDING --> DEDUPLICATED : "IdempotencyStore tryAcquire fails"
    PENDING --> DISPATCHING : "Worker dequeues by priority"
    DISPATCHING --> SKIPPED_OPT_OUT : "Global opt-out or channel disabled"
    DISPATCHING --> DELIVERED : "Sender succeeds"
    DISPATCHING --> RETRY_SCHEDULED : "TransientDeliveryException"
    RETRY_SCHEDULED --> DISPATCHING : "Backoff elapsed and attempts remain"
    RETRY_SCHEDULED --> DEAD_LETTERED : "Max attempts exhausted"
    DISPATCHING --> DEAD_LETTERED : "PermanentDeliveryException or TemplateRenderException"
    DELIVERED --> [*]
    SKIPPED_OPT_OUT --> [*]
    DEDUPLICATED --> [*]
    DEAD_LETTERED --> [*]
```

---

## 3. SOLID Principles & Design Patterns Applied

| Principle / Pattern | Where Applied | Why It Matters |
|---|---|---|
| **Single Responsibility (SRP)** | `TemplateEngine`, `UserPreferencesRepository`, `IdempotencyStore`, `DeadLetterQueue`, `NotificationDispatcher` | Template rendering, preference evaluation, deduplication, and queue dispatch evolve independently. |
| **Open/Closed (OCP)** | `NotificationChannelSender`, `NotificationObserver`, `ChannelTransport` | Adding WhatsApp or Webhook channels only requires registering a new `NotificationChannelSender`. |
| **Liskov Substitution (LSP)** | `RetryingChannelSender` and `BaseChannelSender` implement `NotificationChannelSender` | `NotificationDispatcher` works identically whether a sender is decorated with retry or not. |
| **Interface Segregation (ISP)** | `ChannelTransport` (single transmit method), `Sleeper` (single sleep method), `NotificationObserver` (default no-op callbacks) | Observers only override the lifecycle events they care about. |
| **Dependency Inversion (DIP)** | `NotificationDispatcher` depends on `NotificationChannelSender` and `ChannelTransport` abstractions | Unit tests inject deterministic in-memory transports and fake `Sleeper`s without hitting SMTP/SMS gateways. |
| **Strategy** | `EmailSender`, `SmsSender`, `PushSender`, `SlackSender` | Channel-specific delivery logic encapsulated behind one interface. |
| **Factory** | `ChannelSenderFactory` | Centralizes channel-to-sender lookup and decouples callers from concrete sender construction. |
| **Decorator** | `RetryingChannelSender` wrapping `NotificationChannelSender` | Composes exponential backoff retries around any channel sender without duplicating retry loops. |
| **Observer** | `NotificationObserver` list in `NotificationDispatcher` and `RetryingChannelSender` | Decouples metrics, auditing, and alerting from core dispatch logic. |

---

## 4. Thread Safety, Concurrency & Deadlock Prevention

1. **Atomic Idempotency Acquisition (`IdempotencyStore`):**
   - Uses `ConcurrentHashMap.putIfAbsent(idempotencyKey, future) == null` so concurrent callers racing with the same key serialize at the map bucket level; exactly one acquires dispatch ownership while duplicates immediately complete with `DEDUPLICATED`.
2. **Thread-Safe Priority Queue (`PriorityBlockingQueue`):**
   - `PrioritizedTask` compares `(priority.rank(), sequence)` where `sequence` comes from a monotonic `AtomicLong`, preventing priority starvation reordering within equal-priority tasks.
3. **Lock-Free Observer Iteration (`CopyOnWriteArrayList`):**
   - Observers can be registered/read safely across worker threads without locking the hot dispatch path.
4. **Thread-Safe DLQ Batch Replay (`DeadLetterQueue`):**
   - `ConcurrentLinkedDeque` handles concurrent failure enqueues from multiple workers.
   - `reprocessAll` drains existing entries into a local `List` *before* calling `dispatcher.submit`, avoiding infinite self-requeue loops when a replayed item fails permanently on another worker thread.
5. **Graceful Shutdown (`shutdownAndAwait`):**
   - Flips `accepting` to `false` first so in-flight queued tasks finish draining before worker threads terminate cleanly.

---

## 5. Extensibility & Trade-offs

- **Dedicated Retry Delay Queue vs. Worker-Thread Backoff:**
  - *Current:* `RetryingChannelSender` sleeps on the worker thread via `ExponentialBackoffRetryPolicy`. Simple and clean for moderate retry counts.
  - *Scale-up:* For high retry volumes with multi-minute backoffs, offload `RETRY_SCHEDULED` tasks to a `DelayQueue` / `TaskScheduler` so worker threads are never blocked sleeping.
- **Unbounded `PriorityBlockingQueue` vs. Bounded Backpressure:**
  - *Trade-off:* `PriorityBlockingQueue` is unbounded by default; in production, pair with an `AtomicInteger` admission counter (or semaphore) to shed `LOW` priority traffic under extreme load.
- **Idempotency TTL:**
  - *Trade-off:* In-memory `ConcurrentHashMap` grows over time; production systems pair it with a TTL cache (or Redis `SET NX EX`) so keys expire after 24–72 hours.

---

## 6. Time & Space Complexity + Interview Rapid-Fire Q&A

### Complexity Analysis
- **`submit(request)`:** $O(1)$ idempotency lookup + $O(\log N)$ heap insert into `PriorityBlockingQueue` ($N$ = queued tasks).
- **Worker Dequeue:** $O(\log N)$ poll from `PriorityBlockingQueue`.
- **Template Substitution:** $O(L)$ where $L$ is template length.
- **Space Complexity:** $O(N + K + D)$ where $N$ is queued tasks, $K$ is tracked idempotency keys, and $D$ is DLQ size.

### Rapid-Fire Q&A
1. **Q: Why separate `TransientDeliveryException` from `PermanentDeliveryException`?**
   *A:* Retrying invalid emails or malformed payloads wastes provider quota and delays failure visibility. Typed exception hierarchy lets the retry decorator fail fast on permanent errors.
2. **Q: How do you ensure FIFO order among tasks with the same `NotificationPriority`?**
   *A:* `PriorityBlockingQueue` is a binary heap (not stable). Adding a monotonic `AtomicLong sequence` tie-breaker in `compareTo` guarantees strict FIFO within each priority tier.
3. **Q: Why inject a `Sleeper` into `ExponentialBackoffRetryPolicy`?**
   *A:* It decouples backoff computation from `Thread.sleep`, allowing deterministic unit tests to verify `[10ms, 20ms, ...]` backoff schedules in microseconds without flaky or slow tests.

---

## 7. Compile & Run Instructions

```bash
mkdir -p /tmp/lld_classes/82_notification_framework
javac -d /tmp/lld_classes/82_notification_framework /Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/82_notification_framework/NotificationFramework.java
java -cp /tmp/lld_classes/82_notification_framework NotificationFramework
```
