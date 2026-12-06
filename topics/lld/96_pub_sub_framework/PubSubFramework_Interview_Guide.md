# Pub-Sub Messaging Framework — Low-Level Design Interview Guide

## 1. Clarifying Questions & Requirements

### Clarifying Questions to Ask the Interviewer
1. **Delivery Semantics & Ordering:** Do subscribers require strict FIFO ordering per topic, or is unordered parallel fan-out acceptable? *(Design choice: Strict monotonic offset ordering per topic and per subscriber).*
2. **Slow Consumer Isolation:** Should a slow or blocking subscriber degrade publisher latency or stall fast subscribers on the same topic? *(Design choice: No — asynchronous isolated per-subscriber actor mailboxes guarantee head-of-line isolation).*
3. **Sync vs. Async Modes:** Do any subscribers (e.g., critical local audit hooks) require synchronous execution on the publisher thread? *(Design choice: Support both `DispatchMode.SYNC` and `DispatchMode.ASYNC_ISOLATED`).*
4. **Failure Handling & Replay:** What happens when a subscriber throws an exception? Should we support retries, a Dead-Letter Queue (DLQ), and offset-based replay? *(Design choice: Configurable `DeliveryPolicy` retries + DLQ isolation + bounded retained log for offset replay).*
5. **Scale & Lifecycle:** Single-JVM in-process broker, and how should shutdown behave? *(Design choice: In-memory multi-threaded broker with graceful drain on `shutdown(timeout, unit)`).*

### Functional Requirements (FR)
- Create, lookup, and delete named `Topic` instances.
- Publish typed `Message<T>` payloads with optional metadata headers and monotonically assigned per-topic `offset`.
- Subscribe and unsubscribe dynamically with optional `MessageFilter` predicates and optional `replayFromOffset`.
- Support `SYNC` and `ASYNC_ISOLATED` dispatch modes.
- Retry failed deliveries per `DeliveryPolicy` and route exhausted failures to a Dead-Letter Queue (`DeadLetterRecord`).
- Support graceful broker shutdown that rejects new publishes while draining queued messages.

### Non-Functional Requirements & Core Invariants (NFR)
- **Slow-Consumer Isolation:** A slow subscriber (`Thread.sleep` / slow I/O) must **never** block publishers or fast subscribers.
- **Per-Subscriber FIFO Ordering:** For any single subscriber, messages with offsets `i < j` are delivered in order `i` before `j` without concurrent re-entrancy on that subscriber's callback.
- **No Lost Wakeups:** The actor mailbox `draining` flag uses a double-checked CAS loop so messages enqueued concurrently with drain completion are always processed.
- **Error Isolation:** Exceptions thrown by one subscriber never crash the dispatcher thread or prevent delivery to healthy subscribers.

---

## 2. Core Entities & Mermaid Diagrams

### Class Diagram
```mermaid
classDiagram
    class PubSubBroker {
        -ConcurrentHashMap~String, Topic~ topics
        -CopyOnWriteArrayList~DeadLetterRecord~ deadLetterQueue
        -ExecutorService dispatchExecutor
        -AtomicBoolean shutdown
        +createTopic(name) Topic
        +subscribe(topic, subscriber, filter, mode, policy, replayOffset) SubscriberRegistration
        +unsubscribe(topic, subscriberId) boolean
        +publish(topic, payload, headers) Message
        +replay(topic, subscriberId, fromOffset) void
        +shutdown(timeout, unit) boolean
    }

    class Topic {
        -String name
        -AtomicLong nextOffset
        -ConcurrentHashMap~String, SubscriberRegistration~ subscribers
        -List~Message~ retainedLog
        -ReentrantLock publishLock
        +publish(payload, headers) Message
        +addSubscriber(reg, replayFromOffset) void
        +removeSubscriber(subscriberId) boolean
        +replay(subscriberId, fromOffset) void
    }

    class SubscriberRegistration {
        -Subscriber subscriber
        -MessageFilter filter
        -DispatchMode dispatchMode
        -DeliveryPolicy deliveryPolicy
        -ConcurrentLinkedQueue~Message~ mailbox
        -AtomicBoolean draining
        -ReentrantLock deliveryLock
        +dispatch(message) void
        -drainMailbox() void
        -deliverWithRetry(message) void
    }

    class Message~T~ {
        -String messageId
        -String topicName
        -T payload
        -Map~String, String~ headers
        -Instant timestamp
        -long offset
    }

    class Subscriber {
        <<interface>>
        +getId() String
        +onMessage(message) void
    }

    class MessageFilter {
        <<interface>>
        +matches(message) boolean
        +and(other) MessageFilter
    }

    class DeadLetterRecord {
        -String topicName
        -String subscriberId
        -Message message
        -String errorMessage
        -int attempts
        -Instant failedAt
    }

    PubSubBroker "1" --> "*" Topic : manages
    PubSubBroker "1" --> "*" DeadLetterRecord : records
    Topic "1" --> "*" SubscriberRegistration : fans out to
    Topic "1" --> "*" Message : retains
    SubscriberRegistration --> Subscriber : invokes
    SubscriberRegistration --> MessageFilter : filters via
```

### Dispatch & Mailbox State Diagram
```mermaid
stateDiagram-v2
    [*] --> Idle : "Subscribed (draining=false)"
    Idle --> Scheduled : "enqueue + CAS(false -> true)"
    Scheduled --> Draining : "Executor picks up drainMailbox()"
    Draining --> Draining : "poll() != null -> deliverWithRetry()"
    Draining --> Idle : "poll() == null -> draining=false"
    Draining --> Deactivated : "unsubscribe() / shutdown()"
    Idle --> Deactivated : "unsubscribe() / shutdown()"
    Deactivated --> [*]
```

---

## 3. SOLID Principles & Design Patterns Applied

| Pattern / Principle | Where Applied | Why It Matters |
|---|---|---|
| **Observer Pattern** | `Topic` -> `SubscriberRegistration` -> `Subscriber` | Decouples message producers from dynamic consumers. |
| **Mediator / Broker Pattern** | `PubSubBroker` | Centralizes topic lifecycle, routing, DLQ handling, and graceful shutdown so publishers and subscribers have zero direct coupling. |
| **Actor Mailbox Pattern** | `SubscriberRegistration` (`ConcurrentLinkedQueue` + `AtomicBoolean draining`) | Serializes delivery per subscriber while allowing thousands of subscribers to share an `ExecutorService` without dedicating 1 OS thread per subscriber. |
| **Strategy / Specification** | `MessageFilter`, `DispatchMode`, `DeadLetterHandler` | Pluggable filtering (`acceptAll`, `headerEquals`, composable `and`), dispatch behavior, and failure handling without modifying `Topic`. |
| **Single Responsibility (SRP)** | `Topic` (offsetting & retention), `SubscriberRegistration` (filtering, mailbox, retry), `PubSubBroker` (orchestration) | Clean separation prevents locking/lifecycle bloat in a single god class. |
| **Dependency Inversion (DIP)** | `PubSubBroker` depends on `Subscriber`, `MessageFilter`, `ExecutorService`, and `DeadLetterHandler` abstractions | Easy to inject custom executors, mock subscribers, or external DLQ sinks. |

---

## 4. Thread Safety, Concurrency & Deadlock Prevention

1. **Atomic Offset Assignment + Ordered Enqueue (`Topic.publishLock`):**
   - Assigning `offset = nextOffset.getAndIncrement()`, appending to `retainedLog`, and dispatching into each subscriber's mailbox happen inside `Topic.publishLock`.
   - Why? Without this lock, Thread A could grab offset `0` and Thread B offset `1`, then Thread B could enqueue into a subscriber mailbox *before* Thread A, inverting offsets!
   - Importantly, `publishLock` **never** invokes user `Subscriber.onMessage(...)` for `ASYNC_ISOLATED` subscribers — it only performs a non-blocking `mailbox.offer(msg)`, keeping the critical section in nanoseconds.

2. **Double-Checked Actor Drain Loop (Zero Lost Wakeups):**
   - In `SubscriberRegistration.drainMailbox()`, after setting `draining.set(false)` in `finally`, the worker re-checks `if (active.get() && !mailbox.isEmpty()) scheduleDrain();`.
   - This eliminates the classic race where a producer offers a message right after `mailbox.poll()` returned `null` and right before `draining.set(false)`.

3. **Thread Isolation with Virtual Threads:**
   - By default, `PubSubBroker` uses `Executors.newVirtualThreadPerTaskExecutor()`. Even if a slow subscriber blocks on I/O or `Thread.sleep`, fast subscribers run on independent virtual threads with zero thread-pool starvation.

4. **Per-Subscriber `deliveryLock`:**
   - Protects `subscriber.onMessage()` so even if `replay()` or mixed `SYNC`/`ASYNC` modes ever touch the same registration, callbacks for a single subscriber never execute concurrently.

5. **Lock Ordering / Deadlock Avoidance:**
   - `Topic.publishLock` -> `SubscriberRegistration.dispatch()` (lock-free `offer` for async) -> `Executor.execute`.
   - `drainMailbox()` acquires `SubscriberRegistration.deliveryLock` and **never** acquires `Topic.publishLock`. Because the lock graph is strictly acyclic, deadlocks between publishers and consumers are impossible.

---

## 5. Extensibility & Trade-offs

- **Bounded Backpressure vs. Unbounded `ConcurrentLinkedQueue`:**
  - *Current:* Uses `ConcurrentLinkedQueue` for lock-free non-blocking enqueue.
  - *Trade-off:* A permanently stalled subscriber could grow memory unboundedly. *Extension:* Replace with a bounded ring buffer / `ArrayBlockingQueue` and enforce a `BackpressurePolicy` (`DROP_OLDEST`, `DROP_NEWEST`, `BLOCK_PUBLISHER`, or `MOVE_TO_DLQ`).
- **Virtual Threads vs. Bounded Worker Pool:**
  - *Current:* Virtual thread per active drain task prevents slow-consumer thread starvation.
  - *Trade-off:* High CPU-bound fan-out should swap in a bounded `ForkJoinPool` or `ThreadPoolExecutor` via the overloaded `PubSubBroker(ExecutorService, ...)` constructor.
- **Wildcard Topic Routing (`orders.*`):**
  - Can be added by introducing a `TopicMatcher` trie inside `PubSubBroker.publish()` without changing `Topic` or `SubscriberRegistration`.
- **At-Least-Once Persistence:**
  - `retainedLog` can be backed by a segmented append-only file log (`WriteAheadLog`) and durable consumer offset store.

---

## 6. Time/Space Complexity & Interview Rapid-Fire Q&A

| Operation | Time Complexity | Space Complexity | Notes |
|---|---|---|---|
| `createTopic` / `getTopic` | $O(1)$ avg | $O(1)$ | `ConcurrentHashMap` lookup |
| `publish` (Async, $S$ subscribers) | $O(S)$ | $O(S)$ mailbox refs | Lock-free `offer` per subscriber |
| `subscribe` (with $R$ replayed msgs) | $O(R)$ | $O(1)$ | Replay scans `retainedLog` |
| `unsubscribe` | $O(1)$ | $O(1)$ | Removes from map & clears mailbox |
| Retained log memory per topic | — | $O(\min(N, K))$ | Bounded by `maxRetainedMessages = K` |

### Rapid-Fire Interview Q&A
- **Q: Why not spawn a dedicated `Thread` per subscriber?**
  - *A:* With 10,000 subscribers, 10,000 idle OS threads waste ~10 GB of stack memory and cause context-switch thrashing. The Actor Mailbox pattern schedules onto a shared executor only when `mailbox` transitions from empty to non-empty.
- **Q: How do you guarantee messages aren't lost if `draining` flips to `false`?**
  - *A:* Double-checked flag: set `draining.set(false)` in `finally`, then re-check `!mailbox.isEmpty()` and re-trigger `scheduleDrain()` via `compareAndSet(false, true)`.
- **Q: What happens if `Subscriber.onMessage()` calls `broker.publish()` (re-entrant publish)?**
  - *A:* For `ASYNC_ISOLATED` subscribers, `drainMailbox()` does not hold `Topic.publishLock`, so re-entrant publishing to the same or another topic works without deadlocking! (For `SYNC` subscribers, publishing to the *same* topic from the same thread works because `ReentrantLock` is reentrant, though async is preferred to avoid deep call stacks).

---

## 7. Compile & Run

```bash
mkdir -p /tmp/lld_classes/96_pub_sub_framework
javac -d /tmp/lld_classes/96_pub_sub_framework lld/96_pub_sub_framework/PubSubFramework.java
java -cp /tmp/lld_classes/96_pub_sub_framework PubSubFramework
```
