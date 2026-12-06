# 84. Design a Thread Pool Executor — Complete LLD Interview Guide

> **Priority:** P1 | **Key Concepts:** Custom Bounded `BlockingQueue` (`ReentrantLock` + `Condition`), Core vs Max Pool Sizing, `RejectedExecutionHandler` Strategies, `TaskFuture` Result/Exception Propagation, Graceful `shutdown()` vs `shutdownNow()`  
> **Code:** [CustomThreadPoolExecutor.java](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/84_thread_pool_executor/CustomThreadPoolExecutor.java)

---

## 1. Interview Clarifying Questions & Requirements

### Questions to Ask in the First 5 Minutes
1. **Queue Semantics:** Should the task queue be bounded to prevent OOM under overload? *(Yes—custom `BoundedBlockingQueue<T>` implemented from scratch using `ReentrantLock` + `notEmpty`/`notFull` `Condition`s.)*
2. **Pool Sizing Policy:** How do `corePoolSize`, `maxPoolSize`, and `keepAliveTime` interact? *(1. Grow workers up to `corePoolSize`; 2. Enqueue into bounded queue; 3. If queue is full, spawn burst workers up to `maxPoolSize`; 4. If at `maxPoolSize` and queue full, invoke `RejectedExecutionHandler`.)*
3. **Rejection Policies:** Which saturation policies should be supported? *(`AbortPolicy`, `CallerRunsPolicy`, `DiscardOldestPolicy`, `DiscardPolicy`.)*
4. **Return Values & Exceptions:** Do we need `submit(Callable<T>)` returning a `TaskFuture<T>` with blocking `get()` and exception propagation? *(Yes.)*
5. **Lifecycle & Shutdown:** Must `shutdown()` finish queued tasks while rejecting new ones, whereas `shutdownNow()` interrupts running workers and drains queued tasks? *(Yes.)*

---

## 2. Core Entities & Class Diagram

```mermaid
classDiagram
    class BoundedBlockingQueue~T~ {
        -Object[] items
        -int head, tail, count
        -ReentrantLock lock
        -Condition notEmpty
        -Condition notFull
        +offer(T item) boolean
        +put(T item) void
        +take() T
        +poll(long timeoutNanos) T
        +drainTo(List~T~ dest) int
    }

    class RejectedExecutionHandler {
        <<interface>>
        +rejectedExecution(Runnable task, CustomPool executor)
    }

    class AbortPolicy
    class CallerRunsPolicy
    class DiscardOldestPolicy

    class TaskFuture~T~ {
        -T result
        -Throwable failure
        -boolean done
        -boolean cancelled
        +get() T
        +get(long timeout, TimeUnit unit) T
        +isDone() boolean
    }

    class CustomPool {
        -int corePoolSize
        -int maxPoolSize
        -long keepAliveNanos
        -BoundedBlockingQueue~Runnable~ workQueue
        -Set~Worker~ workers
        -PoolState state
        -ReentrantLock mainLock
        -Condition terminationCondition
        +execute(Runnable task)
        +submit(Callable~T~ task) TaskFuture~T~
        +shutdown()
        +shutdownNow() List~Runnable~
        +awaitTermination(long timeout, TimeUnit unit) boolean
    }

    class Worker {
        -Runnable firstTask
        -Thread thread
        +run()
    }

    RejectedExecutionHandler <|.. AbortPolicy
    RejectedExecutionHandler <|.. CallerRunsPolicy
    RejectedExecutionHandler <|.. DiscardOldestPolicy
    CustomPool *-- BoundedBlockingQueue
    CustomPool *-- Worker
    CustomPool --> RejectedExecutionHandler
    CustomPool ..> TaskFuture : creates
```

---

## 3. SOLID Principles & Design Patterns Applied

1. **Strategy Pattern (`RejectedExecutionHandler`):** Overload behavior (`AbortPolicy`, `CallerRunsPolicy`, `DiscardOldestPolicy`) is decoupled from pool scheduling. Swapping policies requires zero changes to `CustomPool`.
2. **Future / Promise Pattern (`TaskFuture<V>`):** Encapsulates asynchronous completion, thread-safe condition waiting (`get()` / timed `get()`), and `ExecutionException` wrapping.
3. **Producer–Consumer (`BoundedBlockingQueue<T>`):** Circular ring buffer protected by a single `ReentrantLock` with two separate `Condition` objects (`notEmpty`, `notFull`) so producers only wake consumers and vice versa.
4. **Worker Lifecycle Template (`runWorker`):** Separates task retrieval (`getTask()`), uncaught-exception isolation (a throwing task must not kill the pool silently without replacing/accounting for the worker), and clean worker retirement (`processWorkerExit()`).

---

## 4. Concurrency, Thread Safety & Edge Cases

1. **Why Circular Ring Buffer + Two `Condition`s?**
   - Avoids per-node heap allocation (`LinkedBlockingQueue` allocates a node per task) and avoids waking all threads on `notifyAll()` (which `synchronized` wait/notify suffers from).
2. **Core vs Non-Core Worker Idle Timeout:**
   - Workers above `corePoolSize` use `workQueue.poll(keepAliveNanos)` instead of blocking indefinitely on `take()`, allowing burst workers to retire cleanly when traffic subsides.
   - Subtle edge case: if `shutdown()` is called while idle workers are blocked in `take()` or `poll()`, `interruptIdleWorkers()` or poisoning/state-check wakes them so `awaitTermination` does not hang!
3. **Worker Exception Isolation:**
   - If user code throws a `RuntimeException`, `runWorker` catches it (or records it in `TaskFuture`), completes the task, and exits the worker safely in `finally` — decrementing `workerCount` and spawning a replacement worker if tasks remain in `workQueue`!
4. **Preventing Lost Shutdown Signals:**
   - Every worker exit checks `state == SHUTDOWN && workQueue.isEmpty() && workers.isEmpty()`, transitioning to `TERMINATED` and calling `terminationCondition.signalAll()`.

---

## 5. Complexity Analysis & Interview Rapid-Fire Q&A

| Operation | Complexity | Notes |
| :--- | :--- | :--- |
| `BoundedBlockingQueue.offer/take` | $O(1)$ | Circular array index wrap |
| `execute(Runnable)` | $O(1)$ | Lock-protected counter & queue push |
| `shutdownNow()` | $O(W + Q)$ | Interrupts `W` workers, drains `Q` tasks |

**Q1: Why does `ThreadPoolExecutor` fill the queue *before* scaling from `corePoolSize` to `maxPoolSize`?**  
*A:* Spawning OS threads is expensive (~1 MB stack + kernel allocation). Queuing absorbs brief bursts cheaply; extra threads are only created when the queue saturates.

**Q2: What happens if you use an unbounded queue with `maxPoolSize > corePoolSize`?**  
*A:* `offer()` never returns `false`, so `maxPoolSize` is never reached — `maxPoolSize` becomes dead configuration!

**Q3: Why can `CallerRunsPolicy` cause deadlock if misused?**  
*A:* If a task submits another task to the *same* pool and waits for it (nested fork-join), or if the UI/acceptor thread runs a slow blocking task directly, latency spikes; however, it naturally provides **backpressure** by throttling the producer thread.

---

## 6. How to Compile & Run

```bash
javac -d /tmp/lld_84 lld/84_thread_pool_executor/CustomThreadPoolExecutor.java
java -cp /tmp/lld_84 CustomThreadPoolExecutor
```
