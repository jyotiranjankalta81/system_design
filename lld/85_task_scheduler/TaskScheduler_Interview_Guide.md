# 85. Design a Task Scheduler — Complete LLD Interview Guide

> **Priority:** P1 | **Key Concepts:** `PriorityQueue` (Min-Heap ordered by `nextRunTimeMs`), `ReentrantLock` + `Condition.awaitNanos()`, Wakeup on Earlier Task Insertion, One-Shot / Fixed-Rate / Fixed-Delay Recurring Tasks, Cancellation, Worker Dispatch  
> **Code:** [TaskSchedulerSystem.java](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/85_task_scheduler/TaskSchedulerSystem.java)

---

## 1. Interview Clarifying Questions & Requirements

### Questions to Ask in the First 5 Minutes
1. **Task Types:** Should we support one-shot delayed tasks (`schedule`), fixed-rate (`scheduleAtFixedRate`), and fixed-delay (`scheduleWithFixedDelay`) recurring tasks? *(Yes.)*
2. **Thread Separation:** Should the dispatcher thread block running user tasks, or hand ready tasks off to a worker pool? *(Dispatch to a worker pool so slow tasks never delay other scheduled tasks!)*
3. **Rescheduling Semantics:**
   - **Fixed-Rate:** `nextRun = previousScheduledTime + period` (or catch-up/skip policy).
   - **Fixed-Delay:** `nextRun = taskFinishTime + delay` — scheduled *only after* the execution completes so overlapping runs of the same fixed-delay task are impossible.
4. **Wakeup Efficiency:** How does the dispatcher avoid busy-polling `Thread.sleep(10)`? *(Use `Condition.awaitNanos(waitNanos)` until `queue.peek().nextRunTimeMs`, and call `condition.signal()` whenever a newly inserted task has an earlier `nextRunTimeMs`!)*
5. **Cancellation & Shutdown:** Must callers be able to cancel pending/recurring tasks via a `ScheduledTaskHandle`? *(Yes.)*

---

## 2. Core Entities & Class Diagram

```mermaid
classDiagram
    class SchedulePolicy {
        <<enumeration>>
        ONE_SHOT
        FIXED_RATE
        FIXED_DELAY
    }

    class ClockSource {
        <<interface>>
        +nowMs() long
    }

    class ScheduledTaskHandle {
        -String taskId
        -AtomicBoolean cancelled
        -AtomicInteger executionCount
        +cancel() boolean
        +isCancelled() boolean
        +getExecutionCount() int
    }

    class ScheduledTask {
        -String taskId
        -Runnable action
        -SchedulePolicy policy
        -long periodOrDelayMs
        -long nextRunTimeMs
        -ScheduledTaskHandle handle
        +compareTo(ScheduledTask) int
    }

    class TaskScheduler {
        -PriorityQueue~ScheduledTask~ queue
        -ReentrantLock lock
        -Condition earliestChanged
        -ExecutorService workers
        -Thread dispatcherThread
        -ClockSource clock
        +schedule(Runnable, long delayMs) ScheduledTaskHandle
        +scheduleAtFixedRate(Runnable, long initialDelayMs, long periodMs) ScheduledTaskHandle
        +scheduleWithFixedDelay(Runnable, long initialDelayMs, long delayMs) ScheduledTaskHandle
        +shutdown()
    }

    TaskScheduler *-- ScheduledTask : min-heap ordered by nextRunTimeMs
    TaskScheduler --> ClockSource
    ScheduledTask --> SchedulePolicy
    ScheduledTask *-- ScheduledTaskHandle
```

---

## 3. Concurrency Architecture & Core Algorithms

### Why `PriorityQueue` + `ReentrantLock` + `Condition`?
- `PriorityQueue<ScheduledTask>` orders tasks by `(nextRunTimeMs, sequenceNumber)` in $O(\log N)$ insertion and $O(1)$ peek.
- **Zero Busy-Waiting:**
  1. Dispatcher acquires `lock`.
  2. While `!stopped && queue.isEmpty()` -> `earliestChanged.await()`.
  3. Peek head `top = queue.peek()`. Compute `waitMs = top.nextRunTimeMs - clock.nowMs()`.
  4. If `waitMs > 0` -> `earliestChanged.await(waitMs, MILLISECONDS)`.
  5. If `waitMs <= 0` -> `queue.poll()` and dispatch to worker pool!
- **Early-Task Preemption:** When a caller schedules a task whose `nextRunTimeMs` is earlier than the current heap head (or heap was empty), it calls `earliestChanged.signal()`, waking the dispatcher immediately to recompute the shorter sleep duration!

### Preventing Fixed-Rate Drift & Fixed-Delay Overlap
- **Fixed-Rate:** Re-enqueues with `nextRunTimeMs = currentScheduledTime + periodMs` (never `now + periodMs`), avoiding cumulative scheduling drift.
- **Fixed-Delay:** Does **not** re-enqueue before execution. The worker runs `action.run()`, and inside a `finally` block (if `!handle.isCancelled() && !stopped`), computes `clock.nowMs() + delayMs` and re-enqueues! Thus a slow task taking 500 ms with a 100 ms fixed delay will never overlap with itself.

---

## 4. Edge Cases & SOLID Principles

- **Exception Isolation:** If a recurring task throws a `RuntimeException`, we record/catch it cleanly inside the worker wrapper without killing the dispatcher thread! (Optionally configurable to stop or continue; in our implementation we capture last error on the handle and stop recurring if uncaught, or keep dispatcher completely isolated.)
- **Cancellation of Head Task:** Cancelled tasks are marked `cancelled = true` atomically ($O(1)$ without $O(N)$ heap removal) and lazily skipped on `poll()`.
- **Deterministic Testing (`SimulatedClock`):** Abstracting time behind `ClockSource` allows testing exact fixed-rate vs fixed-delay timelines deterministically without `Thread.sleep` flakiness.

---

## 5. Complexity & Interview Rapid-Fire Q&A

| Operation | Complexity |
| :--- | :--- |
| `schedule(...)` | $O(\log N)$ |
| `peek` next task | $O(1)$ |
| `cancel()` (lazy tombstone) | $O(1)$ |
| Space | $O(N)$ active tasks |

**Q1: Why lazy cancellation (`cancelled` flag) instead of `queue.remove(task)`?**  
*A:* `PriorityQueue.remove(Object)` is $O(N)$ linear scan. Lazy flag marking is $O(1)$ and discards dead entries when they surface at the heap root (or triggers periodic compaction if cancelled ratio exceeds 50%).

**Q2: What happens if you scale to 10 million scheduled tasks?**  
*A:* Replace a single min-heap with a **Hierarchical Timing Wheel** (Kafka/Netty style) for $O(1)$ insert/cancel, or partition tasks across multiple shard queues / distributed DB + lease-based workers.

---

## 6. How to Compile & Run

```bash
javac -d /tmp/lld_85 lld/85_task_scheduler/TaskSchedulerSystem.java
java -cp /tmp/lld_85 TaskSchedulerSystem
```
