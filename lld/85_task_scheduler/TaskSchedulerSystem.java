import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe Task Scheduler (LLD 85):
 * - PriorityQueue min-heap ordered by (nextRunTimeMs, sequence)
 * - ReentrantLock + Condition wait with immediate signal() when an earlier task is scheduled
 * - Supports ONE_SHOT, FIXED_RATE (drift-free), and FIXED_DELAY (non-overlapping)
 * - Worker ExecutorService separates task execution from dispatcher timing loop
 * - O(1) lazy cancellation via ScheduledTaskHandle
 */
public class TaskSchedulerSystem {

    public enum SchedulePolicy {
        ONE_SHOT,
        FIXED_RATE,
        FIXED_DELAY
    }

    public interface ClockSource {
        long nowMs();
    }

    public static final class SystemClock implements ClockSource {
        @Override
        public long nowMs() {
            return System.currentTimeMillis();
        }
    }

    public static final class ScheduledTaskHandle {
        private final String taskId;
        private final AtomicBoolean cancelled = new AtomicBoolean(false);
        private final AtomicInteger executionCount = new AtomicInteger(0);
        private final AtomicReference<Throwable> lastError = new AtomicReference<>();

        public ScheduledTaskHandle(String taskId) {
            this.taskId = taskId;
        }

        public String getTaskId() { return taskId; }
        public boolean cancel() { return cancelled.compareAndSet(false, true); }
        public boolean isCancelled() { return cancelled.get(); }
        public int getExecutionCount() { return executionCount.get(); }
        public Throwable getLastError() { return lastError.get(); }

        void recordExecution() { executionCount.incrementAndGet(); }
        void recordError(Throwable t) { lastError.set(t); }
    }

    private static final class ScheduledTask implements Comparable<ScheduledTask> {
        final long sequence;
        final Runnable action;
        final SchedulePolicy policy;
        final long intervalMs;
        final ScheduledTaskHandle handle;
        long nextRunTimeMs;

        ScheduledTask(
                long sequence,
                Runnable action,
                SchedulePolicy policy,
                long intervalMs,
                long nextRunTimeMs,
                ScheduledTaskHandle handle) {
            this.sequence = sequence;
            this.action = action;
            this.policy = policy;
            this.intervalMs = intervalMs;
            this.nextRunTimeMs = nextRunTimeMs;
            this.handle = handle;
        }

        @Override
        public int compareTo(ScheduledTask other) {
            int cmp = Long.compare(this.nextRunTimeMs, other.nextRunTimeMs);
            return cmp != 0 ? cmp : Long.compare(this.sequence, other.sequence);
        }
    }

    public static final class TaskScheduler implements AutoCloseable {
        private final ClockSource clock;
        private final PriorityQueue<ScheduledTask> queue = new PriorityQueue<>();
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition earliestChanged = lock.newCondition();
        private final ExecutorService workers;
        private final Thread dispatcher;
        private final AtomicLong seqGen = new AtomicLong(1);
        private volatile boolean stopped = false;

        public TaskScheduler(int workerThreads) {
            this(workerThreads, new SystemClock());
        }

        public TaskScheduler(int workerThreads, ClockSource clock) {
            if (workerThreads <= 0) {
                throw new IllegalArgumentException("workerThreads must be > 0");
            }
            this.clock = Objects.requireNonNull(clock, "clock");
            this.workers = Executors.newFixedThreadPool(workerThreads);
            this.dispatcher = new Thread(this::dispatchLoop, "task-scheduler-dispatcher");
            this.dispatcher.start();
        }

        public ScheduledTaskHandle schedule(Runnable task, long delayMs) {
            Objects.requireNonNull(task, "task");
            if (delayMs < 0) throw new IllegalArgumentException("delayMs < 0");
            return enqueueNew(task, SchedulePolicy.ONE_SHOT, 0L, clock.nowMs() + delayMs);
        }

        public ScheduledTaskHandle scheduleAtFixedRate(Runnable task, long initialDelayMs, long periodMs) {
            Objects.requireNonNull(task, "task");
            if (initialDelayMs < 0 || periodMs <= 0) {
                throw new IllegalArgumentException("Invalid initialDelayMs or periodMs");
            }
            return enqueueNew(task, SchedulePolicy.FIXED_RATE, periodMs, clock.nowMs() + initialDelayMs);
        }

        public ScheduledTaskHandle scheduleWithFixedDelay(Runnable task, long initialDelayMs, long delayMs) {
            Objects.requireNonNull(task, "task");
            if (initialDelayMs < 0 || delayMs <= 0) {
                throw new IllegalArgumentException("Invalid initialDelayMs or delayMs");
            }
            return enqueueNew(task, SchedulePolicy.FIXED_DELAY, delayMs, clock.nowMs() + initialDelayMs);
        }

        private ScheduledTaskHandle enqueueNew(
                Runnable action, SchedulePolicy policy, long intervalMs, long firstRunMs) {
            long seq = seqGen.getAndIncrement();
            ScheduledTaskHandle handle = new ScheduledTaskHandle("task-" + seq);
            ScheduledTask st = new ScheduledTask(seq, action, policy, intervalMs, firstRunMs, handle);
            enqueueTask(st);
            return handle;
        }

        private void enqueueTask(ScheduledTask st) {
            lock.lock();
            try {
                if (stopped || st.handle.isCancelled()) {
                    return;
                }
                ScheduledTask prevHead = queue.peek();
                queue.offer(st);
                if (prevHead == null || st.nextRunTimeMs < prevHead.nextRunTimeMs) {
                    earliestChanged.signalAll();
                }
            } finally {
                lock.unlock();
            }
        }

        private void dispatchLoop() {
            while (!stopped) {
                ScheduledTask ready = null;
                lock.lock();
                try {
                    while (!stopped) {
                        ScheduledTask head = queue.peek();
                        if (head == null) {
                            earliestChanged.await();
                            continue;
                        }
                        if (head.handle.isCancelled()) {
                            queue.poll();
                            continue;
                        }
                        long waitMs = head.nextRunTimeMs - clock.nowMs();
                        if (waitMs > 0) {
                            earliestChanged.await(waitMs, TimeUnit.MILLISECONDS);
                            continue;
                        }
                        ready = queue.poll();
                        if (ready != null && ready.policy == SchedulePolicy.FIXED_RATE && !ready.handle.isCancelled()) {
                            // Drift-free next scheduled tick
                            ScheduledTask nextTick = new ScheduledTask(
                                    seqGen.getAndIncrement(),
                                    ready.action,
                                    SchedulePolicy.FIXED_RATE,
                                    ready.intervalMs,
                                    ready.nextRunTimeMs + ready.intervalMs,
                                    ready.handle);
                            queue.offer(nextTick);
                        }
                        break;
                    }
                } catch (InterruptedException ignored) {
                    if (stopped) {
                        break;
                    }
                } finally {
                    lock.unlock();
                }

                if (ready != null && !ready.handle.isCancelled() && !stopped) {
                    final ScheduledTask taskToRun = ready;
                    workers.execute(() -> executeTask(taskToRun));
                }
            }
        }

        private void executeTask(ScheduledTask st) {
            if (st.handle.isCancelled() || stopped) {
                return;
            }
            try {
                st.action.run();
                st.handle.recordExecution();
            } catch (Throwable t) {
                st.handle.recordError(t);
            } finally {
                if (st.policy == SchedulePolicy.FIXED_DELAY && !st.handle.isCancelled() && !stopped) {
                    ScheduledTask next = new ScheduledTask(
                            seqGen.getAndIncrement(),
                            st.action,
                            SchedulePolicy.FIXED_DELAY,
                            st.intervalMs,
                            clock.nowMs() + st.intervalMs,
                            st.handle);
                    enqueueTask(next);
                }
            }
        }

        public void shutdown() {
            lock.lock();
            try {
                stopped = true;
                queue.clear();
                earliestChanged.signalAll();
            } finally {
                lock.unlock();
            }
            dispatcher.interrupt();
            workers.shutdown();
        }

        public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
            dispatcher.join(unit.toMillis(timeout));
            return workers.awaitTermination(timeout, unit);
        }

        @Override
        public void close() {
            shutdown();
        }
    }

    // ========================== Self-Test Suite ==========================

    private static void check(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError("FAILED: " + msg);
        }
    }

    public static void main(String[] args) throws Exception {
        try (TaskScheduler scheduler = new TaskScheduler(4)) {
            // 1. Earlier task preempts later task immediately
            List<String> order = Collections.synchronizedList(new ArrayList<>());
            CountDownLatch orderLatch = new CountDownLatch(2);
            scheduler.schedule(() -> {
                order.add("LATER");
                orderLatch.countDown();
            }, 140);
            Thread.sleep(15);
            scheduler.schedule(() -> {
                order.add("EARLIER");
                orderLatch.countDown();
            }, 25);
            check(orderLatch.await(2, TimeUnit.SECONDS), "Both one-shot tasks should run");
            check(order.equals(List.of("EARLIER", "LATER")), "Earlier task must preempt later task, got " + order);

            // 2. Cancellation prevents execution
            AtomicInteger cancelledRuns = new AtomicInteger(0);
            ScheduledTaskHandle cancelHandle = scheduler.schedule(cancelledRuns::incrementAndGet, 120);
            check(cancelHandle.cancel(), "Cancel should succeed");
            Thread.sleep(170);
            check(cancelledRuns.get() == 0, "Cancelled task must never run");

            // 3. Fixed-delay never overlaps even if task takes longer than delay
            AtomicInteger activeFixedDelay = new AtomicInteger(0);
            AtomicInteger overlapObserved = new AtomicInteger(0);
            CountDownLatch fixedDelayLatch = new CountDownLatch(3);
            ScheduledTaskHandle fdHandle = scheduler.scheduleWithFixedDelay(() -> {
                if (activeFixedDelay.incrementAndGet() > 1) {
                    overlapObserved.incrementAndGet();
                }
                try {
                    Thread.sleep(45);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                } finally {
                    activeFixedDelay.decrementAndGet();
                    fixedDelayLatch.countDown();
                }
            }, 0, 25);
            check(fixedDelayLatch.await(2, TimeUnit.SECONDS), "Fixed-delay task should execute 3 times");
            fdHandle.cancel();
            check(overlapObserved.get() == 0, "Fixed-delay task must never overlap");

            // 4. Fixed-rate executes multiple ticks & exception isolation doesn't break scheduler
            CountDownLatch rateLatch = new CountDownLatch(3);
            ScheduledTaskHandle rateHandle = scheduler.scheduleAtFixedRate(rateLatch::countDown, 0, 35);
            check(rateLatch.await(2, TimeUnit.SECONDS), "Fixed-rate task should fire 3 times");
            rateHandle.cancel();

            CountDownLatch afterCrash = new CountDownLatch(1);
            ScheduledTaskHandle bad = scheduler.schedule(() -> {
                throw new RuntimeException("boom");
            }, 10);
            scheduler.schedule(afterCrash::countDown, 30);
            check(afterCrash.await(2, TimeUnit.SECONDS), "Scheduler must survive throwing task");
            check(bad.getLastError() instanceof RuntimeException, "Error should be recorded on handle");

            // 5. Concurrent scheduling stress test
            int numThreads = 8;
            int perThread = 25;
            CountDownLatch allDone = new CountDownLatch(numThreads * perThread);
            ExecutorService callers = Executors.newFixedThreadPool(numThreads);
            for (int t = 0; t < numThreads; t++) {
                final int tid = t;
                callers.submit(() -> {
                    for (int i = 0; i < perThread; i++) {
                        scheduler.schedule(allDone::countDown, (tid + i) % 30);
                    }
                });
            }
            callers.shutdown();
            check(allDone.await(5, TimeUnit.SECONDS), "All 200 concurrently scheduled tasks must execute");

            scheduler.shutdown();
            check(scheduler.awaitTermination(3, TimeUnit.SECONDS), "Scheduler should terminate cleanly");
        }
        System.out.println("ALL TaskSchedulerSystem TESTS PASSED!");
    }
}
