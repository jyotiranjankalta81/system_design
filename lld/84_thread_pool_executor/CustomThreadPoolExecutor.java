import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Custom Thread Pool Executor built from scratch (LLD 84):
 * - Custom circular-buffer BoundedBlockingQueue using ReentrantLock + notEmpty/notFull Conditions
 * - Core vs Max pool sizing, keepAliveTime eviction for burst workers
 * - Strategy-based RejectedExecutionHandler (AbortPolicy, CallerRunsPolicy, DiscardOldestPolicy)
 * - Custom TaskFuture<V> supporting blocking/timed get() and exception propagation
 * - Graceful shutdown() vs immediate shutdownNow() + awaitTermination()
 */
public class CustomThreadPoolExecutor {

    // ========================== Custom Bounded Blocking Queue ==========================

    public static final class BoundedBlockingQueue<T> {
        private final Object[] items;
        private int head = 0;
        private int tail = 0;
        private int count = 0;
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition notEmpty = lock.newCondition();
        private final Condition notFull = lock.newCondition();

        public BoundedBlockingQueue(int capacity) {
            if (capacity <= 0) {
                throw new IllegalArgumentException("Queue capacity must be positive");
            }
            this.items = new Object[capacity];
        }

        public boolean offer(T item) {
            Objects.requireNonNull(item, "item");
            lock.lock();
            try {
                if (count == items.length) {
                    return false;
                }
                enqueue(item);
                return true;
            } finally {
                lock.unlock();
            }
        }

        public void put(T item) throws InterruptedException {
            Objects.requireNonNull(item, "item");
            lock.lockInterruptibly();
            try {
                while (count == items.length) {
                    notFull.await();
                }
                enqueue(item);
            } finally {
                lock.unlock();
            }
        }

        public T poll() {
            lock.lock();
            try {
                return count == 0 ? null : dequeue();
            } finally {
                lock.unlock();
            }
        }

        public T take() throws InterruptedException {
            lock.lockInterruptibly();
            try {
                while (count == 0) {
                    notEmpty.await();
                }
                return dequeue();
            } finally {
                lock.unlock();
            }
        }

        public T poll(long timeout, TimeUnit unit) throws InterruptedException {
            long nanos = unit.toNanos(timeout);
            lock.lockInterruptibly();
            try {
                while (count == 0) {
                    if (nanos <= 0L) {
                        return null;
                    }
                    nanos = notEmpty.awaitNanos(nanos);
                }
                return dequeue();
            } finally {
                lock.unlock();
            }
        }

        public int drainTo(List<? super T> target) {
            lock.lock();
            try {
                int n = count;
                while (count > 0) {
                    target.add(dequeue());
                }
                return n;
            } finally {
                lock.unlock();
            }
        }

        public int size() {
            lock.lock();
            try {
                return count;
            } finally {
                lock.unlock();
            }
        }

        public boolean isEmpty() {
            return size() == 0;
        }

        private void enqueue(T item) {
            items[tail] = item;
            tail = (tail + 1) % items.length;
            count++;
            notEmpty.signal();
        }

        @SuppressWarnings("unchecked")
        private T dequeue() {
            T item = (T) items[head];
            items[head] = null;
            head = (head + 1) % items.length;
            count--;
            notFull.signal();
            return item;
        }
    }

    // ========================== Rejection Strategies ==========================

    public interface RejectedExecutionHandler {
        void rejectedExecution(Runnable task, CustomPool executor);
    }

    public static final class AbortPolicy implements RejectedExecutionHandler {
        @Override
        public void rejectedExecution(Runnable task, CustomPool executor) {
            throw new RejectedExecutionException("Task " + task + " rejected from " + executor);
        }
    }

    public static final class CallerRunsPolicy implements RejectedExecutionHandler {
        @Override
        public void rejectedExecution(Runnable task, CustomPool executor) {
            if (!executor.isShutdown()) {
                task.run();
            }
        }
    }

    public static final class DiscardOldestPolicy implements RejectedExecutionHandler {
        @Override
        public void rejectedExecution(Runnable task, CustomPool executor) {
            if (!executor.isShutdown()) {
                executor.getWorkQueue().poll();
                executor.execute(task);
            }
        }
    }

    // ========================== Custom Future ==========================

    public static final class TaskFuture<V> implements Runnable {
        private final Callable<V> callable;
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition completed = lock.newCondition();

        private V result;
        private Throwable exception;
        private boolean done = false;
        private boolean cancelled = false;

        public TaskFuture(Callable<V> callable) {
            this.callable = Objects.requireNonNull(callable, "callable");
        }

        @Override
        public void run() {
            lock.lock();
            try {
                if (cancelled || done) {
                    return;
                }
            } finally {
                lock.unlock();
            }

            V res = null;
            Throwable err = null;
            try {
                res = callable.call();
            } catch (Throwable t) {
                err = t;
            }

            lock.lock();
            try {
                if (!cancelled) {
                    this.result = res;
                    this.exception = err;
                }
                this.done = true;
                completed.signalAll();
            } finally {
                lock.unlock();
            }
        }

        public boolean cancel() {
            lock.lock();
            try {
                if (done) {
                    return false;
                }
                cancelled = true;
                done = true;
                completed.signalAll();
                return true;
            } finally {
                lock.unlock();
            }
        }

        public boolean isDone() {
            lock.lock();
            try {
                return done;
            } finally {
                lock.unlock();
            }
        }

        public V get() throws InterruptedException, ExecutionException {
            lock.lockInterruptibly();
            try {
                while (!done) {
                    completed.await();
                }
                return extractResult();
            } finally {
                lock.unlock();
            }
        }

        public V get(long timeout, TimeUnit unit)
                throws InterruptedException, ExecutionException, TimeoutException {
            long nanos = unit.toNanos(timeout);
            lock.lockInterruptibly();
            try {
                while (!done) {
                    if (nanos <= 0L) {
                        throw new TimeoutException("TaskFuture timed out");
                    }
                    nanos = completed.awaitNanos(nanos);
                }
                return extractResult();
            } finally {
                lock.unlock();
            }
        }

        private V extractResult() throws ExecutionException {
            if (cancelled) {
                throw new CancellationException("Task was cancelled");
            }
            if (exception != null) {
                throw new ExecutionException(exception);
            }
            return result;
        }
    }

    // ========================== Custom Thread Pool ==========================

    public enum PoolState {
        RUNNING, SHUTDOWN, STOP, TERMINATED
    }

    public static final class CustomPool {
        private final int corePoolSize;
        private final int maxPoolSize;
        private final long keepAliveNanos;
        private final BoundedBlockingQueue<Runnable> workQueue;
        private volatile RejectedExecutionHandler rejectionHandler;

        private final ReentrantLock mainLock = new ReentrantLock();
        private final Condition terminationCondition = mainLock.newCondition();
        private final Set<Worker> workers = new HashSet<>();
        private final AtomicInteger threadNameSeq = new AtomicInteger(1);
        private final AtomicInteger completedTasks = new AtomicInteger(0);
        private final AtomicInteger peakWorkers = new AtomicInteger(0);

        private PoolState state = PoolState.RUNNING;

        public CustomPool(
                int corePoolSize,
                int maxPoolSize,
                long keepAliveTime,
                TimeUnit unit,
                int queueCapacity,
                RejectedExecutionHandler rejectionHandler) {
            if (corePoolSize < 0 || maxPoolSize <= 0 || maxPoolSize < corePoolSize || keepAliveTime < 0) {
                throw new IllegalArgumentException("Invalid pool sizing parameters");
            }
            this.corePoolSize = corePoolSize;
            this.maxPoolSize = maxPoolSize;
            this.keepAliveNanos = unit.toNanos(keepAliveTime);
            this.workQueue = new BoundedBlockingQueue<>(queueCapacity);
            this.rejectionHandler = Objects.requireNonNull(rejectionHandler, "rejectionHandler");
        }

        public BoundedBlockingQueue<Runnable> getWorkQueue() {
            return workQueue;
        }

        public void setRejectedExecutionHandler(RejectedExecutionHandler handler) {
            this.rejectionHandler = Objects.requireNonNull(handler, "handler");
        }

        public boolean isShutdown() {
            mainLock.lock();
            try {
                return state != PoolState.RUNNING;
            } finally {
                mainLock.unlock();
            }
        }

        public boolean isTerminated() {
            mainLock.lock();
            try {
                return state == PoolState.TERMINATED;
            } finally {
                mainLock.unlock();
            }
        }

        public int getActiveWorkerCount() {
            mainLock.lock();
            try {
                return workers.size();
            } finally {
                mainLock.unlock();
            }
        }

        public int getPeakWorkers() {
            return peakWorkers.get();
        }

        public int getCompletedTaskCount() {
            return completedTasks.get();
        }

        public void execute(Runnable command) {
            Objects.requireNonNull(command, "command");

            // Step 1: Grow up to corePoolSize
            if (tryAddWorker(command, true)) {
                return;
            }

            // Step 2: Try queuing if pool is still RUNNING
            mainLock.lock();
            try {
                if (state != PoolState.RUNNING) {
                    // Fall through to reject outside lock
                } else if (workQueue.offer(command)) {
                    // Re-check if worker died leaving zero workers with queued task
                    if (workers.isEmpty()) {
                        addWorkerLocked(null, false);
                    }
                    return;
                }
            } finally {
                mainLock.unlock();
            }

            // Step 3: Queue full -> try spawning non-core worker up to maxPoolSize
            if (tryAddWorker(command, false)) {
                return;
            }

            // Step 4: Pool & queue saturated (or shut down) -> Reject
            rejectionHandler.rejectedExecution(command, this);
        }

        public <V> TaskFuture<V> submit(Callable<V> callable) {
            Objects.requireNonNull(callable, "callable");
            TaskFuture<V> future = new TaskFuture<>(callable);
            execute(future);
            return future;
        }

        public void shutdown() {
            mainLock.lock();
            try {
                if (state == PoolState.RUNNING) {
                    state = PoolState.SHUTDOWN;
                }
                interruptIdleWorkersLocked();
                tryTerminateLocked();
            } finally {
                mainLock.unlock();
            }
        }

        public List<Runnable> shutdownNow() {
            List<Runnable> drained = new ArrayList<>();
            mainLock.lock();
            try {
                if (state == PoolState.RUNNING || state == PoolState.SHUTDOWN) {
                    state = PoolState.STOP;
                }
                for (Worker w : workers) {
                    w.thread.interrupt();
                }
                workQueue.drainTo(drained);
                tryTerminateLocked();
            } finally {
                mainLock.unlock();
            }
            return drained;
        }

        public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
            long nanos = unit.toNanos(timeout);
            mainLock.lockInterruptibly();
            try {
                while (state != PoolState.TERMINATED) {
                    if (nanos <= 0L) {
                        return false;
                    }
                    nanos = terminationCondition.awaitNanos(nanos);
                }
                return true;
            } finally {
                mainLock.unlock();
            }
        }

        private boolean tryAddWorker(Runnable firstTask, boolean core) {
            mainLock.lock();
            try {
                return addWorkerLocked(firstTask, core);
            } finally {
                mainLock.unlock();
            }
        }

        private boolean addWorkerLocked(Runnable firstTask, boolean core) {
            if (state == PoolState.STOP || state == PoolState.TERMINATED) {
                return false;
            }
            if (state == PoolState.SHUTDOWN && firstTask != null) {
                return false;
            }
            int limit = core ? corePoolSize : maxPoolSize;
            if (workers.size() >= limit) {
                return false;
            }
            Worker w = new Worker(firstTask);
            workers.add(w);
            int sz = workers.size();
            peakWorkers.updateAndGet(prev -> Math.max(prev, sz));
            w.thread.start();
            return true;
        }

        private void interruptIdleWorkersLocked() {
            for (Worker w : workers) {
                if (w.tryAcquireIdleInterruptLock()) {
                    try {
                        w.thread.interrupt();
                    } finally {
                        w.releaseRunLock();
                    }
                }
            }
        }

        private void tryTerminateLocked() {
            if ((state == PoolState.SHUTDOWN && workQueue.isEmpty() && workers.isEmpty())
                    || (state == PoolState.STOP && workers.isEmpty())) {
                state = PoolState.TERMINATED;
                terminationCondition.signalAll();
            }
        }

        private Runnable getTask() {
            boolean timedOut = false;
            for (;;) {
                PoolState curState;
                boolean timed;
                mainLock.lock();
                try {
                    curState = state;
                    if (curState == PoolState.STOP || curState == PoolState.TERMINATED) {
                        return null;
                    }
                    if (curState == PoolState.SHUTDOWN && workQueue.isEmpty()) {
                        return null;
                    }
                    int wc = workers.size();
                    timed = wc > corePoolSize;
                    if (timed && timedOut && wc > corePoolSize) {
                        return null;
                    }
                } finally {
                    mainLock.unlock();
                }

                try {
                    Runnable r;
                    if (curState == PoolState.SHUTDOWN) {
                        // During SHUTDOWN no new tasks can arrive; never block indefinitely on empty queue
                        r = workQueue.poll();
                        if (r == null) {
                            continue;
                        }
                        return r;
                    }
                    r = timed
                            ? workQueue.poll(keepAliveNanos, TimeUnit.NANOSECONDS)
                            : workQueue.take();
                    if (r != null) {
                        return r;
                    }
                    timedOut = true;
                } catch (InterruptedException retry) {
                    timedOut = false;
                    // Loop re-checks state (SHUTDOWN / STOP)
                }
            }
        }

        private void runWorker(Worker w) {
            Runnable task = w.firstTask;
            w.firstTask = null;
            boolean completedAbruptly = true;
            try {
                while (task != null || (task = getTask()) != null) {
                    w.lockRun();
                    try {
                        mainLock.lock();
                        boolean shouldInterrupt = false;
                        try {
                            if (state == PoolState.STOP && !Thread.currentThread().isInterrupted()) {
                                shouldInterrupt = true;
                            }
                        } finally {
                            mainLock.unlock();
                        }
                        if (shouldInterrupt) {
                            Thread.currentThread().interrupt();
                        }
                        try {
                            task.run();
                        } finally {
                            completedTasks.incrementAndGet();
                            task = null;
                        }
                    } finally {
                        w.releaseRunLock();
                    }
                }
                completedAbruptly = false;
            } finally {
                processWorkerExit(w, completedAbruptly);
            }
        }

        private void processWorkerExit(Worker w, boolean completedAbruptly) {
            mainLock.lock();
            try {
                workers.remove(w);
                if (completedAbruptly && (state == PoolState.RUNNING || state == PoolState.SHUTDOWN)) {
                    if (!workQueue.isEmpty() || workers.size() < corePoolSize) {
                        addWorkerLocked(null, false);
                    }
                }
                if (state == PoolState.SHUTDOWN || state == PoolState.STOP) {
                    interruptIdleWorkersLocked();
                }
                tryTerminateLocked();
            } finally {
                mainLock.unlock();
            }
        }

        private final class Worker implements Runnable {
            Runnable firstTask;
            final Thread thread;
            private final ReentrantLock runLock = new ReentrantLock();

            Worker(Runnable firstTask) {
                this.firstTask = firstTask;
                this.thread = new Thread(this, "custom-pool-worker-" + threadNameSeq.getAndIncrement());
            }

            void lockRun() {
                runLock.lock();
            }

            boolean tryAcquireIdleInterruptLock() {
                return runLock.tryLock();
            }

            void releaseRunLock() {
                runLock.unlock();
            }

            @Override
            public void run() {
                runWorker(this);
            }
        }
    }

    // ========================== Self-Test Suite ==========================

    private static void check(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError("FAILED: " + msg);
        }
    }

    public static void main(String[] args) throws Exception {
        // 1. BoundedBlockingQueue unit tests
        BoundedBlockingQueue<Integer> q = new BoundedBlockingQueue<>(2);
        check(q.offer(1), "Offer 1 should succeed");
        check(q.offer(2), "Offer 2 should succeed");
        check(!q.offer(3), "Offer 3 should fail when full");
        check(q.take() == 1, "FIFO order 1");
        check(q.take() == 2, "FIFO order 2");
        check(q.poll(10, TimeUnit.MILLISECONDS) == null, "Poll empty should timeout returning null");

        // 2. Submit Callable, TaskFuture get(), and exception propagation
        CustomPool pool = new CustomPool(2, 4, 150, TimeUnit.MILLISECONDS, 2, new AbortPolicy());
        TaskFuture<Integer> sumFuture = pool.submit(() -> 21 + 21);
        check(sumFuture.get(2, TimeUnit.SECONDS) == 42, "Future result should be 42");

        TaskFuture<String> errFuture = pool.submit(() -> {
            throw new IllegalStateException("boom");
        });
        boolean caughtExecEx = false;
        try {
            errFuture.get();
        } catch (ExecutionException e) {
            caughtExecEx = e.getCause() instanceof IllegalStateException;
        }
        check(caughtExecEx, "Callable exception should propagate wrapped in ExecutionException");

        // 3. Core + Queue + Max burst scaling + AbortPolicy saturation
        CountDownLatch blocker = new CountDownLatch(1);
        CountDownLatch started = new CountDownLatch(4);
        for (int i = 0; i < 6; i++) {
            pool.execute(() -> {
                started.countDown();
                try {
                    blocker.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            });
        }
        check(started.await(2, TimeUnit.SECONDS), "All 4 workers (core=2 + burst=2) should start");
        check(pool.getPeakWorkers() == 4, "Pool should scale to maxPoolSize=4 when queue=2 saturates");

        boolean rejected = false;
        try {
            pool.execute(() -> {});
        } catch (RejectedExecutionException expected) {
            rejected = true;
        }
        check(rejected, "7th task should trigger AbortPolicy");
        blocker.countDown();

        // Wait for burst workers to retire past keepAliveTime (150ms)
        Thread.sleep(350);
        check(pool.getActiveWorkerCount() <= 2, "Burst workers above corePoolSize should expire after keepAlive");

        // 4. CallerRunsPolicy backpressure test
        pool.setRejectedExecutionHandler(new CallerRunsPolicy());
        CountDownLatch blockAgain = new CountDownLatch(1);
        List<TaskFuture<String>> callerTest = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            pool.execute(() -> {
                try {
                    blockAgain.await(2, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            });
        }
        String callerThreadName = Thread.currentThread().getName();
        final String[] ranOnThread = new String[1];
        pool.execute(() -> ranOnThread[0] = Thread.currentThread().getName());
        check(callerThreadName.equals(ranOnThread[0]), "CallerRunsPolicy should execute on submitting thread");
        blockAgain.countDown();

        // 5. Worker exception recovery & graceful shutdown
        CustomPool resilientPool = new CustomPool(2, 2, 1, TimeUnit.SECONDS, 200, new AbortPolicy());
        Thread.UncaughtExceptionHandler prevHandler = Thread.getDefaultUncaughtExceptionHandler();
        AtomicInteger uncaughtObserved = new AtomicInteger(0);
        Thread.setDefaultUncaughtExceptionHandler((t, e) -> uncaughtObserved.incrementAndGet());
        AtomicInteger goodCount = new AtomicInteger(0);
        int totalGood = 100;
        for (int i = 0; i < 10; i++) {
            resilientPool.execute(() -> {
                throw new RuntimeException("uncaught task crash");
            });
        }
        for (int i = 0; i < totalGood; i++) {
            resilientPool.execute(goodCount::incrementAndGet);
        }
        resilientPool.shutdown();
        boolean postShutdownRejected = false;
        try {
            resilientPool.execute(() -> {});
        } catch (RejectedExecutionException e) {
            postShutdownRejected = true;
        }
        check(postShutdownRejected, "New tasks after shutdown() must be rejected");
        check(resilientPool.awaitTermination(5, TimeUnit.SECONDS), "Resilient pool should terminate cleanly");
        Thread.setDefaultUncaughtExceptionHandler(prevHandler);
        check(uncaughtObserved.get() == 10, "All 10 uncaught crashes should have fired handler");
        check(goodCount.get() == totalGood, "All 100 tasks must finish even after worker exceptions");

        // 6. shutdownNow drains queued tasks
        CustomPool stopPool = new CustomPool(1, 1, 1, TimeUnit.SECONDS, 10, new AbortPolicy());
        CountDownLatch holdOne = new CountDownLatch(1);
        CountDownLatch oneRunning = new CountDownLatch(1);
        stopPool.execute(() -> {
            oneRunning.countDown();
            try {
                holdOne.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        });
        check(oneRunning.await(2, TimeUnit.SECONDS), "First task should be running");
        for (int i = 0; i < 5; i++) {
            stopPool.execute(() -> {});
        }
        List<Runnable> unexecuted = stopPool.shutdownNow();
        check(unexecuted.size() == 5, "shutdownNow should drain all 5 queued tasks");
        check(stopPool.awaitTermination(3, TimeUnit.SECONDS), "stopPool should terminate after interrupting active task");

        pool.shutdown();
        check(pool.awaitTermination(3, TimeUnit.SECONDS), "Main pool should terminate cleanly");

        System.out.println("ALL CustomThreadPoolExecutor TESTS PASSED! (completed="
                + resilientPool.getCompletedTaskCount() + ")");
    }
}
