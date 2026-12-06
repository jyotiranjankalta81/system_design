import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe Database Connection Pool implementing:
 * - Object Pool + Proxy/Decorator pattern (PooledConnection returns itself on close())
 * - ReentrantLock + Condition bounded waiting with strict timeout & spurious wakeup handling
 * - Connection creation and validation outside the pool lock via in-flight slot reservation
 * - Idle eviction (preserving minPoolSize), max lifetime eviction, leak detection, and double-close safety
 */
public class DatabaseConnectionPool {

    // ========================= Exceptions =========================

    public static class PoolException extends RuntimeException {
        public PoolException(String message) { super(message); }
        public PoolException(String message, Throwable cause) { super(message, cause); }
    }

    public static class PoolExhaustedTimeoutException extends PoolException {
        public PoolExhaustedTimeoutException(String message) { super(message); }
    }

    public static class PoolClosedException extends PoolException {
        public PoolClosedException(String message) { super(message); }
    }

    // ========================= Connection Abstractions =========================

    public interface DbConnection extends AutoCloseable {
        String getConnectionId();
        String executeQuery(String sql);
        int executeUpdate(String sql);
        boolean isValid();
        boolean isClosed();
        @Override void close();
    }

    public static final class PhysicalConnection {
        private final String connectionId;
        private final long createdAtMs;
        private volatile long lastUsedAtMs;
        private volatile boolean valid = true;
        private volatile boolean physicallyClosed = false;

        public PhysicalConnection(String connectionId) {
            this.connectionId = Objects.requireNonNull(connectionId, "connectionId");
            long now = System.currentTimeMillis();
            this.createdAtMs = now;
            this.lastUsedAtMs = now;
        }

        public String getConnectionId() { return connectionId; }
        public long getCreatedAtMs() { return createdAtMs; }
        public long getLastUsedAtMs() { return lastUsedAtMs; }
        public boolean isPhysicallyClosed() { return physicallyClosed; }

        public boolean isValid() {
            return valid && !physicallyClosed;
        }

        public void markInvalid() {
            this.valid = false;
        }

        public void touchLastUsed(long nowMs) {
            this.lastUsedAtMs = nowMs;
        }

        public String executeQuery(String sql) {
            ensureOpen();
            return "RESULT[" + connectionId + "]: " + sql;
        }

        public int executeUpdate(String sql) {
            ensureOpen();
            return 1;
        }

        public void physicalClose() {
            this.physicallyClosed = true;
            this.valid = false;
        }

        private void ensureOpen() {
            if (physicallyClosed || !valid) {
                throw new IllegalStateException("Physical connection " + connectionId + " is closed or invalid");
            }
        }
    }

    @FunctionalInterface
    public interface ConnectionFactory {
        PhysicalConnection create() throws Exception;
    }

    public static final class DefaultConnectionFactory implements ConnectionFactory {
        private final AtomicLong seq = new AtomicLong(1);

        @Override
        public PhysicalConnection create() {
            return new PhysicalConnection("phys-conn-" + seq.getAndIncrement());
        }
    }

    // ========================= Pool Configuration & Leak Reporting =========================

    public static final class PoolConfig {
        private final int minPoolSize;
        private final int maxPoolSize;
        private final long borrowTimeoutMs;
        private final long maxIdleTimeMs;
        private final long maxLifetimeMs;
        private final long leakDetectionThresholdMs;
        private final long evictionIntervalMs;
        private final boolean validateOnBorrow;
        private final boolean validateOnReturn;

        private PoolConfig(Builder b) {
            if (b.minPoolSize < 0) throw new IllegalArgumentException("minPoolSize >= 0 required");
            if (b.maxPoolSize < 1 || b.maxPoolSize < b.minPoolSize) {
                throw new IllegalArgumentException("maxPoolSize >= max(1, minPoolSize) required");
            }
            if (b.borrowTimeoutMs < 0) throw new IllegalArgumentException("borrowTimeoutMs >= 0 required");
            this.minPoolSize = b.minPoolSize;
            this.maxPoolSize = b.maxPoolSize;
            this.borrowTimeoutMs = b.borrowTimeoutMs;
            this.maxIdleTimeMs = b.maxIdleTimeMs;
            this.maxLifetimeMs = b.maxLifetimeMs;
            this.leakDetectionThresholdMs = b.leakDetectionThresholdMs;
            this.evictionIntervalMs = b.evictionIntervalMs;
            this.validateOnBorrow = b.validateOnBorrow;
            this.validateOnReturn = b.validateOnReturn;
        }

        public static Builder builder() { return new Builder(); }

        public int getMinPoolSize() { return minPoolSize; }
        public int getMaxPoolSize() { return maxPoolSize; }
        public long getBorrowTimeoutMs() { return borrowTimeoutMs; }
        public long getMaxIdleTimeMs() { return maxIdleTimeMs; }
        public long getMaxLifetimeMs() { return maxLifetimeMs; }
        public long getLeakDetectionThresholdMs() { return leakDetectionThresholdMs; }
        public long getEvictionIntervalMs() { return evictionIntervalMs; }
        public boolean isValidateOnBorrow() { return validateOnBorrow; }
        public boolean isValidateOnReturn() { return validateOnReturn; }

        public static final class Builder {
            private int minPoolSize = 2;
            private int maxPoolSize = 10;
            private long borrowTimeoutMs = 2_000L;
            private long maxIdleTimeMs = 30_000L;
            private long maxLifetimeMs = 300_000L;
            private long leakDetectionThresholdMs = 10_000L;
            private long evictionIntervalMs = 5_000L;
            private boolean validateOnBorrow = true;
            private boolean validateOnReturn = true;

            public Builder minPoolSize(int v) { this.minPoolSize = v; return this; }
            public Builder maxPoolSize(int v) { this.maxPoolSize = v; return this; }
            public Builder borrowTimeoutMs(long v) { this.borrowTimeoutMs = v; return this; }
            public Builder maxIdleTimeMs(long v) { this.maxIdleTimeMs = v; return this; }
            public Builder maxLifetimeMs(long v) { this.maxLifetimeMs = v; return this; }
            public Builder leakDetectionThresholdMs(long v) { this.leakDetectionThresholdMs = v; return this; }
            public Builder evictionIntervalMs(long v) { this.evictionIntervalMs = v; return this; }
            public Builder validateOnBorrow(boolean v) { this.validateOnBorrow = v; return this; }
            public Builder validateOnReturn(boolean v) { this.validateOnReturn = v; return this; }
            public PoolConfig build() { return new PoolConfig(this); }
        }
    }

    public record LeakReport(
            String connectionId,
            String borrowedByThread,
            long heldDurationMs,
            StackTraceElement[] borrowStackTrace,
            Instant detectedAt
    ) {}

    @FunctionalInterface
    public interface LeakListener {
        void onLeakDetected(LeakReport report);
    }

    public record PoolMetrics(
            int totalConnections,
            int activeConnections,
            int idleConnections,
            int creatingInFlight,
            long totalBorrows,
            long totalTimeouts,
            long totalInvalidEvictions,
            long totalIdleEvictions,
            long detectedLeaks
    ) {}

    // ========================= Proxy / Wrapper: PooledConnection =========================

    public static final class PooledConnection implements DbConnection {
        private final PhysicalConnection physical;
        private final ConnectionPool pool;
        private final long borrowedAtMs;
        private final String borrowedByThread;
        private final StackTraceElement[] borrowStackTrace;
        private final AtomicBoolean released = new AtomicBoolean(false);
        private final AtomicBoolean leakReported = new AtomicBoolean(false);

        PooledConnection(PhysicalConnection physical, ConnectionPool pool) {
            this.physical = physical;
            this.pool = pool;
            this.borrowedAtMs = System.currentTimeMillis();
            Thread t = Thread.currentThread();
            this.borrowedByThread = t.getName();
            this.borrowStackTrace = t.getStackTrace();
        }

        PhysicalConnection getPhysical() { return physical; }
        long getBorrowedAtMs() { return borrowedAtMs; }
        String getBorrowedByThread() { return borrowedByThread; }
        StackTraceElement[] getBorrowStackTrace() { return borrowStackTrace; }

        boolean markReleased() {
            return released.compareAndSet(false, true);
        }

        boolean markLeakReported() {
            return leakReported.compareAndSet(false, true);
        }

        private void ensureNotReleased() {
            if (released.get()) {
                throw new IllegalStateException(
                        "Connection handle " + physical.getConnectionId() + " has already been closed/returned to pool");
            }
        }

        @Override
        public String getConnectionId() {
            return physical.getConnectionId();
        }

        @Override
        public String executeQuery(String sql) {
            ensureNotReleased();
            return physical.executeQuery(sql);
        }

        @Override
        public int executeUpdate(String sql) {
            ensureNotReleased();
            return physical.executeUpdate(sql);
        }

        @Override
        public boolean isValid() {
            if (released.get()) return false;
            return physical.isValid();
        }

        @Override
        public boolean isClosed() {
            return released.get();
        }

        @Override
        public void close() {
            pool.returnConnection(this);
        }
    }

    // ========================= ConnectionPool =========================

    public static final class ConnectionPool implements AutoCloseable {
        private final PoolConfig config;
        private final ConnectionFactory factory;
        private final LeakListener leakListener;

        private final ReentrantLock lock = new ReentrantLock(true);
        private final Condition availableCondition = lock.newCondition();
        private final Deque<PhysicalConnection> idleQueue = new ArrayDeque<>();
        private final Set<PooledConnection> activeHandles = new HashSet<>();
        private int creatingInFlight = 0;
        private int validatingInFlight = 0;
        private boolean closed = false;

        private final AtomicLong totalBorrows = new AtomicLong(0L);
        private final AtomicLong totalTimeouts = new AtomicLong(0L);
        private final AtomicLong totalInvalidEvictions = new AtomicLong(0L);
        private final AtomicLong totalIdleEvictions = new AtomicLong(0L);
        private final AtomicLong detectedLeaks = new AtomicLong(0L);

        private final ScheduledExecutorService maintenanceScheduler;

        public ConnectionPool(PoolConfig config, ConnectionFactory factory, LeakListener leakListener) {
            this.config = Objects.requireNonNull(config, "config");
            this.factory = Objects.requireNonNull(factory, "factory");
            this.leakListener = leakListener != null ? leakListener : report -> {};
            warmUpMinPool();

            if (config.getEvictionIntervalMs() > 0) {
                this.maintenanceScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                    Thread t = new Thread(r, "db-pool-maintenance");
                    t.setDaemon(true);
                    return t;
                });
                this.maintenanceScheduler.scheduleAtFixedRate(
                        this::runMaintenance,
                        config.getEvictionIntervalMs(),
                        config.getEvictionIntervalMs(),
                        TimeUnit.MILLISECONDS
                );
            } else {
                this.maintenanceScheduler = null;
            }
        }

        private void warmUpMinPool() {
            for (int i = 0; i < config.getMinPoolSize(); i++) {
                try {
                    PhysicalConnection conn = factory.create();
                    lock.lock();
                    try {
                        if (!closed && totalAllocatedLocked() < config.getMaxPoolSize()) {
                            idleQueue.offerLast(conn);
                        } else {
                            safePhysicalClose(conn);
                        }
                    } finally {
                        lock.unlock();
                    }
                } catch (Exception e) {
                    throw new PoolException("Failed to warm up initial pool connection", e);
                }
            }
        }

        private int totalAllocatedLocked() {
            return idleQueue.size() + activeHandles.size() + creatingInFlight + validatingInFlight;
        }

        public DbConnection borrowConnection() {
            return borrowConnection(config.getBorrowTimeoutMs());
        }

        public DbConnection borrowConnection(long timeoutMs) {
            if (timeoutMs < 0) throw new IllegalArgumentException("timeoutMs >= 0 required");
            long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);

            while (true) {
                PhysicalConnection candidate = null;
                boolean shouldCreate = false;

                lock.lock();
                try {
                    if (closed) {
                        throw new PoolClosedException("ConnectionPool is closed");
                    }
                    if (!idleQueue.isEmpty()) {
                        candidate = idleQueue.pollFirst(); // LIFO favors hot connections
                        validatingInFlight++;
                    } else if (totalAllocatedLocked() < config.getMaxPoolSize()) {
                        creatingInFlight++;
                        shouldCreate = true;
                    } else {
                        long remainingNanos = deadlineNanos - System.nanoTime();
                        if (remainingNanos <= 0L) {
                            totalTimeouts.incrementAndGet();
                            throw new PoolExhaustedTimeoutException(
                                    "Timed out after " + timeoutMs + "ms waiting for connection (maxPoolSize="
                                    + config.getMaxPoolSize() + ")");
                        }
                        try {
                            availableCondition.awaitNanos(remainingNanos);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            throw new PoolException("Interrupted while waiting for connection", ie);
                        }
                        continue;
                    }
                } finally {
                    lock.unlock();
                }

                if (shouldCreate) {
                    PhysicalConnection created;
                    try {
                        created = factory.create();
                    } catch (Throwable t) {
                        lock.lock();
                        try {
                            creatingInFlight--;
                            availableCondition.signal();
                        } finally {
                            lock.unlock();
                        }
                        throw new PoolException("ConnectionFactory failed to create connection", t);
                    }

                    long now = System.currentTimeMillis();
                    boolean healthy = !config.isValidateOnBorrow()
                            ? !created.isPhysicallyClosed() && !isExpired(created, now)
                            : isHealthy(created, now);

                    lock.lock();
                    try {
                        creatingInFlight--;
                        if (closed) {
                            safePhysicalClose(created);
                            availableCondition.signalAll();
                            throw new PoolClosedException("ConnectionPool closed during connection creation");
                        }
                        if (!healthy) {
                            safePhysicalClose(created);
                            totalInvalidEvictions.incrementAndGet();
                            availableCondition.signal();
                            continue;
                        }
                        PooledConnection handle = new PooledConnection(created, this);
                        activeHandles.add(handle);
                        totalBorrows.incrementAndGet();
                        return handle;
                    } finally {
                        lock.unlock();
                    }
                }

                if (candidate != null) {
                    long now = System.currentTimeMillis();
                    boolean healthy = !config.isValidateOnBorrow()
                            ? !candidate.isPhysicallyClosed() && !isExpired(candidate, now)
                            : isHealthy(candidate, now);

                    if (!healthy) {
                        safePhysicalClose(candidate);
                        totalInvalidEvictions.incrementAndGet();
                        lock.lock();
                        try {
                            validatingInFlight--;
                            availableCondition.signal();
                        } finally {
                            lock.unlock();
                        }
                        continue;
                    }

                    lock.lock();
                    try {
                        validatingInFlight--;
                        if (closed) {
                            safePhysicalClose(candidate);
                            throw new PoolClosedException("ConnectionPool is closed");
                        }
                        PooledConnection handle = new PooledConnection(candidate, this);
                        activeHandles.add(handle);
                        totalBorrows.incrementAndGet();
                        return handle;
                    } finally {
                        lock.unlock();
                    }
                }
            }
        }

        void returnConnection(PooledConnection handle) {
            if (handle == null || !handle.markReleased()) {
                return; // Double-close safety: idempotent no-op
            }
            PhysicalConnection physical = handle.getPhysical();
            long now = System.currentTimeMillis();
            boolean healthy = !config.isValidateOnReturn()
                    ? !physical.isPhysicallyClosed() && !isExpired(physical, now)
                    : isHealthy(physical, now);

            lock.lock();
            try {
                activeHandles.remove(handle);
                if (closed || !healthy) {
                    safePhysicalClose(physical);
                    if (!closed && !healthy) {
                        totalInvalidEvictions.incrementAndGet();
                    }
                } else {
                    physical.touchLastUsed(now);
                    idleQueue.offerFirst(physical);
                }
                availableCondition.signal();
            } finally {
                lock.unlock();
            }
        }

        /**
         * Runs idle eviction (down to minPoolSize), max-lifetime eviction (with minPoolSize replenishment),
         * and active connection leak detection.
         */
        public void runMaintenance() {
            long now = System.currentTimeMillis();
            List<PhysicalConnection> toClose = new ArrayList<>();
            List<LeakReport> leaks = new ArrayList<>();
            int needReplenish = 0;

            lock.lock();
            try {
                if (closed) return;

                // 1. Evict expired or idle-timed-out connections from idleQueue (oldest are at tail)
                Deque<PhysicalConnection> retained = new ArrayDeque<>();
                int currentTotal = totalAllocatedLocked();
                while (!idleQueue.isEmpty()) {
                    PhysicalConnection conn = idleQueue.pollFirst();
                    if (isExpired(conn, now) || !conn.isValid()) {
                        toClose.add(conn);
                        currentTotal--;
                        totalInvalidEvictions.incrementAndGet();
                    } else if (config.getMaxIdleTimeMs() > 0
                            && (now - conn.getLastUsedAtMs()) >= config.getMaxIdleTimeMs()
                            && currentTotal > config.getMinPoolSize()) {
                        toClose.add(conn);
                        currentTotal--;
                        totalIdleEvictions.incrementAndGet();
                    } else {
                        retained.offerLast(conn);
                    }
                }
                idleQueue.addAll(retained);

                // 2. Check if minPoolSize replenishment is needed (e.g., due to maxLifetime evictions)
                int deficit = config.getMinPoolSize() - totalAllocatedLocked();
                if (deficit > 0) {
                    int availableCap = config.getMaxPoolSize() - totalAllocatedLocked();
                    needReplenish = Math.min(deficit, availableCap);
                    creatingInFlight += needReplenish;
                }

                // 3. Detect active connection leaks
                if (config.getLeakDetectionThresholdMs() > 0) {
                    for (PooledConnection active : activeHandles) {
                        long heldMs = now - active.getBorrowedAtMs();
                        if (heldMs >= config.getLeakDetectionThresholdMs() && active.markLeakReported()) {
                            detectedLeaks.incrementAndGet();
                            leaks.add(new LeakReport(
                                    active.getConnectionId(),
                                    active.getBorrowedByThread(),
                                    heldMs,
                                    active.getBorrowStackTrace(),
                                    Instant.ofEpochMilli(now)
                            ));
                        }
                    }
                }
            } finally {
                lock.unlock();
            }

            // Close evicted connections outside lock
            for (PhysicalConnection conn : toClose) {
                safePhysicalClose(conn);
            }

            // Notify leak listeners outside lock
            for (LeakReport report : leaks) {
                leakListener.onLeakDetected(report);
            }

            // Replenish minPoolSize outside lock
            if (needReplenish > 0) {
                for (int i = 0; i < needReplenish; i++) {
                    PhysicalConnection created = null;
                    try {
                        created = factory.create();
                    } catch (Exception ignored) {
                    }
                    lock.lock();
                    try {
                        creatingInFlight--;
                        if (!closed && created != null && totalAllocatedLocked() < config.getMaxPoolSize()) {
                            idleQueue.offerLast(created);
                            availableCondition.signal();
                        } else if (created != null) {
                            safePhysicalClose(created);
                        }
                    } finally {
                        lock.unlock();
                    }
                }
            }
        }

        private boolean isHealthy(PhysicalConnection conn, long nowMs) {
            return conn != null && !conn.isPhysicallyClosed() && !isExpired(conn, nowMs) && conn.isValid();
        }

        private boolean isExpired(PhysicalConnection conn, long nowMs) {
            return config.getMaxLifetimeMs() > 0 && (nowMs - conn.getCreatedAtMs()) >= config.getMaxLifetimeMs();
        }

        private void safePhysicalClose(PhysicalConnection conn) {
            if (conn != null) {
                conn.physicalClose();
            }
        }

        public PoolMetrics getMetrics() {
            lock.lock();
            try {
                return new PoolMetrics(
                        totalAllocatedLocked(),
                        activeHandles.size(),
                        idleQueue.size(),
                        creatingInFlight,
                        totalBorrows.get(),
                        totalTimeouts.get(),
                        totalInvalidEvictions.get(),
                        totalIdleEvictions.get(),
                        detectedLeaks.get()
                );
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void close() {
            List<PhysicalConnection> toClose;
            lock.lock();
            try {
                if (closed) return;
                closed = true;
                toClose = new ArrayList<>(idleQueue);
                idleQueue.clear();
                availableCondition.signalAll();
            } finally {
                lock.unlock();
            }
            for (PhysicalConnection conn : toClose) {
                safePhysicalClose(conn);
            }
            if (maintenanceScheduler != null) {
                maintenanceScheduler.shutdownNow();
            }
        }
    }

    // ========================= Self-Test Suite =========================

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("FAILED: " + message);
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("Running DatabaseConnectionPool tests...");
        testHappyPathAndProxyReuse();
        testDoubleCloseAndUseAfterCloseSafety();
        testExhaustionTimeoutAndConditionWakeup();
        testValidationOnBorrowAndReturn();
        testIdleAndMaxLifetimeEviction();
        testLeakDetection();
        testHighContentionStressMoreThreadsThanMaxPool();
        System.out.println("ALL DatabaseConnectionPool TESTS PASSED!");
    }

    private static void testHappyPathAndProxyReuse() {
        PoolConfig cfg = PoolConfig.builder()
                .minPoolSize(2)
                .maxPoolSize(4)
                .evictionIntervalMs(0)
                .build();
        try (ConnectionPool pool = new ConnectionPool(cfg, new DefaultConnectionFactory(), null)) {
            check(pool.getMetrics().idleConnections() == 2, "Warmup should create minPoolSize=2 idle connections");

            String id1;
            try (DbConnection c1 = pool.borrowConnection()) {
                id1 = c1.getConnectionId();
                check(pool.getMetrics().activeConnections() == 1, "Active count should be 1");
                String res = c1.executeQuery("SELECT 1");
                check(res.contains("SELECT 1"), "Query result mismatch");
            }
            check(pool.getMetrics().activeConnections() == 0, "Try-with-resources close must return connection");
            check(pool.getMetrics().idleConnections() == 2, "Idle count restored to 2");

            try (DbConnection c2 = pool.borrowConnection()) {
                check(c2.getConnectionId().equals(id1), "LIFO reuse should return the hot physical connection");
            }
        }
    }

    private static void testDoubleCloseAndUseAfterCloseSafety() {
        PoolConfig cfg = PoolConfig.builder().minPoolSize(1).maxPoolSize(2).evictionIntervalMs(0).build();
        try (ConnectionPool pool = new ConnectionPool(cfg, new DefaultConnectionFactory(), null)) {
            DbConnection conn = pool.borrowConnection();
            conn.close();
            conn.close(); // double-close must be idempotent

            PoolMetrics m = pool.getMetrics();
            check(m.activeConnections() == 0 && m.idleConnections() == 1 && m.totalConnections() == 1,
                    "Double close must not corrupt pool counts: " + m);

            boolean useAfterCloseFailed = false;
            try {
                conn.executeQuery("SELECT 2");
            } catch (IllegalStateException expected) {
                useAfterCloseFailed = true;
            }
            check(useAfterCloseFailed, "Using closed PooledConnection handle must throw IllegalStateException");
        }
    }

    private static void testExhaustionTimeoutAndConditionWakeup() throws Exception {
        PoolConfig cfg = PoolConfig.builder()
                .minPoolSize(1)
                .maxPoolSize(2)
                .borrowTimeoutMs(100)
                .evictionIntervalMs(0)
                .build();
        try (ConnectionPool pool = new ConnectionPool(cfg, new DefaultConnectionFactory(), null)) {
            DbConnection c1 = pool.borrowConnection();
            DbConnection c2 = pool.borrowConnection();

            boolean timedOut = false;
            try {
                pool.borrowConnection(80);
            } catch (PoolExhaustedTimeoutException expected) {
                timedOut = true;
            }
            check(timedOut, "Borrowing past maxPoolSize must throw PoolExhaustedTimeoutException");

            // Now test Condition wakeup before timeout expires
            ExecutorService single = Executors.newSingleThreadExecutor();
            single.submit(() -> {
                try {
                    Thread.sleep(40);
                    c1.close();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });

            DbConnection c3 = pool.borrowConnection(1_000);
            check(c3 != null && c3.isValid(), "Waiter should wake up via Condition.signal() when c1 closes");
            c2.close();
            c3.close();
            single.shutdown();
        }
    }

    private static void testValidationOnBorrowAndReturn() {
        List<PhysicalConnection> created = new ArrayList<>();
        AtomicInteger seq = new AtomicInteger(1);
        ConnectionFactory factory = () -> {
            PhysicalConnection pc = new PhysicalConnection("c-" + seq.getAndIncrement());
            created.add(pc);
            return pc;
        };

        PoolConfig cfg = PoolConfig.builder()
                .minPoolSize(1)
                .maxPoolSize(2)
                .validateOnBorrow(true)
                .validateOnReturn(true)
                .evictionIntervalMs(0)
                .build();

        try (ConnectionPool pool = new ConnectionPool(cfg, factory, null)) {
            // Corrupt the warmed-up connection before borrowing
            created.get(0).markInvalid();
            try (DbConnection borrowed = pool.borrowConnection()) {
                check(borrowed.getConnectionId().equals("c-2"),
                        "Invalid idle connection should be discarded and replaced by c-2");
                check(created.get(0).isPhysicallyClosed(), "Discarded connection must be physically closed");
                // Corrupt while borrowed -> should be evicted on return
                created.get(1).markInvalid();
            }
            check(created.get(1).isPhysicallyClosed(), "Corrupted connection must be closed on return");
            check(pool.getMetrics().totalInvalidEvictions() >= 2, "Invalid eviction counter should increment");
        }
    }

    private static void testIdleAndMaxLifetimeEviction() throws Exception {
        PoolConfig cfg = PoolConfig.builder()
                .minPoolSize(1)
                .maxPoolSize(3)
                .maxIdleTimeMs(50)
                .maxLifetimeMs(5_000)
                .evictionIntervalMs(0)
                .build();
        try (ConnectionPool pool = new ConnectionPool(cfg, new DefaultConnectionFactory(), null)) {
            DbConnection c1 = pool.borrowConnection();
            DbConnection c2 = pool.borrowConnection();
            DbConnection c3 = pool.borrowConnection();
            c1.close();
            c2.close();
            c3.close();
            check(pool.getMetrics().idleConnections() == 3, "Expected 3 idle connections");

            Thread.sleep(80);
            pool.runMaintenance();
            PoolMetrics afterIdleEvict = pool.getMetrics();
            check(afterIdleEvict.idleConnections() == 1 && afterIdleEvict.totalIdleEvictions() == 2,
                    "Idle eviction should shrink pool down to minPoolSize=1, got " + afterIdleEvict);
        }
    }

    private static void testLeakDetection() throws Exception {
        CopyOnWriteArrayList<LeakReport> reports = new CopyOnWriteArrayList<>();
        PoolConfig cfg = PoolConfig.builder()
                .minPoolSize(1)
                .maxPoolSize(2)
                .leakDetectionThresholdMs(40)
                .evictionIntervalMs(0)
                .build();
        try (ConnectionPool pool = new ConnectionPool(cfg, new DefaultConnectionFactory(), reports::add)) {
            DbConnection leaked = pool.borrowConnection();
            Thread.sleep(70);
            pool.runMaintenance();

            check(reports.size() == 1, "Expected 1 leak report, got " + reports.size());
            check(reports.get(0).connectionId().equals(leaked.getConnectionId()), "Leak report ID mismatch");
            check(pool.getMetrics().detectedLeaks() == 1, "Leak metric should be 1");
            leaked.close();
        }
    }

    private static void testHighContentionStressMoreThreadsThanMaxPool() throws Exception {
        int maxPool = 5;
        int threads = 32;
        int opsPerThread = 20;

        PoolConfig cfg = PoolConfig.builder()
                .minPoolSize(2)
                .maxPoolSize(maxPool)
                .borrowTimeoutMs(5_000)
                .evictionIntervalMs(50)
                .build();

        try (ConnectionPool pool = new ConnectionPool(cfg, new DefaultConnectionFactory(), null)) {
            ExecutorService executor = Executors.newFixedThreadPool(threads);
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(threads);
            AtomicInteger maxObservedActive = new AtomicInteger(0);
            AtomicInteger errors = new AtomicInteger(0);

            for (int t = 0; t < threads; t++) {
                executor.submit(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < opsPerThread; i++) {
                            try (DbConnection conn = pool.borrowConnection()) {
                                int active = pool.getMetrics().activeConnections();
                                maxObservedActive.accumulateAndGet(active, Math::max);
                                check(active <= maxPool, "Active exceeded maxPoolSize: " + active);
                                conn.executeQuery("SELECT * FROM orders");
                                Thread.sleep(2);
                            }
                        }
                    } catch (Throwable ex) {
                        errors.incrementAndGet();
                        ex.printStackTrace();
                    } finally {
                        done.countDown();
                    }
                });
            }

            start.countDown();
            check(done.await(15, TimeUnit.SECONDS), "Stress test threads must finish without deadlock");
            executor.shutdown();

            PoolMetrics finalMetrics = pool.getMetrics();
            check(errors.get() == 0, "Zero errors expected during stress test, got " + errors.get());
            check(finalMetrics.totalBorrows() == (long) threads * opsPerThread,
                    "Expected " + (threads * opsPerThread) + " total borrows, got " + finalMetrics.totalBorrows());
            check(finalMetrics.activeConnections() == 0, "All connections must be returned");
            check(finalMetrics.totalConnections() <= maxPool, "Total connections must not exceed maxPool");
            check(maxObservedActive.get() > 1 && maxObservedActive.get() <= maxPool,
                    "Expected real concurrency <= maxPool, maxObservedActive=" + maxObservedActive.get());
            System.out.println("  [Pool stress stats] borrows=" + finalMetrics.totalBorrows()
                    + ", maxObservedActive=" + maxObservedActive.get()
                    + ", totalConns=" + finalMetrics.totalConnections());
        }
    }
}
