import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Low-Level Design #83: Thread-Safe Multi-Algorithm Rate Limiter System.
 *
 * <p>Key Patterns & Components:
 * <ul>
 *   <li>Strategy: RateLimiter interface with 4 algorithms (TokenBucket, SlidingWindowLog,
 *       FixedWindowCounter, LeakyBucket).</li>
 *   <li>Factory: RateLimiterFactory instantiating limiters from RateLimitConfig + NanoClock.</li>
 *   <li>Injectable Clock: NanoClock (SystemNanoClock + deterministic FakeNanoClock).</li>
 *   <li>Concurrency: ConcurrentHashMap per-key state with fine-grained per-bucket ReentrantLock.</li>
 *   <li>Service Layer: RateLimitService supporting per-route and per-client-tier overrides.</li>
 * </ul>
 */
public class RateLimiterSystem {

    // =========================================================================
    // 1. Clock Abstraction (Zero Flaky Sleeps in Tests)
    // =========================================================================

    @FunctionalInterface
    public interface NanoClock {
        long nanoTime();
    }

    public static final class SystemNanoClock implements NanoClock {
        @Override
        public long nanoTime() {
            return System.nanoTime();
        }
    }

    public static final class FakeNanoClock implements NanoClock {
        private final AtomicLong currentNanos;

        public FakeNanoClock(long initialNanos) {
            this.currentNanos = new AtomicLong(initialNanos);
        }

        @Override
        public long nanoTime() {
            return currentNanos.get();
        }

        public long advance(long duration, TimeUnit unit) {
            if (duration < 0) {
                throw new IllegalArgumentException("Cannot rewind monotonic FakeNanoClock");
            }
            return currentNanos.addAndGet(unit.toNanos(duration));
        }
    }

    // =========================================================================
    // 2. Enums, Exceptions, Decision & Configuration
    // =========================================================================

    public enum RateLimitAlgorithm {
        TOKEN_BUCKET,
        SLIDING_WINDOW_LOG,
        FIXED_WINDOW_COUNTER,
        LEAKY_BUCKET
    }

    public static class InvalidRateLimitConfigException extends RuntimeException {
        public InvalidRateLimitConfigException(String message) {
            super(message);
        }
    }

    public static class InvalidPermitsException extends RuntimeException {
        public InvalidPermitsException(String message) {
            super(message);
        }
    }

    public static final class RateLimitDecision {
        private final boolean allowed;
        private final long limit;
        private final long remaining;
        private final long retryAfterNanos;
        private final RateLimitAlgorithm algorithm;
        private final String key;

        public RateLimitDecision(
                boolean allowed,
                long limit,
                long remaining,
                long retryAfterNanos,
                RateLimitAlgorithm algorithm,
                String key) {
            this.allowed = allowed;
            this.limit = limit;
            this.remaining = Math.max(0L, remaining);
            this.retryAfterNanos = Math.max(0L, retryAfterNanos);
            this.algorithm = algorithm;
            this.key = key;
        }

        public boolean allowed() { return allowed; }
        public long limit() { return limit; }
        public long remaining() { return remaining; }
        public long retryAfterNanos() { return retryAfterNanos; }
        public RateLimitAlgorithm algorithm() { return algorithm; }
        public String key() { return key; }
    }

    public static final class RateLimitConfig {
        private final RateLimitAlgorithm algorithm;
        private final long capacity;
        private final double ratePerSecond;
        private final long windowNanos;

        private RateLimitConfig(
                RateLimitAlgorithm algorithm,
                long capacity,
                double ratePerSecond,
                long windowNanos) {
            this.algorithm = Objects.requireNonNull(algorithm, "algorithm");
            if (capacity <= 0) {
                throw new InvalidRateLimitConfigException("capacity/maxRequests must be > 0");
            }
            this.capacity = capacity;
            this.ratePerSecond = ratePerSecond;
            this.windowNanos = windowNanos;
        }

        public static RateLimitConfig tokenBucket(long capacity, double refillTokensPerSecond) {
            if (refillTokensPerSecond <= 0) {
                throw new InvalidRateLimitConfigException("refillTokensPerSecond must be > 0");
            }
            return new RateLimitConfig(RateLimitAlgorithm.TOKEN_BUCKET, capacity, refillTokensPerSecond, 0L);
        }

        public static RateLimitConfig slidingWindowLog(long maxRequests, long duration, TimeUnit unit) {
            long nanos = unit.toNanos(duration);
            if (nanos <= 0) {
                throw new InvalidRateLimitConfigException("window duration must be > 0");
            }
            return new RateLimitConfig(RateLimitAlgorithm.SLIDING_WINDOW_LOG, maxRequests, 0.0, nanos);
        }

        public static RateLimitConfig fixedWindowCounter(long maxRequests, long duration, TimeUnit unit) {
            long nanos = unit.toNanos(duration);
            if (nanos <= 0) {
                throw new InvalidRateLimitConfigException("window duration must be > 0");
            }
            return new RateLimitConfig(RateLimitAlgorithm.FIXED_WINDOW_COUNTER, maxRequests, 0.0, nanos);
        }

        public static RateLimitConfig leakyBucket(long capacity, double leakRatePerSecond) {
            if (leakRatePerSecond <= 0) {
                throw new InvalidRateLimitConfigException("leakRatePerSecond must be > 0");
            }
            return new RateLimitConfig(RateLimitAlgorithm.LEAKY_BUCKET, capacity, leakRatePerSecond, 0L);
        }

        public RateLimitAlgorithm algorithm() { return algorithm; }
        public long capacity() { return capacity; }
        public double ratePerSecond() { return ratePerSecond; }
        public long windowNanos() { return windowNanos; }
    }

    // =========================================================================
    // 3. Strategy Interface
    // =========================================================================

    public interface RateLimiter {
        RateLimitAlgorithm algorithm();

        RateLimitDecision tryAcquire(String key, int permits);

        default RateLimitDecision tryAcquire(String key) {
            return tryAcquire(key, 1);
        }
    }

    private static void validateKeyAndPermits(String key, int permits) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("Rate limit key must not be blank");
        }
        if (permits <= 0) {
            throw new InvalidPermitsException("permits must be > 0, got " + permits);
        }
    }

    // =========================================================================
    // 4. Concrete Thread-Safe Rate Limiter Strategies
    // =========================================================================

    /**
     * Token Bucket: supports controlled bursts up to capacity while sustaining
     * a steady average refill rate.
     */
    public static final class TokenBucketRateLimiter implements RateLimiter {
        private static final class BucketState {
            final ReentrantLock lock = new ReentrantLock();
            double tokens;
            long lastRefillNanos;

            BucketState(double initialTokens, long nowNanos) {
                this.tokens = initialTokens;
                this.lastRefillNanos = nowNanos;
            }
        }

        private final long capacity;
        private final double refillPerSecond;
        private final NanoClock clock;
        private final ConcurrentHashMap<String, BucketState> buckets = new ConcurrentHashMap<>();

        public TokenBucketRateLimiter(long capacity, double refillPerSecond, NanoClock clock) {
            if (capacity <= 0 || refillPerSecond <= 0) {
                throw new InvalidRateLimitConfigException("Invalid token bucket config");
            }
            this.capacity = capacity;
            this.refillPerSecond = refillPerSecond;
            this.clock = Objects.requireNonNull(clock, "clock");
        }

        @Override
        public RateLimitAlgorithm algorithm() {
            return RateLimitAlgorithm.TOKEN_BUCKET;
        }

        @Override
        public RateLimitDecision tryAcquire(String key, int permits) {
            validateKeyAndPermits(key, permits);
            if (permits > capacity) {
                return new RateLimitDecision(
                        false, capacity, 0L, Long.MAX_VALUE, algorithm(), key);
            }
            BucketState state = buckets.computeIfAbsent(
                    key, k -> new BucketState(capacity, clock.nanoTime()));

            state.lock.lock();
            try {
                long now = clock.nanoTime();
                if (now > state.lastRefillNanos) {
                    long elapsedNanos = now - state.lastRefillNanos;
                    double added = (elapsedNanos * refillPerSecond) / 1_000_000_000.0;
                    state.tokens = Math.min(capacity, state.tokens + added);
                    state.lastRefillNanos = now;
                }

                if (state.tokens >= permits) {
                    state.tokens -= permits;
                    long remaining = (long) Math.floor(state.tokens + 1e-9);
                    return new RateLimitDecision(true, capacity, remaining, 0L, algorithm(), key);
                }

                double deficit = permits - state.tokens;
                long retryNanos = (long) Math.ceil((deficit / refillPerSecond) * 1_000_000_000.0);
                long remaining = (long) Math.floor(state.tokens);
                return new RateLimitDecision(
                        false, capacity, remaining, Math.max(1L, retryNanos), algorithm(), key);
            } finally {
                state.lock.unlock();
            }
        }
    }

    /**
     * Sliding Window Log: exact rolling-window enforcement with zero boundary bursts.
     */
    public static final class SlidingWindowLogRateLimiter implements RateLimiter {
        private static final class WindowState {
            final ReentrantLock lock = new ReentrantLock();
            final Deque<Long> timestamps = new ArrayDeque<>();
        }

        private final long maxRequests;
        private final long windowNanos;
        private final NanoClock clock;
        private final ConcurrentHashMap<String, WindowState> windows = new ConcurrentHashMap<>();

        public SlidingWindowLogRateLimiter(long maxRequests, long windowNanos, NanoClock clock) {
            if (maxRequests <= 0 || windowNanos <= 0) {
                throw new InvalidRateLimitConfigException("Invalid sliding window config");
            }
            this.maxRequests = maxRequests;
            this.windowNanos = windowNanos;
            this.clock = Objects.requireNonNull(clock, "clock");
        }

        @Override
        public RateLimitAlgorithm algorithm() {
            return RateLimitAlgorithm.SLIDING_WINDOW_LOG;
        }

        @Override
        public RateLimitDecision tryAcquire(String key, int permits) {
            validateKeyAndPermits(key, permits);
            if (permits > maxRequests) {
                return new RateLimitDecision(
                        false, maxRequests, 0L, Long.MAX_VALUE, algorithm(), key);
            }
            WindowState state = windows.computeIfAbsent(key, k -> new WindowState());

            state.lock.lock();
            try {
                long now = clock.nanoTime();
                long cutoff = now - windowNanos;
                while (!state.timestamps.isEmpty() && state.timestamps.peekFirst() <= cutoff) {
                    state.timestamps.pollFirst();
                }

                if (state.timestamps.size() + permits <= maxRequests) {
                    for (int i = 0; i < permits; i++) {
                        state.timestamps.addLast(now);
                    }
                    long remaining = maxRequests - state.timestamps.size();
                    return new RateLimitDecision(true, maxRequests, remaining, 0L, algorithm(), key);
                }

                int needToEvict = (int) (state.timestamps.size() + permits - maxRequests);
                long targetTs = now;
                int idx = 0;
                for (long ts : state.timestamps) {
                    idx++;
                    if (idx == needToEvict) {
                        targetTs = ts;
                        break;
                    }
                }
                long retryNanos = Math.max(1L, (targetTs + windowNanos) - now);
                long remaining = maxRequests - state.timestamps.size();
                return new RateLimitDecision(false, maxRequests, remaining, retryNanos, algorithm(), key);
            } finally {
                state.lock.unlock();
            }
        }
    }

    /**
     * Fixed Window Counter: O(1) memory per key, resets cleanly on fixed time boundaries.
     */
    public static final class FixedWindowCounterRateLimiter implements RateLimiter {
        private static final class FixedState {
            final ReentrantLock lock = new ReentrantLock();
            long windowIndex;
            long count;

            FixedState(long windowIndex) {
                this.windowIndex = windowIndex;
            }
        }

        private final long maxRequests;
        private final long windowNanos;
        private final NanoClock clock;
        private final ConcurrentHashMap<String, FixedState> windows = new ConcurrentHashMap<>();

        public FixedWindowCounterRateLimiter(long maxRequests, long windowNanos, NanoClock clock) {
            if (maxRequests <= 0 || windowNanos <= 0) {
                throw new InvalidRateLimitConfigException("Invalid fixed window config");
            }
            this.maxRequests = maxRequests;
            this.windowNanos = windowNanos;
            this.clock = Objects.requireNonNull(clock, "clock");
        }

        @Override
        public RateLimitAlgorithm algorithm() {
            return RateLimitAlgorithm.FIXED_WINDOW_COUNTER;
        }

        @Override
        public RateLimitDecision tryAcquire(String key, int permits) {
            validateKeyAndPermits(key, permits);
            if (permits > maxRequests) {
                return new RateLimitDecision(
                        false, maxRequests, 0L, Long.MAX_VALUE, algorithm(), key);
            }
            long now = clock.nanoTime();
            long currentWindow = Math.floorDiv(now, windowNanos);
            FixedState state = windows.computeIfAbsent(key, k -> new FixedState(currentWindow));

            state.lock.lock();
            try {
                // Re-read inside lock to stay consistent with serialized state
                long lockedNow = clock.nanoTime();
                long lockedWindow = Math.floorDiv(lockedNow, windowNanos);
                if (lockedWindow != state.windowIndex) {
                    state.windowIndex = lockedWindow;
                    state.count = 0L;
                }

                if (state.count + permits <= maxRequests) {
                    state.count += permits;
                    return new RateLimitDecision(
                            true, maxRequests, maxRequests - state.count, 0L, algorithm(), key);
                }

                long nextWindowStart = (lockedWindow + 1L) * windowNanos;
                long retryNanos = Math.max(1L, nextWindowStart - lockedNow);
                return new RateLimitDecision(
                        false, maxRequests, maxRequests - state.count, retryNanos, algorithm(), key);
            } finally {
                state.lock.unlock();
            }
        }
    }

    /**
     * Leaky Bucket: smooths bursty arrivals into a steady outflow leak rate.
     */
    public static final class LeakyBucketRateLimiter implements RateLimiter {
        private static final class LeakyState {
            final ReentrantLock lock = new ReentrantLock();
            double waterLevel;
            long lastLeakNanos;

            LeakyState(long nowNanos) {
                this.waterLevel = 0.0;
                this.lastLeakNanos = nowNanos;
            }
        }

        private final long capacity;
        private final double leakRatePerSecond;
        private final NanoClock clock;
        private final ConcurrentHashMap<String, LeakyState> buckets = new ConcurrentHashMap<>();

        public LeakyBucketRateLimiter(long capacity, double leakRatePerSecond, NanoClock clock) {
            if (capacity <= 0 || leakRatePerSecond <= 0) {
                throw new InvalidRateLimitConfigException("Invalid leaky bucket config");
            }
            this.capacity = capacity;
            this.leakRatePerSecond = leakRatePerSecond;
            this.clock = Objects.requireNonNull(clock, "clock");
        }

        @Override
        public RateLimitAlgorithm algorithm() {
            return RateLimitAlgorithm.LEAKY_BUCKET;
        }

        @Override
        public RateLimitDecision tryAcquire(String key, int permits) {
            validateKeyAndPermits(key, permits);
            if (permits > capacity) {
                return new RateLimitDecision(
                        false, capacity, 0L, Long.MAX_VALUE, algorithm(), key);
            }
            LeakyState state = buckets.computeIfAbsent(key, k -> new LeakyState(clock.nanoTime()));

            state.lock.lock();
            try {
                long now = clock.nanoTime();
                if (now > state.lastLeakNanos) {
                    long elapsedNanos = now - state.lastLeakNanos;
                    double leaked = (elapsedNanos * leakRatePerSecond) / 1_000_000_000.0;
                    state.waterLevel = Math.max(0.0, state.waterLevel - leaked);
                    state.lastLeakNanos = now;
                }

                if (state.waterLevel + permits <= capacity + 1e-9) {
                    state.waterLevel += permits;
                    long remaining = (long) Math.floor(Math.max(0.0, capacity - state.waterLevel) + 1e-9);
                    return new RateLimitDecision(true, capacity, remaining, 0L, algorithm(), key);
                }

                double overflow = (state.waterLevel + permits) - capacity;
                long retryNanos = (long) Math.ceil((overflow / leakRatePerSecond) * 1_000_000_000.0);
                long remaining = (long) Math.floor(Math.max(0.0, capacity - state.waterLevel));
                return new RateLimitDecision(
                        false, capacity, remaining, Math.max(1L, retryNanos), algorithm(), key);
            } finally {
                state.lock.unlock();
            }
        }
    }

    // =========================================================================
    // 5. Factory & Per-Client / Per-Route RateLimitService
    // =========================================================================

    public static final class RateLimiterFactory {
        private RateLimiterFactory() {}

        public static RateLimiter create(RateLimitConfig config, NanoClock clock) {
            Objects.requireNonNull(config, "config");
            Objects.requireNonNull(clock, "clock");
            return switch (config.algorithm()) {
                case TOKEN_BUCKET -> new TokenBucketRateLimiter(
                        config.capacity(), config.ratePerSecond(), clock);
                case SLIDING_WINDOW_LOG -> new SlidingWindowLogRateLimiter(
                        config.capacity(), config.windowNanos(), clock);
                case FIXED_WINDOW_COUNTER -> new FixedWindowCounterRateLimiter(
                        config.capacity(), config.windowNanos(), clock);
                case LEAKY_BUCKET -> new LeakyBucketRateLimiter(
                        config.capacity(), config.ratePerSecond(), clock);
            };
        }
    }

    public static final class RateLimitService {
        private static final String DEFAULT_RULE_KEY = "__DEFAULT__";

        private final NanoClock clock;
        private final ConcurrentHashMap<String, RateLimiter> ruleLimiters = new ConcurrentHashMap<>();

        public RateLimitService(RateLimitConfig defaultConfig, NanoClock clock) {
            this.clock = Objects.requireNonNull(clock, "clock");
            this.ruleLimiters.put(DEFAULT_RULE_KEY, RateLimiterFactory.create(defaultConfig, clock));
        }

        public void configureRoute(String route, RateLimitConfig config) {
            Objects.requireNonNull(route, "route");
            ruleLimiters.put(routeRuleKey(route), RateLimiterFactory.create(config, clock));
        }

        public void configureClientRoute(String clientId, String route, RateLimitConfig config) {
            Objects.requireNonNull(clientId, "clientId");
            Objects.requireNonNull(route, "route");
            ruleLimiters.put(clientRouteRuleKey(clientId, route), RateLimiterFactory.create(config, clock));
        }

        public RateLimitDecision allowRequest(String clientId, String route) {
            return allowRequest(clientId, route, 1);
        }

        public RateLimitDecision allowRequest(String clientId, String route, int permits) {
            RateLimiter limiter = ruleLimiters.get(clientRouteRuleKey(clientId, route));
            String bucketKey;
            if (limiter != null) {
                bucketKey = clientId + "@" + route + ":tier";
            } else {
                limiter = ruleLimiters.get(routeRuleKey(route));
                if (limiter != null) {
                    bucketKey = clientId + "@" + route;
                } else {
                    limiter = ruleLimiters.get(DEFAULT_RULE_KEY);
                    bucketKey = clientId + "@DEFAULT";
                }
            }
            return limiter.tryAcquire(bucketKey, permits);
        }

        private static String routeRuleKey(String route) {
            return "ROUTE::" + route;
        }

        private static String clientRouteRuleKey(String clientId, String route) {
            return "CLIENT_ROUTE::" + clientId + "::" + route;
        }
    }

    // =========================================================================
    // 6. Deterministic Self-Test Suite (Time-Controlled + Stress Tests)
    // =========================================================================

    private static void check(boolean condition, String msg) {
        if (!condition) {
            throw new AssertionError("CHECK FAILED: " + msg);
        }
    }

    public static void main(String[] args) throws Exception {
        testTokenBucketDeterministic();
        testSlidingWindowLogDeterministic();
        testFixedWindowCounterDeterministic();
        testLeakyBucketDeterministic();
        testPerClientAndPerRouteService();
        testValidationErrors();
        testConcurrencyExactQuotaAllAlgorithms();
        System.out.println("ALL RateLimiterSystem TESTS PASSED!");
    }

    private static void testTokenBucketDeterministic() {
        FakeNanoClock clock = new FakeNanoClock(1_000_000_000L);
        RateLimiter limiter = RateLimiterFactory.create(RateLimitConfig.tokenBucket(5, 2.0), clock);

        // Consume full burst of 5
        for (int i = 0; i < 5; i++) {
            RateLimitDecision d = limiter.tryAcquire("user-1");
            check(d.allowed(), "TokenBucket burst " + i + " should be allowed");
            check(d.remaining() == (4 - i), "Remaining should decrement cleanly");
        }
        RateLimitDecision rejected = limiter.tryAcquire("user-1");
        check(!rejected.allowed(), "6th token should be rejected");
        check(rejected.retryAfterNanos() == 500_000_000L, "Expected 0.5s retryAfter, got " + rejected.retryAfterNanos());

        // Advance 1 second -> +2 tokens
        clock.advance(1, TimeUnit.SECONDS);
        check(limiter.tryAcquire("user-1", 2).allowed(), "Should allow 2 tokens after 1s refill");
        check(!limiter.tryAcquire("user-1", 1).allowed(), "Should reject after 2 tokens spent");
    }

    private static void testSlidingWindowLogDeterministic() {
        FakeNanoClock clock = new FakeNanoClock(0L);
        RateLimiter limiter = RateLimiterFactory.create(
                RateLimitConfig.slidingWindowLog(3, 10, TimeUnit.SECONDS), clock);

        check(limiter.tryAcquire("ip-1").allowed(), "t=0 #1");
        clock.advance(4, TimeUnit.SECONDS);
        check(limiter.tryAcquire("ip-1").allowed(), "t=4 #2");
        clock.advance(4, TimeUnit.SECONDS);
        check(limiter.tryAcquire("ip-1").allowed(), "t=8 #3");

        RateLimitDecision blocked = limiter.tryAcquire("ip-1");
        check(!blocked.allowed(), "t=8 #4 should be blocked");
        check(blocked.retryAfterNanos() == TimeUnit.SECONDS.toNanos(2), "Oldest at t=0 expires at t=10 (2s left)");

        // Advance 2s -> t=10 -> t=0 entry expires
        clock.advance(2, TimeUnit.SECONDS);
        check(limiter.tryAcquire("ip-1").allowed(), "t=10 should allow 1 after oldest expired");
        check(!limiter.tryAcquire("ip-1").allowed(), "t=10 still has t=4, t=8, t=10 (3/3)");
    }

    private static void testFixedWindowCounterDeterministic() {
        FakeNanoClock clock = new FakeNanoClock(0L);
        RateLimiter limiter = RateLimiterFactory.create(
                RateLimitConfig.fixedWindowCounter(2, 10, TimeUnit.SECONDS), clock);

        clock.advance(9, TimeUnit.SECONDS); // t=9s (window 0)
        check(limiter.tryAcquire("k").allowed(), "w0 #1");
        check(limiter.tryAcquire("k").allowed(), "w0 #2");
        RateLimitDecision blocked = limiter.tryAcquire("k");
        check(!blocked.allowed(), "w0 #3 rejected");
        check(blocked.retryAfterNanos() == TimeUnit.SECONDS.toNanos(1), "1s until window 1 at t=10s");

        clock.advance(1, TimeUnit.SECONDS); // t=10s (window 1)
        check(limiter.tryAcquire("k", 2).allowed(), "w1 should allow fresh 2 permits");
    }

    private static void testLeakyBucketDeterministic() {
        FakeNanoClock clock = new FakeNanoClock(0L);
        RateLimiter limiter = RateLimiterFactory.create(
                RateLimitConfig.leakyBucket(4, 1.0), clock); // leaks 1/sec

        check(limiter.tryAcquire("svc", 4).allowed(), "Fill bucket to 4/4");
        RateLimitDecision full = limiter.tryAcquire("svc", 1);
        check(!full.allowed(), "Bucket full at 4/4");
        check(full.retryAfterNanos() == TimeUnit.SECONDS.toNanos(1), "Need 1s to leak 1 unit");

        clock.advance(2500, TimeUnit.MILLISECONDS); // leaks 2.5 -> waterLevel = 1.5
        check(limiter.tryAcquire("svc", 2).allowed(), "1.5 + 2 = 3.5 <= 4");
        check(!limiter.tryAcquire("svc", 1).allowed(), "3.5 + 1 = 4.5 > 4");
    }

    private static void testPerClientAndPerRouteService() {
        FakeNanoClock clock = new FakeNanoClock(10_000_000_000L);
        RateLimitService service = new RateLimitService(
                RateLimitConfig.fixedWindowCounter(10, 1, TimeUnit.MINUTES), clock);
        service.configureRoute("/api/login", RateLimitConfig.slidingWindowLog(2, 1, TimeUnit.MINUTES));
        service.configureClientRoute("vip-client", "/api/login", RateLimitConfig.tokenBucket(5, 1.0));

        // Regular client hits route limit of 2
        check(service.allowRequest("std-user", "/api/login").allowed(), "std #1");
        check(service.allowRequest("std-user", "/api/login").allowed(), "std #2");
        check(!service.allowRequest("std-user", "/api/login").allowed(), "std #3 blocked at route limit 2");

        // VIP client gets override limit of 5
        for (int i = 0; i < 5; i++) {
            check(service.allowRequest("vip-client", "/api/login").allowed(), "vip #" + i);
        }
        check(!service.allowRequest("vip-client", "/api/login").allowed(), "vip #6 blocked at tier limit 5");

        // Unconfigured route uses default limit of 10
        for (int i = 0; i < 10; i++) {
            check(service.allowRequest("std-user", "/api/items").allowed(), "default #" + i);
        }
        check(!service.allowRequest("std-user", "/api/items").allowed(), "default #11 blocked");
    }

    private static void testValidationErrors() {
        boolean caughtConfig = false;
        try {
            RateLimitConfig.tokenBucket(0, 1.0);
        } catch (InvalidRateLimitConfigException expected) {
            caughtConfig = true;
        }
        check(caughtConfig, "Expected InvalidRateLimitConfigException for capacity=0");

        boolean caughtPermits = false;
        try {
            RateLimiter limiter = RateLimiterFactory.create(
                    RateLimitConfig.tokenBucket(5, 1.0), new FakeNanoClock(0));
            limiter.tryAcquire("k", 0);
        } catch (InvalidPermitsException expected) {
            caughtPermits = true;
        }
        check(caughtPermits, "Expected InvalidPermitsException for permits=0");
    }

    private static void testConcurrencyExactQuotaAllAlgorithms() throws Exception {
        int quota = 250;
        int threads = 32;
        int attemptsPerThread = 200; // 6,400 concurrent checks against a frozen clock

        RateLimitConfig[] configs = {
                RateLimitConfig.tokenBucket(quota, 10.0),
                RateLimitConfig.slidingWindowLog(quota, 60, TimeUnit.SECONDS),
                RateLimitConfig.fixedWindowCounter(quota, 60, TimeUnit.SECONDS),
                RateLimitConfig.leakyBucket(quota, 10.0)
        };

        for (RateLimitConfig cfg : configs) {
            FakeNanoClock frozenClock = new FakeNanoClock(1_000_000_000L);
            RateLimiter limiter = RateLimiterFactory.create(cfg, frozenClock);
            AtomicInteger allowed = new AtomicInteger();
            AtomicInteger rejected = new AtomicInteger();

            ExecutorService pool = Executors.newFixedThreadPool(threads);
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(threads);

            for (int t = 0; t < threads; t++) {
                pool.submit(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < attemptsPerThread; i++) {
                            if (limiter.tryAcquire("shared-hot-key").allowed()) {
                                allowed.incrementAndGet();
                            } else {
                                rejected.incrementAndGet();
                            }
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
            }

            start.countDown();
            check(done.await(10, TimeUnit.SECONDS), "Stress test timed out for " + cfg.algorithm());
            pool.shutdownNow();

            int total = threads * attemptsPerThread;
            check(allowed.get() == quota,
                    cfg.algorithm() + ": expected EXACT quota " + quota + ", got " + allowed.get());
            check(rejected.get() == total - quota,
                    cfg.algorithm() + ": expected rejected " + (total - quota) + ", got " + rejected.get());
        }
    }
}
