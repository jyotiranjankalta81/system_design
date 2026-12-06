import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe Payment Processing Framework (LLD 89).
 * Patterns: Factory + Strategy + State Machine + Template Method + Adapter.
 * Highlights:
 * - PaymentMethod (CARD, UPI, WALLET, NET_BANKING) with Factory-backed validators
 * - PaymentGateway adapter abstraction (StripeGateway, RazorpayGateway) with Template Method lifecycle
 * - GatewayRouterStrategy (LowestFeeRouterStrategy, PrimaryFailoverRouterStrategy)
 * - Payment state machine: CREATED -> AUTHORIZED -> CAPTURED | FAILED -> REFUNDED
 * - Thread-safe IdempotencyStore deduplicating concurrent racing requests with identical idempotencyKey
 * - Retry on transient gateway errors + automatic failover to backup gateway
 */
public class PaymentProcessingFramework {

    // ==================== Enums & Exceptions ====================

    public enum PaymentMethod {
        CARD, UPI, WALLET, NET_BANKING
    }

    public enum PaymentStatus {
        CREATED, AUTHORIZED, CAPTURED, FAILED, REFUNDED
    }

    public static class PaymentException extends RuntimeException {
        public PaymentException(String message) { super(message); }
        public PaymentException(String message, Throwable cause) { super(message, cause); }
    }

    public static class ValidationException extends PaymentException {
        public ValidationException(String message) { super(message); }
    }

    public static class InvalidStateTransitionException extends PaymentException {
        public InvalidStateTransitionException(String message) { super(message); }
    }

    public static class IdempotencyConflictException extends PaymentException {
        public IdempotencyConflictException(String message) { super(message); }
    }

    public static class TransientGatewayException extends PaymentException {
        public TransientGatewayException(String message) { super(message); }
    }

    public static class PermanentDeclineException extends PaymentException {
        public PermanentDeclineException(String message) { super(message); }
    }

    // ==================== Request & Transaction State Machine ====================

    public static final class PaymentRequest {
        private final String idempotencyKey;
        private final String orderId;
        private final String userId;
        private final BigDecimal amount;
        private final String currency;
        private final PaymentMethod method;
        private final Map<String, String> metadata;

        public PaymentRequest(String idempotencyKey, String orderId, String userId,
                              BigDecimal amount, String currency, PaymentMethod method,
                              Map<String, String> metadata) {
            this.idempotencyKey = Objects.requireNonNull(idempotencyKey, "idempotencyKey");
            this.orderId = Objects.requireNonNull(orderId, "orderId");
            this.userId = Objects.requireNonNull(userId, "userId");
            if (amount == null || amount.compareTo(BigDecimal.ZERO) <= 0) {
                throw new ValidationException("Amount must be positive");
            }
            this.amount = amount.setScale(2, RoundingMode.HALF_UP);
            this.currency = Objects.requireNonNull(currency, "currency");
            this.method = Objects.requireNonNull(method, "method");
            this.metadata = metadata == null ? Collections.emptyMap() : Collections.unmodifiableMap(Map.copyOf(metadata));
        }

        public String getIdempotencyKey() { return idempotencyKey; }
        public String getOrderId() { return orderId; }
        public String getUserId() { return userId; }
        public BigDecimal getAmount() { return amount; }
        public String getCurrency() { return currency; }
        public PaymentMethod getMethod() { return method; }
        public Map<String, String> getMetadata() { return metadata; }

        public String fingerprint() {
            return orderId + "|" + userId + "|" + amount.toPlainString() + "|" + currency + "|" + method;
        }
    }

    /**
     * Enforces explicit payment state machine transitions:
     * CREATED -> AUTHORIZED -> CAPTURED -> REFUNDED
     * CREATED | AUTHORIZED -> FAILED
     */
    public static final class PaymentTransaction {
        private static final Map<PaymentStatus, Set<PaymentStatus>> ALLOWED_TRANSITIONS = Map.of(
                PaymentStatus.CREATED, EnumSet.of(PaymentStatus.AUTHORIZED, PaymentStatus.FAILED),
                PaymentStatus.AUTHORIZED, EnumSet.of(PaymentStatus.CAPTURED, PaymentStatus.FAILED),
                PaymentStatus.CAPTURED, EnumSet.of(PaymentStatus.REFUNDED),
                PaymentStatus.FAILED, EnumSet.noneOf(PaymentStatus.class),
                PaymentStatus.REFUNDED, EnumSet.noneOf(PaymentStatus.class)
        );

        private final String transactionId;
        private final String idempotencyKey;
        private final String orderId;
        private final BigDecimal amount;
        private final PaymentMethod method;
        private final Instant createdAt;
        private final ReentrantLock lock = new ReentrantLock();

        private PaymentStatus status = PaymentStatus.CREATED;
        private String gatewayName;
        private String gatewayReference;
        private String failureReason;
        private BigDecimal gatewayFee = BigDecimal.ZERO;

        public PaymentTransaction(String transactionId, PaymentRequest req) {
            this.transactionId = transactionId;
            this.idempotencyKey = req.getIdempotencyKey();
            this.orderId = req.getOrderId();
            this.amount = req.getAmount();
            this.method = req.getMethod();
            this.createdAt = Instant.now();
        }

        public void transitionTo(PaymentStatus next) {
            lock.lock();
            try {
                Set<PaymentStatus> allowed = ALLOWED_TRANSITIONS.getOrDefault(status, EnumSet.noneOf(PaymentStatus.class));
                if (!allowed.contains(next)) {
                    throw new InvalidStateTransitionException(
                            "Illegal transition " + status + " -> " + next + " for tx " + transactionId);
                }
                this.status = next;
            } finally {
                lock.unlock();
            }
        }

        public PaymentStatus getStatus() {
            lock.lock();
            try { return status; } finally { lock.unlock(); }
        }

        void setGatewayDetails(String gatewayName, String gatewayReference, BigDecimal fee) {
            lock.lock();
            try {
                this.gatewayName = gatewayName;
                this.gatewayReference = gatewayReference;
                this.gatewayFee = fee;
            } finally {
                lock.unlock();
            }
        }

        void setFailureReason(String reason) {
            lock.lock();
            try { this.failureReason = reason; } finally { lock.unlock(); }
        }

        public String getTransactionId() { return transactionId; }
        public String getIdempotencyKey() { return idempotencyKey; }
        public String getOrderId() { return orderId; }
        public BigDecimal getAmount() { return amount; }
        public PaymentMethod getMethod() { return method; }
        public Instant getCreatedAt() { return createdAt; }
        public String getGatewayName() { lock.lock(); try { return gatewayName; } finally { lock.unlock(); } }
        public String getGatewayReference() { lock.lock(); try { return gatewayReference; } finally { lock.unlock(); } }
        public String getFailureReason() { lock.lock(); try { return failureReason; } finally { lock.unlock(); } }
        public BigDecimal getGatewayFee() { lock.lock(); try { return gatewayFee; } finally { lock.unlock(); } }
    }

    // ==================== Factory Pattern: Method-Specific Validators ====================

    public interface PaymentValidator {
        void validate(PaymentRequest request);
    }

    public static final class PaymentValidatorFactory {
        private PaymentValidatorFactory() {}

        public static PaymentValidator getValidator(PaymentMethod method) {
            return switch (method) {
                case CARD -> req -> {
                    String last4 = req.getMetadata().get("cardLast4");
                    if (last4 == null || !last4.matches("\\d{4}")) {
                        throw new ValidationException("CARD requires 4-digit cardLast4 metadata");
                    }
                };
                case UPI -> req -> {
                    String vpa = req.getMetadata().get("upiVpa");
                    if (vpa == null || !vpa.contains("@")) {
                        throw new ValidationException("UPI requires valid upiVpa containing '@'");
                    }
                };
                case WALLET -> req -> {
                    String walletId = req.getMetadata().get("walletId");
                    if (walletId == null || walletId.isBlank()) {
                        throw new ValidationException("WALLET requires non-blank walletId");
                    }
                };
                case NET_BANKING -> req -> {
                    String bankCode = req.getMetadata().get("bankCode");
                    if (bankCode == null || bankCode.isBlank()) {
                        throw new ValidationException("NET_BANKING requires bankCode");
                    }
                };
            };
        }
    }

    // ==================== Adapter + Template Method: Payment Gateways ====================

    public interface PaymentGateway {
        String getName();
        boolean supports(PaymentMethod method);
        BigDecimal estimateFee(PaymentRequest request);
        String authorize(PaymentRequest request);
        String capture(String authRef, BigDecimal amount);
        void refund(String captureRef, BigDecimal amount);
    }

    /**
     * Template Method base class for PaymentGateway adapters:
     * standardizes capability checks, fee computation, and structured auth/capture hooks.
     */
    public static abstract class AbstractPaymentGateway implements PaymentGateway {
        private final String name;
        private final Set<PaymentMethod> supportedMethods;
        private final BigDecimal percentageFee;

        protected AbstractPaymentGateway(String name, Set<PaymentMethod> supportedMethods, BigDecimal percentageFee) {
            this.name = Objects.requireNonNull(name);
            this.supportedMethods = Collections.unmodifiableSet(EnumSet.copyOf(supportedMethods));
            this.percentageFee = Objects.requireNonNull(percentageFee);
        }

        @Override public String getName() { return name; }
        @Override public boolean supports(PaymentMethod method) { return supportedMethods.contains(method); }

        @Override
        public BigDecimal estimateFee(PaymentRequest request) {
            return request.getAmount().multiply(percentageFee)
                    .divide(new BigDecimal("100"), 2, RoundingMode.HALF_UP);
        }

        @Override
        public final String authorize(PaymentRequest request) {
            if (!supports(request.getMethod())) {
                throw new PermanentDeclineException(name + " does not support " + request.getMethod());
            }
            return doAuthorize(request);
        }

        @Override
        public final String capture(String authRef, BigDecimal amount) {
            return doCapture(authRef, amount);
        }

        @Override
        public final void refund(String captureRef, BigDecimal amount) {
            doRefund(captureRef, amount);
        }

        protected abstract String doAuthorize(PaymentRequest request);
        protected abstract String doCapture(String authRef, BigDecimal amount);
        protected abstract void doRefund(String captureRef, BigDecimal amount);
    }

    public static final class StripeGateway extends AbstractPaymentGateway {
        private final AtomicInteger transientFailuresRemaining = new AtomicInteger(0);
        private volatile boolean permanentDecline = false;
        private final AtomicInteger authorizeCallCount = new AtomicInteger(0);

        public StripeGateway() {
            super("Stripe", EnumSet.of(PaymentMethod.CARD, PaymentMethod.WALLET), new BigDecimal("2.90"));
        }

        public void setTransientFailuresRemaining(int count) { transientFailuresRemaining.set(count); }
        public void setPermanentDecline(boolean decline) { this.permanentDecline = decline; }
        public int getAuthorizeCallCount() { return authorizeCallCount.get(); }

        @Override
        protected String doAuthorize(PaymentRequest request) {
            authorizeCallCount.incrementAndGet();
            if (permanentDecline) {
                throw new PermanentDeclineException("Stripe declined card for order " + request.getOrderId());
            }
            if (transientFailuresRemaining.getAndUpdate(v -> v > 0 ? v - 1 : 0) > 0) {
                throw new TransientGatewayException("Stripe temporary 503 timeout");
            }
            return "STRIPE-AUTH-" + UUID.randomUUID().toString().substring(0, 8);
        }

        @Override
        protected String doCapture(String authRef, BigDecimal amount) {
            return "STRIPE-CAP-" + authRef.substring(Math.max(0, authRef.length() - 8));
        }

        @Override
        protected void doRefund(String captureRef, BigDecimal amount) {
            // Refund acknowledged
        }
    }

    public static final class RazorpayGateway extends AbstractPaymentGateway {
        private final AtomicInteger transientFailuresRemaining = new AtomicInteger(0);
        private final AtomicInteger authorizeCallCount = new AtomicInteger(0);

        public RazorpayGateway() {
            super("Razorpay", EnumSet.allOf(PaymentMethod.class), new BigDecimal("2.00"));
        }

        public void setTransientFailuresRemaining(int count) { transientFailuresRemaining.set(count); }
        public int getAuthorizeCallCount() { return authorizeCallCount.get(); }

        @Override
        protected String doAuthorize(PaymentRequest request) {
            authorizeCallCount.incrementAndGet();
            if (transientFailuresRemaining.getAndUpdate(v -> v > 0 ? v - 1 : 0) > 0) {
                throw new TransientGatewayException("Razorpay temporary network blip");
            }
            return "RZP-AUTH-" + UUID.randomUUID().toString().substring(0, 8);
        }

        @Override
        protected String doCapture(String authRef, BigDecimal amount) {
            return "RZP-CAP-" + authRef.substring(Math.max(0, authRef.length() - 8));
        }

        @Override
        protected void doRefund(String captureRef, BigDecimal amount) {
            // Refund acknowledged
        }
    }

    // ==================== Strategy Pattern: Gateway Routing ====================

    public interface GatewayRouterStrategy {
        List<PaymentGateway> route(PaymentRequest request, List<PaymentGateway> availableGateways);
    }

    public static final class LowestFeeRouterStrategy implements GatewayRouterStrategy {
        @Override
        public List<PaymentGateway> route(PaymentRequest request, List<PaymentGateway> availableGateways) {
            List<PaymentGateway> candidates = new ArrayList<>();
            for (PaymentGateway gw : availableGateways) {
                if (gw.supports(request.getMethod())) candidates.add(gw);
            }
            candidates.sort(Comparator.comparing(gw -> gw.estimateFee(request)));
            return candidates;
        }
    }

    public static final class PrimaryFailoverRouterStrategy implements GatewayRouterStrategy {
        private final String primaryGatewayName;

        public PrimaryFailoverRouterStrategy(String primaryGatewayName) {
            this.primaryGatewayName = Objects.requireNonNull(primaryGatewayName);
        }

        @Override
        public List<PaymentGateway> route(PaymentRequest request, List<PaymentGateway> availableGateways) {
            List<PaymentGateway> ordered = new ArrayList<>();
            for (PaymentGateway gw : availableGateways) {
                if (gw.supports(request.getMethod()) && gw.getName().equals(primaryGatewayName)) {
                    ordered.add(gw);
                }
            }
            for (PaymentGateway gw : availableGateways) {
                if (gw.supports(request.getMethod()) && !gw.getName().equals(primaryGatewayName)) {
                    ordered.add(gw);
                }
            }
            return ordered;
        }
    }

    // ==================== Thread-Safe Idempotency Store ====================

    public static final class IdempotencyStore {
        private record Entry(String fingerprint, CompletableFuture<PaymentTransaction> future) {}
        private final ConcurrentHashMap<String, Entry> entries = new ConcurrentHashMap<>();

        /**
         * Ensures only ONE execution runs per unique idempotencyKey even under concurrent racing callers.
         * Concurrent callers with the same key & fingerprint await the same CompletableFuture result.
         */
        public PaymentTransaction executeIdempotently(
                PaymentRequest request,
                java.util.function.Supplier<PaymentTransaction> executor) {
            String key = request.getIdempotencyKey();
            String fp = request.fingerprint();

            CompletableFuture<PaymentTransaction> newFuture = new CompletableFuture<>();
            Entry created = new Entry(fp, newFuture);
            Entry existing = entries.putIfAbsent(key, created);

            if (existing != null) {
                if (!existing.fingerprint().equals(fp)) {
                    throw new IdempotencyConflictException(
                            "Idempotency key '" + key + "' reused with different request parameters");
                }
                return awaitFuture(existing.future());
            }

            try {
                PaymentTransaction result = executor.get();
                newFuture.complete(result);
                return result;
            } catch (RuntimeException ex) {
                // Remove failed infrastructure entry only if not yet completed, or complete exceptionally
                newFuture.completeExceptionally(ex);
                throw ex;
            }
        }

        private PaymentTransaction awaitFuture(CompletableFuture<PaymentTransaction> f) {
            try {
                return f.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new PaymentException("Interrupted awaiting idempotent payment", e);
            } catch (ExecutionException e) {
                if (e.getCause() instanceof RuntimeException re) throw re;
                throw new PaymentException("Idempotent payment execution failed", e.getCause());
            }
        }
    }

    // ==================== Payment Processor Orchestrator ====================

    public static final class PaymentProcessor {
        private final List<PaymentGateway> gateways = new ArrayList<>();
        private volatile GatewayRouterStrategy routerStrategy;
        private final IdempotencyStore idempotencyStore = new IdempotencyStore();
        private final ConcurrentHashMap<String, PaymentTransaction> transactions = new ConcurrentHashMap<>();
        private final int maxRetriesPerGateway;

        public PaymentProcessor(List<PaymentGateway> gateways,
                                GatewayRouterStrategy routerStrategy,
                                int maxRetriesPerGateway) {
            this.gateways.addAll(Objects.requireNonNull(gateways));
            this.routerStrategy = Objects.requireNonNull(routerStrategy);
            if (maxRetriesPerGateway < 0) throw new IllegalArgumentException("maxRetriesPerGateway >= 0");
            this.maxRetriesPerGateway = maxRetriesPerGateway;
        }

        public void setRouterStrategy(GatewayRouterStrategy routerStrategy) {
            this.routerStrategy = Objects.requireNonNull(routerStrategy);
        }

        public PaymentTransaction processPayment(PaymentRequest request) {
            // Validate upfront before entering idempotency store on invalid payloads
            PaymentValidatorFactory.getValidator(request.getMethod()).validate(request);

            return idempotencyStore.executeIdempotently(request, () -> {
                String txId = "TX-" + UUID.randomUUID().toString().substring(0, 8);
                PaymentTransaction tx = new PaymentTransaction(txId, request);
                transactions.put(txId, tx);

                List<PaymentGateway> route = routerStrategy.route(request, gateways);
                if (route.isEmpty()) {
                    tx.setFailureReason("No gateway supports method " + request.getMethod());
                    tx.transitionTo(PaymentStatus.FAILED);
                    return tx;
                }

                String lastFailure = "Unknown gateway failure";
                for (PaymentGateway gw : route) {
                    int attempts = 0;
                    while (attempts <= maxRetriesPerGateway) {
                        attempts++;
                        try {
                            String authRef = gw.authorize(request);
                            tx.transitionTo(PaymentStatus.AUTHORIZED);
                            String capRef = gw.capture(authRef, request.getAmount());
                            tx.setGatewayDetails(gw.getName(), capRef, gw.estimateFee(request));
                            tx.transitionTo(PaymentStatus.CAPTURED);
                            return tx;
                        } catch (TransientGatewayException te) {
                            lastFailure = gw.getName() + " transient error: " + te.getMessage();
                            // retry same gateway up to maxRetriesPerGateway, then failover to next gateway
                        } catch (PermanentDeclineException pe) {
                            lastFailure = gw.getName() + " declined: " + pe.getMessage();
                            break; // permanent decline -> do not retry same gateway; try backup if any
                        }
                    }
                }

                tx.setFailureReason(lastFailure);
                tx.transitionTo(PaymentStatus.FAILED);
                return tx;
            });
        }

        public PaymentTransaction refund(String transactionId) {
            PaymentTransaction tx = transactions.get(transactionId);
            if (tx == null) throw new PaymentException("Transaction not found: " + transactionId);

            // Transition guard ensures only CAPTURED transactions can be refunded
            tx.transitionTo(PaymentStatus.REFUNDED);
            PaymentGateway gw = gateways.stream()
                    .filter(g -> g.getName().equals(tx.getGatewayName()))
                    .findFirst()
                    .orElseThrow(() -> new PaymentException("Gateway not found: " + tx.getGatewayName()));
            gw.refund(tx.getGatewayReference(), tx.getAmount());
            return tx;
        }
    }

    // ==================== Self-Test Suite ====================

    private static void check(boolean cond, String msg) {
        if (!cond) throw new AssertionError("CHECK FAILED: " + msg);
    }

    public static void main(String[] args) throws Exception {
        StripeGateway stripe = new StripeGateway();
        RazorpayGateway razorpay = new RazorpayGateway();

        // 1. Lowest fee routing: Razorpay (2.00%) < Stripe (2.90%) for CARD
        PaymentProcessor processor = new PaymentProcessor(
                List.of(stripe, razorpay), new LowestFeeRouterStrategy(), 2);

        PaymentRequest cardReq = new PaymentRequest(
                "IDEM-1", "ORD-1", "U1", new BigDecimal("100.00"), "USD",
                PaymentMethod.CARD, Map.of("cardLast4", "4242"));
        PaymentTransaction tx1 = processor.processPayment(cardReq);
        check(tx1.getStatus() == PaymentStatus.CAPTURED, "Card payment should be CAPTURED");
        check("Razorpay".equals(tx1.getGatewayName()), "Lowest fee router should pick Razorpay");
        check(tx1.getGatewayFee().compareTo(new BigDecimal("2.00")) == 0, "Razorpay 2% fee = 2.00");

        // Refund workflow & illegal state transition check
        processor.refund(tx1.getTransactionId());
        check(tx1.getStatus() == PaymentStatus.REFUNDED, "Transaction must be REFUNDED");
        boolean illegalRefundAgain = false;
        try {
            processor.refund(tx1.getTransactionId());
        } catch (InvalidStateTransitionException e) {
            illegalRefundAgain = true;
        }
        check(illegalRefundAgain, "Double refund must throw InvalidStateTransitionException");

        // Direct state machine guard test: CREATED -> CAPTURED directly is illegal
        PaymentTransaction rawTx = new PaymentTransaction("TX-RAW", cardReq);
        boolean illegalJump = false;
        try {
            rawTx.transitionTo(PaymentStatus.CAPTURED);
        } catch (InvalidStateTransitionException e) {
            illegalJump = true;
        }
        check(illegalJump, "Direct CREATED -> CAPTURED must be rejected");

        // 2. Validation factory checks (UPI, WALLET, NET_BANKING)
        boolean badUpi = false;
        try {
            processor.processPayment(new PaymentRequest(
                    "IDEM-BAD-UPI", "ORD-2", "U1", new BigDecimal("50.00"), "INR",
                    PaymentMethod.UPI, Map.of("upiVpa", "invalidvpa")));
        } catch (ValidationException e) {
            badUpi = true;
        }
        check(badUpi, "Invalid UPI VPA must fail ValidationException");

        // 3. Transient retry & Primary+Failover routing test
        processor.setRouterStrategy(new PrimaryFailoverRouterStrategy("Stripe"));
        stripe.setTransientFailuresRemaining(2); // 1st and 2nd fail, 3rd (retry #2) succeeds!
        PaymentTransaction retriedTx = processor.processPayment(new PaymentRequest(
                "IDEM-RETRY", "ORD-3", "U1", new BigDecimal("200.00"), "USD",
                PaymentMethod.CARD, Map.of("cardLast4", "1111")));
        check(retriedTx.getStatus() == PaymentStatus.CAPTURED && "Stripe".equals(retriedTx.getGatewayName()),
                "Stripe should succeed on 2nd retry");

        // Failover test: Stripe permanently declines -> fails over to Razorpay
        stripe.setPermanentDecline(true);
        PaymentTransaction failoverTx = processor.processPayment(new PaymentRequest(
                "IDEM-FAILOVER", "ORD-4", "U1", new BigDecimal("200.00"), "USD",
                PaymentMethod.CARD, Map.of("cardLast4", "9999")));
        check(failoverTx.getStatus() == PaymentStatus.CAPTURED && "Razorpay".equals(failoverTx.getGatewayName()),
                "Failover router should fall back to Razorpay when Stripe declines");
        stripe.setPermanentDecline(false);

        // 4. Idempotency conflict check (reusing key with different amount)
        boolean conflictThrown = false;
        try {
            processor.processPayment(new PaymentRequest(
                    "IDEM-1", "ORD-1", "U1", new BigDecimal("999.00"), "USD",
                    PaymentMethod.CARD, Map.of("cardLast4", "4242")));
        } catch (IdempotencyConflictException e) {
            conflictThrown = true;
        }
        check(conflictThrown, "Reusing idempotency key with different payload must throw IdempotencyConflictException");

        // 5. Concurrency idempotency stress test:
        // 16 threads race with the EXACT SAME idempotencyKey; gateway authorize() must run ONCE!
        StripeGateway isolatedStripe = new StripeGateway();
        PaymentProcessor concProcessor = new PaymentProcessor(
                List.of(isolatedStripe), new PrimaryFailoverRouterStrategy("Stripe"), 1);

        int threads = 16;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch gate = new CountDownLatch(1);
        List<Future<PaymentTransaction>> futures = new ArrayList<>();
        PaymentRequest racingReq = new PaymentRequest(
                "IDEM-RACE-KEY", "ORD-RACE", "U99", new BigDecimal("75.00"), "USD",
                PaymentMethod.CARD, Map.of("cardLast4", "5555"));

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                gate.await();
                return concProcessor.processPayment(racingReq);
            }));
        }
        gate.countDown();
        pool.shutdown();
        check(pool.awaitTermination(10, TimeUnit.SECONDS), "Idempotency concurrency pool must terminate");

        String expectedTxId = null;
        for (Future<PaymentTransaction> f : futures) {
            PaymentTransaction res = f.get();
            check(res.getStatus() == PaymentStatus.CAPTURED, "All racing callers must receive CAPTURED tx");
            if (expectedTxId == null) expectedTxId = res.getTransactionId();
            else check(expectedTxId.equals(res.getTransactionId()), "All callers must get identical transactionId");
        }
        check(isolatedStripe.getAuthorizeCallCount() == 1,
                "Gateway authorize() must be invoked EXACTLY ONCE, was " + isolatedStripe.getAuthorizeCallCount());

        System.out.println("PaymentProcessingFramework: ALL TESTS PASSED");
    }
}
