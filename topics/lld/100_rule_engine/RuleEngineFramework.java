import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Thread-safe Rule Engine Framework (LLD 100):
 * - Specification Pattern: Composable Specification<F> with and(), or(), not()
 * - Strategy Pattern: RuleAction<F, R> + ConflictResolutionPolicy (ALL_MATCHING, FIRST_MATCH, CHAIN_WITH_HALT)
 * - Priority-ordered Rule Registry with deterministic tie-breaking
 * - Hot-reloadable via ReentrantReadWriteLock using immutable snapshot reads during evaluation
 */
public class RuleEngineFramework {

    // ========================== Specification Pattern ==========================

    @FunctionalInterface
    public interface Specification<F> {
        boolean isSatisfiedBy(F facts);

        default Specification<F> and(Specification<F> other) {
            Objects.requireNonNull(other, "other");
            return facts -> this.isSatisfiedBy(facts) && other.isSatisfiedBy(facts);
        }

        default Specification<F> or(Specification<F> other) {
            Objects.requireNonNull(other, "other");
            return facts -> this.isSatisfiedBy(facts) || other.isSatisfiedBy(facts);
        }

        default Specification<F> not() {
            return facts -> !this.isSatisfiedBy(facts);
        }
    }

    // ========================== Action & Evaluation Context ==========================

    public static final class EvaluationContext<R> {
        private final List<String> firedRuleIds = new ArrayList<>();
        private final List<R> outputs = new ArrayList<>();
        private boolean halted = false;

        public void emit(R output) {
            outputs.add(output);
        }

        public void halt() {
            this.halted = true;
        }

        public boolean isHalted() {
            return halted;
        }

        void recordRuleFired(String ruleId) {
            firedRuleIds.add(ruleId);
        }

        public EvaluationResult<R> toResult() {
            return new EvaluationResult<>(
                    Collections.unmodifiableList(new ArrayList<>(firedRuleIds)),
                    Collections.unmodifiableList(new ArrayList<>(outputs)),
                    halted);
        }
    }

    public static final class EvaluationResult<R> {
        private final List<String> firedRuleIds;
        private final List<R> outputs;
        private final boolean halted;

        public EvaluationResult(List<String> firedRuleIds, List<R> outputs, boolean halted) {
            this.firedRuleIds = firedRuleIds;
            this.outputs = outputs;
            this.halted = halted;
        }

        public List<String> getFiredRuleIds() { return firedRuleIds; }
        public List<R> getOutputs() { return outputs; }
        public boolean isHalted() { return halted; }
    }

    @FunctionalInterface
    public interface RuleAction<F, R> {
        void execute(F facts, EvaluationContext<R> context);
    }

    public enum ConflictResolutionPolicy {
        ALL_MATCHING,
        FIRST_MATCH,
        CHAIN_WITH_HALT
    }

    // ========================== Rule Definition ==========================

    public static final class Rule<F, R> {
        private final String ruleId;
        private final String description;
        private final int priority;
        private final Specification<F> condition;
        private final RuleAction<F, R> action;
        private volatile boolean enabled = true;
        private long sequenceOrder;

        public Rule(
                String ruleId,
                String description,
                int priority,
                Specification<F> condition,
                RuleAction<F, R> action) {
            this.ruleId = Objects.requireNonNull(ruleId, "ruleId");
            this.description = Objects.requireNonNull(description, "description");
            this.priority = priority;
            this.condition = Objects.requireNonNull(condition, "condition");
            this.action = Objects.requireNonNull(action, "action");
        }

        public String getRuleId() { return ruleId; }
        public String getDescription() { return description; }
        public int getPriority() { return priority; }
        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        long getSequenceOrder() { return sequenceOrder; }
        void setSequenceOrder(long seq) { this.sequenceOrder = seq; }

        public boolean matches(F facts) {
            return enabled && condition.isSatisfiedBy(facts);
        }

        public void fire(F facts, EvaluationContext<R> ctx) {
            action.execute(facts, ctx);
        }
    }

    // ========================== Rule Engine ==========================

    public static final class RuleEngine<F, R> {
        private static final Comparator<Rule<?, ?>> PRIORITY_ORDER =
                Comparator.<Rule<?, ?>>comparingInt(Rule::getPriority).reversed()
                        .thenComparingLong(Rule::getSequenceOrder);

        private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
        private final List<Rule<F, R>> rules = new ArrayList<>();
        private volatile List<Rule<F, R>> snapshot = List.of();
        private final ConflictResolutionPolicy policy;
        private final AtomicLong seqGen = new AtomicLong(1);

        public RuleEngine(ConflictResolutionPolicy policy) {
            this.policy = Objects.requireNonNull(policy, "policy");
        }

        public void registerRule(Rule<F, R> rule) {
            Objects.requireNonNull(rule, "rule");
            rwLock.writeLock().lock();
            try {
                // Replace if ruleId already exists
                rules.removeIf(r -> r.getRuleId().equals(rule.getRuleId()));
                rule.setSequenceOrder(seqGen.getAndIncrement());
                rules.add(rule);
                rules.sort(PRIORITY_ORDER);
                snapshot = List.copyOf(rules);
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public boolean unregisterRule(String ruleId) {
            rwLock.writeLock().lock();
            try {
                boolean removed = rules.removeIf(r -> r.getRuleId().equals(ruleId));
                if (removed) {
                    snapshot = List.copyOf(rules);
                }
                return removed;
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public boolean setRuleEnabled(String ruleId, boolean enabled) {
            rwLock.writeLock().lock();
            try {
                for (Rule<F, R> rule : rules) {
                    if (rule.getRuleId().equals(ruleId)) {
                        rule.setEnabled(enabled);
                        return true;
                    }
                }
                return false;
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public EvaluationResult<R> evaluate(F facts) {
            Objects.requireNonNull(facts, "facts");
            List<Rule<F, R>> currentRules;
            rwLock.readLock().lock();
            try {
                currentRules = snapshot;
            } finally {
                rwLock.readLock().unlock();
            }

            EvaluationContext<R> ctx = new EvaluationContext<>();
            for (Rule<F, R> rule : currentRules) {
                if (rule.matches(facts)) {
                    ctx.recordRuleFired(rule.getRuleId());
                    rule.fire(facts, ctx);
                    if (policy == ConflictResolutionPolicy.FIRST_MATCH) {
                        break;
                    }
                    if (policy == ConflictResolutionPolicy.CHAIN_WITH_HALT && ctx.isHalted()) {
                        break;
                    }
                }
            }
            return ctx.toResult();
        }
    }

    // ========================== Example Domain: Loan & Fraud Screening ==========================

    public static final class LoanApplication {
        final String applicantId;
        final int creditScore;
        final double annualIncome;
        final double requestedAmount;
        final String country;
        final boolean existingDefault;

        public LoanApplication(
                String applicantId,
                int creditScore,
                double annualIncome,
                double requestedAmount,
                String country,
                boolean existingDefault) {
            this.applicantId = applicantId;
            this.creditScore = creditScore;
            this.annualIncome = annualIncome;
            this.requestedAmount = requestedAmount;
            this.country = country;
            this.existingDefault = existingDefault;
        }
    }

    // ========================== Self-Test Suite ==========================

    private static void check(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError("FAILED: " + msg);
        }
    }

    public static void main(String[] args) throws Exception {
        // Reusable composable Specifications
        Specification<LoanApplication> hasDefault = a -> a.existingDefault;
        Specification<LoanApplication> highCredit = a -> a.creditScore >= 750;
        Specification<LoanApplication> fairCredit = a -> a.creditScore >= 650 && a.creditScore < 750;
        Specification<LoanApplication> supportedCountry = a -> Set.of("US", "CA", "UK").contains(a.country);
        Specification<LoanApplication> affordableDebt = a -> a.requestedAmount <= a.annualIncome * 0.5;

        // 1. CHAIN_WITH_HALT conflict resolution + priority order
        RuleEngine<LoanApplication, String> engine = new RuleEngine<>(ConflictResolutionPolicy.CHAIN_WITH_HALT);

        engine.registerRule(new Rule<>(
                "R-HARD-REJECT-DEFAULT",
                "Reject any applicant with existing default",
                100,
                hasDefault.or(supportedCountry.not()),
                (facts, ctx) -> {
                    ctx.emit("REJECTED: Hard eligibility failure");
                    ctx.halt();
                }));

        engine.registerRule(new Rule<>(
                "R-PRIME-APPROVE",
                "Auto-approve high credit + affordable loan",
                80,
                highCredit.and(affordableDebt).and(hasDefault.not()),
                (facts, ctx) -> {
                    ctx.emit("APPROVED: Prime tier 5.5% APR");
                    ctx.halt();
                }));

        engine.registerRule(new Rule<>(
                "R-MANUAL-REVIEW",
                "Fair credit goes to underwriter review",
                50,
                fairCredit.and(affordableDebt),
                (facts, ctx) -> ctx.emit("REVIEW: Manual underwriting")));

        engine.registerRule(new Rule<>(
                "R-AUDIT-LOG",
                "Low-priority audit tag if not halted",
                10,
                facts -> true,
                (facts, ctx) -> ctx.emit("LOGGED")));

        // Hard reject halts chain before lower-priority rules run
        EvaluationResult<String> defaulted = engine.evaluate(
                new LoanApplication("u1", 800, 200_000, 20_000, "US", true));
        check(defaulted.isHalted(), "Defaulted applicant must halt chain");
        check(defaulted.getFiredRuleIds().equals(List.of("R-HARD-REJECT-DEFAULT")),
                "Only R-HARD-REJECT-DEFAULT should fire");
        check(defaulted.getOutputs().equals(List.of("REJECTED: Hard eligibility failure")),
                "Output should indicate hard rejection");

        // Prime approve fires and halts
        EvaluationResult<String> prime = engine.evaluate(
                new LoanApplication("u2", 780, 120_000, 50_000, "US", false));
        check(prime.getFiredRuleIds().equals(List.of("R-PRIME-APPROVE")),
                "Prime rule should match and halt");

        // Non-halting review fires both R-MANUAL-REVIEW and R-AUDIT-LOG in priority order
        EvaluationResult<String> review = engine.evaluate(
                new LoanApplication("u3", 680, 100_000, 30_000, "CA", false));
        check(review.getFiredRuleIds().equals(List.of("R-MANUAL-REVIEW", "R-AUDIT-LOG")),
                "Non-halting rules should fire in priority order");

        // 2. FIRST_MATCH policy test
        RuleEngine<LoanApplication, String> firstMatch = new RuleEngine<>(ConflictResolutionPolicy.FIRST_MATCH);
        firstMatch.registerRule(new Rule<>("LOW", "Low", 10, a -> true, (f, c) -> c.emit("LOW")));
        firstMatch.registerRule(new Rule<>("HIGH", "High", 90, a -> a.creditScore > 700, (f, c) -> c.emit("HIGH")));
        EvaluationResult<String> fmRes = firstMatch.evaluate(
                new LoanApplication("u4", 720, 90_000, 10_000, "US", false));
        check(fmRes.getOutputs().equals(List.of("HIGH")), "FIRST_MATCH must stop after highest-priority match");

        // 3. Runtime disable & unregister hot-reload
        check(engine.setRuleEnabled("R-AUDIT-LOG", false), "Disable should find rule");
        EvaluationResult<String> withoutAudit = engine.evaluate(
                new LoanApplication("u5", 680, 100_000, 30_000, "CA", false));
        check(withoutAudit.getFiredRuleIds().equals(List.of("R-MANUAL-REVIEW")),
                "Disabled rule must not fire");
        check(engine.unregisterRule("R-AUDIT-LOG"), "Unregister should return true");

        // 4. Concurrent evaluation + hot-reload stress test
        int evaluators = 6;
        int evalsPerThread = 200;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(evaluators + 1);
        AtomicInteger errors = new AtomicInteger(0);
        ExecutorService pool = Executors.newFixedThreadPool(evaluators + 1);

        for (int t = 0; t < evaluators; t++) {
            pool.submit(() -> {
                try {
                    start.await();
                    LoanApplication app = new LoanApplication("conc", 760, 100_000, 20_000, "US", false);
                    for (int i = 0; i < evalsPerThread; i++) {
                        EvaluationResult<String> r = engine.evaluate(app);
                        if (!r.getOutputs().contains("APPROVED: Prime tier 5.5% APR")) {
                            errors.incrementAndGet();
                        }
                    }
                } catch (Throwable ex) {
                    errors.incrementAndGet();
                } finally {
                    done.countDown();
                }
            });
        }

        // Dynamic rule registration/removal while evaluators run
        pool.submit(() -> {
            try {
                start.await();
                for (int i = 0; i < 50; i++) {
                    engine.registerRule(new Rule<>("TEMP-" + i, "Temp", 1, a -> true, (f, c) -> c.emit("T")));
                    engine.unregisterRule("TEMP-" + i);
                }
            } catch (Throwable ex) {
                errors.incrementAndGet();
            } finally {
                done.countDown();
            }
        });

        start.countDown();
        check(done.await(5, TimeUnit.SECONDS), "Concurrent rule evaluation & hot reload should finish");
        pool.shutdown();
        check(errors.get() == 0, "Zero errors expected under concurrent evaluate + hot reload");

        System.out.println("ALL RuleEngineFramework TESTS PASSED!");
    }
}
