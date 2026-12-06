import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe Splitwise Expense Sharing & Debt Simplification System (LLD 87).
 * Highlights:
 * - Integer-cent monetary representation (zero floating-point drift)
 * - Strategy pattern for Equal (deterministic remainder cents), Exact, and Percentage splits
 * - Deadlock-free canonical userId lock ordering for pairwise balance sheet updates
 * - Greedy Min-Cash-Flow debt simplification using dual max-heaps
 */
public class SplitwiseSystem {

    // ==================== Exceptions ====================

    public static class SplitwiseException extends RuntimeException {
        public SplitwiseException(String message) {
            super(message);
        }
    }

    public static class InvalidSplitException extends SplitwiseException {
        public InvalidSplitException(String message) {
            super(message);
        }
    }

    // ==================== Domain Entities ====================

    public static final class User {
        private final String userId;
        private final String name;
        private final String email;

        public User(String userId, String name, String email) {
            this.userId = Objects.requireNonNull(userId, "userId");
            this.name = Objects.requireNonNull(name, "name");
            this.email = Objects.requireNonNull(email, "email");
        }

        public String getUserId() { return userId; }
        public String getName() { return name; }
        public String getEmail() { return email; }
    }

    public static final class Split {
        private final String userId;
        private final long amountCents;

        public Split(String userId, long amountCents) {
            this.userId = Objects.requireNonNull(userId, "userId");
            if (amountCents < 0) throw new InvalidSplitException("Split amount cannot be negative");
            this.amountCents = amountCents;
        }

        public String getUserId() { return userId; }
        public long getAmountCents() { return amountCents; }
    }

    public static final class SplitInput {
        private final String userId;
        private final BigDecimal value; // exact cents (as integer BigDecimal) or percentage (0..100)

        private SplitInput(String userId, BigDecimal value) {
            this.userId = Objects.requireNonNull(userId, "userId");
            this.value = value;
        }

        public static SplitInput equal(String userId) {
            return new SplitInput(userId, BigDecimal.ZERO);
        }

        public static SplitInput exactCents(String userId, long cents) {
            return new SplitInput(userId, BigDecimal.valueOf(cents));
        }

        public static SplitInput percentage(String userId, BigDecimal percent) {
            return new SplitInput(userId, Objects.requireNonNull(percent, "percent"));
        }

        public String getUserId() { return userId; }
        public BigDecimal getValue() { return value; }
    }

    public static final class Expense {
        private final String expenseId;
        private final String groupId; // nullable for non-group expenses
        private final String description;
        private final String paidByUserId;
        private final long totalCents;
        private final List<Split> splits;
        private final Instant createdAt;

        public Expense(String expenseId, String groupId, String description, String paidByUserId,
                       long totalCents, List<Split> splits, Instant createdAt) {
            this.expenseId = expenseId;
            this.groupId = groupId;
            this.description = description;
            this.paidByUserId = paidByUserId;
            this.totalCents = totalCents;
            this.splits = Collections.unmodifiableList(new ArrayList<>(splits));
            this.createdAt = createdAt;
        }

        public String getExpenseId() { return expenseId; }
        public String getGroupId() { return groupId; }
        public String getDescription() { return description; }
        public String getPaidByUserId() { return paidByUserId; }
        public long getTotalCents() { return totalCents; }
        public List<Split> getSplits() { return splits; }
        public Instant getCreatedAt() { return createdAt; }
    }

    public static final class Group {
        private final String groupId;
        private final String name;
        private final Set<String> memberIds = ConcurrentHashMap.newKeySet();
        private final List<Expense> expenses = Collections.synchronizedList(new ArrayList<>());

        public Group(String groupId, String name, Collection<String> initialMembers) {
            this.groupId = Objects.requireNonNull(groupId, "groupId");
            this.name = Objects.requireNonNull(name, "name");
            if (initialMembers != null) {
                this.memberIds.addAll(initialMembers);
            }
        }

        public void addMember(String userId) { memberIds.add(Objects.requireNonNull(userId)); }
        public boolean hasMember(String userId) { return memberIds.contains(userId); }
        void addExpense(Expense expense) { expenses.add(expense); }

        public String getGroupId() { return groupId; }
        public String getName() { return name; }
        public Set<String> getMemberIds() { return Collections.unmodifiableSet(new HashSet<>(memberIds)); }
        public List<Expense> getExpenses() {
            synchronized (expenses) {
                return Collections.unmodifiableList(new ArrayList<>(expenses));
            }
        }
    }

    public static final class SettlementTransaction {
        private final String fromUserId; // debtor who pays
        private final String toUserId;   // creditor who receives
        private final long amountCents;

        public SettlementTransaction(String fromUserId, String toUserId, long amountCents) {
            this.fromUserId = fromUserId;
            this.toUserId = toUserId;
            this.amountCents = amountCents;
        }

        public String getFromUserId() { return fromUserId; }
        public String getToUserId() { return toUserId; }
        public long getAmountCents() { return amountCents; }

        @Override
        public String toString() {
            return fromUserId + " -> " + toUserId + " : " + amountCents + " cents";
        }
    }

    // ==================== Split Strategies (Strategy Pattern) ====================

    public interface SplitStrategy {
        List<Split> calculateSplits(long totalCents, List<SplitInput> inputs);
    }

    /**
     * Equal split distributing remainder cents deterministically in ascending userId order.
     * Example: 1000 cents across [u3, u1, u2] -> u1=334, u2=333, u3=333.
     */
    public static final class EqualSplitStrategy implements SplitStrategy {
        @Override
        public List<Split> calculateSplits(long totalCents, List<SplitInput> inputs) {
            validateInputsCommon(totalCents, inputs);
            List<SplitInput> sorted = new ArrayList<>(inputs);
            sorted.sort(Comparator.comparing(SplitInput::getUserId));

            int n = sorted.size();
            long base = totalCents / n;
            long rem = totalCents % n;

            List<Split> splits = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                long share = base + (i < rem ? 1L : 0L);
                splits.add(new Split(sorted.get(i).getUserId(), share));
            }
            return splits;
        }
    }

    public static final class ExactSplitStrategy implements SplitStrategy {
        @Override
        public List<Split> calculateSplits(long totalCents, List<SplitInput> inputs) {
            validateInputsCommon(totalCents, inputs);
            long sum = 0;
            List<Split> splits = new ArrayList<>(inputs.size());
            for (SplitInput in : inputs) {
                long amt = in.getValue().longValueExact();
                if (amt < 0) {
                    throw new InvalidSplitException("Exact split cannot be negative for " + in.getUserId());
                }
                sum = Math.addExact(sum, amt);
                splits.add(new Split(in.getUserId(), amt));
            }
            if (sum != totalCents) {
                throw new InvalidSplitException("Exact splits sum (" + sum + ") != total (" + totalCents + ")");
            }
            return splits;
        }
    }

    /**
     * Percentage split using Largest Remainder (Hamilton) method so sum == totalCents exactly,
     * with deterministic tie-breaking by ascending userId.
     */
    public static final class PercentageSplitStrategy implements SplitStrategy {
        private static final BigDecimal HUNDRED = new BigDecimal("100");

        @Override
        public List<Split> calculateSplits(long totalCents, List<SplitInput> inputs) {
            validateInputsCommon(totalCents, inputs);
            BigDecimal pctSum = BigDecimal.ZERO;
            for (SplitInput in : inputs) {
                if (in.getValue().compareTo(BigDecimal.ZERO) < 0) {
                    throw new InvalidSplitException("Percentage cannot be negative for " + in.getUserId());
                }
                pctSum = pctSum.add(in.getValue());
            }
            if (pctSum.compareTo(HUNDRED) != 0) {
                throw new InvalidSplitException("Percentages must sum to 100, got " + pctSum);
            }

            record Alloc(String userId, long floorCents, BigDecimal remainder) {}
            List<Alloc> allocs = new ArrayList<>(inputs.size());
            long allocated = 0;
            BigDecimal totalBD = BigDecimal.valueOf(totalCents);

            for (SplitInput in : inputs) {
                BigDecimal exact = totalBD.multiply(in.getValue()).divide(HUNDRED, 10, RoundingMode.DOWN);
                long floor = exact.longValue();
                BigDecimal rem = exact.subtract(BigDecimal.valueOf(floor));
                allocated += floor;
                allocs.add(new Alloc(in.getUserId(), floor, rem));
            }

            long leftover = totalCents - allocated;
            allocs.sort(Comparator.comparing(Alloc::remainder).reversed()
                    .thenComparing(Alloc::userId));

            Map<String, Long> finalAmounts = new LinkedHashMap<>();
            for (int i = 0; i < allocs.size(); i++) {
                Alloc a = allocs.get(i);
                long amt = a.floorCents() + (i < leftover ? 1L : 0L);
                finalAmounts.put(a.userId(), amt);
            }

            List<Split> result = new ArrayList<>(inputs.size());
            for (SplitInput in : inputs) {
                result.add(new Split(in.getUserId(), finalAmounts.get(in.getUserId())));
            }
            return result;
        }
    }

    private static void validateInputsCommon(long totalCents, List<SplitInput> inputs) {
        if (totalCents <= 0) {
            throw new InvalidSplitException("Total expense amount must be positive");
        }
        if (inputs == null || inputs.isEmpty()) {
            throw new InvalidSplitException("Participants cannot be empty");
        }
        Set<String> seen = new HashSet<>();
        for (SplitInput in : inputs) {
            if (!seen.add(in.getUserId())) {
                throw new InvalidSplitException("Duplicate participant: " + in.getUserId());
            }
        }
    }

    // ==================== Thread-Safe Pairwise Balance Sheet ====================

    /**
     * Stores canonical pairwise balances: for pair (minId, maxId),
     * positive value means maxId owes minId; negative means minId owes maxId.
     * Each user has a ReentrantLock; multi-user updates acquire locks in ascending userId order.
     */
    public static final class BalanceSheet {
        private final ConcurrentHashMap<String, ReentrantLock> userLocks = new ConcurrentHashMap<>();
        // Outer key = minUserId, Inner key = maxUserId, Value = amount maxUserId owes minUserId
        private final ConcurrentHashMap<String, ConcurrentHashMap<String, Long>> ledger = new ConcurrentHashMap<>();

        void ensureUser(String userId) {
            userLocks.computeIfAbsent(userId, k -> new ReentrantLock());
            ledger.computeIfAbsent(userId, k -> new ConcurrentHashMap<>());
        }

        /**
         * Records that debtor owes creditor `deltaCents` (can be negative to reduce debt).
         * Deadlock-free via canonical userId ordering.
         */
        public void addDebt(String debtorId, String creditorId, long deltaCents) {
            if (debtorId.equals(creditorId) || deltaCents == 0) return;
            ensureUser(debtorId);
            ensureUser(creditorId);

            String first = debtorId.compareTo(creditorId) < 0 ? debtorId : creditorId;
            String second = first.equals(debtorId) ? creditorId : debtorId;

            ReentrantLock l1 = userLocks.get(first);
            ReentrantLock l2 = userLocks.get(second);
            l1.lock();
            l2.lock();
            try {
                ConcurrentHashMap<String, Long> inner = ledger.get(first);
                // If second == debtor, max owes min => positive delta; else min owes max => negative delta
                long signed = second.equals(debtorId) ? deltaCents : -deltaCents;
                inner.merge(second, signed, (oldVal, d) -> {
                    long next = oldVal + d;
                    return next == 0L ? null : next;
                });
            } finally {
                l2.unlock();
                l1.unlock();
            }
        }

        /**
         * Batch-updates debts from a single expense atomically with respect to all involved users
         * by acquiring all participant + payer locks in canonical ascending userId order.
         */
        public void recordExpense(String paidByUserId, List<Split> splits) {
            Set<String> allUsers = new HashSet<>();
            allUsers.add(paidByUserId);
            for (Split s : splits) allUsers.add(s.getUserId());

            List<String> sortedUsers = new ArrayList<>(allUsers);
            Collections.sort(sortedUsers);
            for (String u : sortedUsers) ensureUser(u);

            List<ReentrantLock> locks = new ArrayList<>(sortedUsers.size());
            for (String u : sortedUsers) {
                ReentrantLock l = userLocks.get(u);
                l.lock();
                locks.add(l);
            }
            try {
                for (Split s : splits) {
                    String debtor = s.getUserId();
                    if (debtor.equals(paidByUserId) || s.getAmountCents() == 0) continue;
                    String first = debtor.compareTo(paidByUserId) < 0 ? debtor : paidByUserId;
                    String second = first.equals(debtor) ? paidByUserId : debtor;
                    long signed = second.equals(debtor) ? s.getAmountCents() : -s.getAmountCents();
                    ledger.get(first).merge(second, signed, (oldVal, d) -> {
                        long next = oldVal + d;
                        return next == 0L ? null : next;
                    });
                }
            } finally {
                for (int i = locks.size() - 1; i >= 0; i--) {
                    locks.get(i).unlock();
                }
            }
        }

        /**
         * Returns a consistent snapshot of pairwise balances for a specific user:
         * positive = otherUser owes userId; negative = userId owes otherUser.
         */
        public Map<String, Long> getBalancesForUser(String userId) {
            Map<String, Long> snap = getAllNetPairwiseSnapshot();
            Map<String, Long> result = new LinkedHashMap<>();
            // Recompute from consistent global snapshot
            List<String> sortedUsers = new ArrayList<>(userLocks.keySet());
            Collections.sort(sortedUsers);
            acquireAll(sortedUsers);
            try {
                for (String other : sortedUsers) {
                    if (other.equals(userId)) continue;
                    String first = userId.compareTo(other) < 0 ? userId : other;
                    String second = first.equals(userId) ? other : userId;
                    Long val = ledger.getOrDefault(first, new ConcurrentHashMap<>()).get(second);
                    if (val != null && val != 0L) {
                        // If first == userId, val > 0 means other owes userId
                        long relativeToUser = first.equals(userId) ? val : -val;
                        result.put(other, relativeToUser);
                    }
                }
                return result;
            } finally {
                releaseAllReverse(sortedUsers);
            }
        }

        /**
         * Computes net balance per user across the entire ledger:
         * positive = net creditor (is owed money), negative = net debtor (owes money).
         */
        public Map<String, Long> getAllNetPairwiseSnapshot() {
            List<String> sortedUsers = new ArrayList<>(userLocks.keySet());
            Collections.sort(sortedUsers);
            acquireAll(sortedUsers);
            try {
                Map<String, Long> net = new LinkedHashMap<>();
                for (String u : sortedUsers) net.put(u, 0L);

                for (String minU : sortedUsers) {
                    Map<String, Long> inner = ledger.get(minU);
                    if (inner == null) continue;
                    for (Map.Entry<String, Long> e : inner.entrySet()) {
                        String maxU = e.getKey();
                        long amt = e.getValue(); // maxU owes minU `amt`
                        net.merge(minU, amt, Long::sum);
                        net.merge(maxU, -amt, Long::sum);
                    }
                }
                return net;
            } finally {
                releaseAllReverse(sortedUsers);
            }
        }

        private void acquireAll(List<String> sortedUsers) {
            for (String u : sortedUsers) {
                userLocks.get(u).lock();
            }
        }

        private void releaseAllReverse(List<String> sortedUsers) {
            for (int i = sortedUsers.size() - 1; i >= 0; i--) {
                userLocks.get(sortedUsers.get(i)).unlock();
            }
        }
    }

    // ==================== Debt Simplifier (Greedy Min-Cash-Flow) ====================

    public static final class DebtSimplifier {
        private record Node(String userId, long amount) {}

        /**
         * Simplifies debts given net balances per user (positive = creditor, negative = debtor).
         * Uses dual max-heaps to greedily match largest creditor with largest debtor.
         * Complexity: O(N log N) for N active users, producing at most N - 1 transactions.
         */
        public List<SettlementTransaction> simplify(Map<String, Long> netBalances) {
            long sum = 0;
            PriorityQueue<Node> creditors = new PriorityQueue<>(
                    Comparator.comparingLong(Node::amount).reversed().thenComparing(Node::userId));
            PriorityQueue<Node> debtors = new PriorityQueue<>(
                    Comparator.comparingLong(Node::amount).reversed().thenComparing(Node::userId));

            for (Map.Entry<String, Long> e : netBalances.entrySet()) {
                long bal = e.getValue();
                sum += bal;
                if (bal > 0) creditors.offer(new Node(e.getKey(), bal));
                else if (bal < 0) debtors.offer(new Node(e.getKey(), -bal));
            }
            if (sum != 0) {
                throw new IllegalStateException("Net balances do not sum to zero: " + sum);
            }

            List<SettlementTransaction> plan = new ArrayList<>();
            while (!creditors.isEmpty() && !debtors.isEmpty()) {
                Node cred = creditors.poll();
                Node debt = debtors.poll();
                long transfer = Math.min(cred.amount(), debt.amount());
                plan.add(new SettlementTransaction(debt.userId(), cred.userId(), transfer));

                if (cred.amount() > transfer) {
                    creditors.offer(new Node(cred.userId(), cred.amount() - transfer));
                }
                if (debt.amount() > transfer) {
                    debtors.offer(new Node(debt.userId(), debt.amount() - transfer));
                }
            }
            return plan;
        }
    }

    // ==================== Splitwise Facade Service ====================

    public static final class SplitwiseService {
        private final Map<String, User> users = new ConcurrentHashMap<>();
        private final Map<String, Group> groups = new ConcurrentHashMap<>();
        private final Map<String, Expense> expenses = new ConcurrentHashMap<>();
        private final BalanceSheet globalBalanceSheet = new BalanceSheet();
        private final DebtSimplifier debtSimplifier = new DebtSimplifier();

        public void registerUser(User user) {
            users.put(user.getUserId(), Objects.requireNonNull(user));
            globalBalanceSheet.ensureUser(user.getUserId());
        }

        public Group createGroup(String groupId, String name, Collection<String> memberIds) {
            for (String uid : memberIds) validateUserExists(uid);
            Group group = new Group(groupId, name, memberIds);
            groups.put(groupId, group);
            return group;
        }

        public Expense addExpense(String groupId, String description, String paidByUserId,
                                  long totalCents, List<SplitInput> inputs, SplitStrategy strategy) {
            validateUserExists(paidByUserId);
            Objects.requireNonNull(strategy, "strategy");
            Group group = null;
            if (groupId != null) {
                group = groups.get(groupId);
                if (group == null) throw new SplitwiseException("Group not found: " + groupId);
                if (!group.hasMember(paidByUserId)) {
                    throw new SplitwiseException("Payer " + paidByUserId + " is not a member of group " + groupId);
                }
            }
            for (SplitInput in : inputs) {
                validateUserExists(in.getUserId());
                if (group != null && !group.hasMember(in.getUserId())) {
                    throw new SplitwiseException("Participant " + in.getUserId() + " not in group " + groupId);
                }
            }

            List<Split> splits = strategy.calculateSplits(totalCents, inputs);
            // Defensive invariant verification regardless of custom strategy implementation
            long checkSum = 0;
            for (Split s : splits) checkSum += s.getAmountCents();
            if (checkSum != totalCents) {
                throw new InvalidSplitException("Strategy violated sum == total invariant");
            }

            String expenseId = "EXP-" + UUID.randomUUID().toString().substring(0, 8);
            Expense expense = new Expense(expenseId, groupId, description, paidByUserId,
                    totalCents, splits, Instant.now());
            expenses.put(expenseId, expense);
            if (group != null) group.addExpense(expense);

            globalBalanceSheet.recordExpense(paidByUserId, splits);
            return expense;
        }

        public void settleUp(String payerUserId, String receiverUserId, long amountCents) {
            validateUserExists(payerUserId);
            validateUserExists(receiverUserId);
            if (payerUserId.equals(receiverUserId)) {
                throw new SplitwiseException("Cannot settle with self");
            }
            if (amountCents <= 0) {
                throw new SplitwiseException("Settlement amount must be positive");
            }
            // Payer pays receiver -> reduces payer's debt to receiver (adds reverse debt)
            globalBalanceSheet.addDebt(receiverUserId, payerUserId, amountCents);
        }

        public Map<String, Long> getUserBalances(String userId) {
            validateUserExists(userId);
            return globalBalanceSheet.getBalancesForUser(userId);
        }

        public Map<String, Long> getNetBalances() {
            return globalBalanceSheet.getAllNetPairwiseSnapshot();
        }

        public List<SettlementTransaction> simplifyDebts() {
            return debtSimplifier.simplify(globalBalanceSheet.getAllNetPairwiseSnapshot());
        }

        public List<SettlementTransaction> simplifyGroupDebts(String groupId) {
            Group group = groups.get(groupId);
            if (group == null) throw new SplitwiseException("Group not found: " + groupId);
            Map<String, Long> groupNet = new HashMap<>();
            for (String m : group.getMemberIds()) groupNet.put(m, 0L);
            for (Expense e : group.getExpenses()) {
                groupNet.merge(e.getPaidByUserId(), e.getTotalCents(), Long::sum);
                for (Split s : e.getSplits()) {
                    groupNet.merge(s.getUserId(), -s.getAmountCents(), Long::sum);
                }
            }
            return debtSimplifier.simplify(groupNet);
        }

        private void validateUserExists(String userId) {
            if (!users.containsKey(userId)) {
                throw new SplitwiseException("User not found: " + userId);
            }
        }
    }

    // ==================== Self-Test Suite ====================

    private static void check(boolean cond, String msg) {
        if (!cond) throw new AssertionError("CHECK FAILED: " + msg);
    }

    public static void main(String[] args) throws Exception {
        SplitwiseService sw = new SplitwiseService();
        sw.registerUser(new User("u1", "Alice", "a@example.com"));
        sw.registerUser(new User("u2", "Bob", "b@example.com"));
        sw.registerUser(new User("u3", "Charlie", "c@example.com"));
        sw.registerUser(new User("u4", "Diana", "d@example.com"));

        sw.createGroup("g1", "Trip", List.of("u1", "u2", "u3", "u4"));

        // 1. Equal split with remainder cents: 1000 cents / 3 -> u1=334, u2=333, u3=333
        Expense e1 = sw.addExpense("g1", "Dinner", "u1", 1000L,
                List.of(SplitInput.equal("u3"), SplitInput.equal("u1"), SplitInput.equal("u2")),
                new EqualSplitStrategy());
        check(e1.getSplits().get(0).getUserId().equals("u1") && e1.getSplits().get(0).getAmountCents() == 334L,
                "u1 should deterministically get remainder cent");
        check(e1.getSplits().get(1).getAmountCents() == 333L && e1.getSplits().get(2).getAmountCents() == 333L,
                "u2 and u3 get 333 cents");

        // Check balances: u2 owes u1 333, u3 owes u1 333
        Map<String, Long> u1Bal = sw.getUserBalances("u1");
        check(u1Bal.get("u2") == 333L && u1Bal.get("u3") == 333L, "u1 owed 333 each by u2 and u3");

        // 2. Exact split & validation failure
        sw.addExpense("g1", "Snacks", "u2", 500L,
                List.of(SplitInput.exactCents("u1", 200L), SplitInput.exactCents("u3", 300L)),
                new ExactSplitStrategy());
        // Now u2 owes u1 333 - 200 = 133; u3 owes u1 333 and u2 300.
        check(sw.getUserBalances("u1").get("u2") == 133L, "Pairwise netting between u1 and u2");

        boolean exactMismatch = false;
        try {
            sw.addExpense("g1", "Bad", "u1", 500L,
                    List.of(SplitInput.exactCents("u1", 100L), SplitInput.exactCents("u2", 200L)),
                    new ExactSplitStrategy());
        } catch (InvalidSplitException ex) {
            exactMismatch = true;
        }
        check(exactMismatch, "Exact split sum mismatch must throw InvalidSplitException");

        // 3. Percentage split with Largest Remainder
        sw.addExpense("g1", "Cab", "u3", 1000L,
                List.of(SplitInput.percentage("u1", new BigDecimal("33.33")),
                        SplitInput.percentage("u2", new BigDecimal("33.33")),
                        SplitInput.percentage("u4", new BigDecimal("33.34"))),
                new PercentageSplitStrategy());
        Map<String, Long> net = sw.getNetBalances();
        long globalSum = net.values().stream().mapToLong(Long::longValue).sum();
        check(globalSum == 0L, "Global net balances must always sum to 0");

        // 4. Debt simplification verification
        List<SettlementTransaction> plan = sw.simplifyDebts();
        check(plan.size() <= 3, "At most N-1 transactions for 4 users");
        Map<String, Long> simulated = new HashMap<>(net);
        for (SettlementTransaction tx : plan) {
            simulated.merge(tx.getFromUserId(), tx.getAmountCents(), Long::sum);
            simulated.merge(tx.getToUserId(), -tx.getAmountCents(), Long::sum);
        }
        for (Map.Entry<String, Long> e : simulated.entrySet()) {
            check(e.getValue() == 0L, "After applying simplified settlements, net balance of " + e.getKey() + " must be 0");
        }

        // 5. Settle-up workflow
        for (SettlementTransaction tx : plan) {
            sw.settleUp(tx.getFromUserId(), tx.getToUserId(), tx.getAmountCents());
        }
        for (long bal : sw.getNetBalances().values()) {
            check(bal == 0L, "All net balances must be 0 after full settle-up");
        }

        // 6. Concurrency stress test: 16 threads concurrently adding expenses & settling in opposing directions
        SplitwiseService concSw = new SplitwiseService();
        List<String> uids = List.of("A", "B", "C", "D", "E");
        for (String u : uids) concSw.registerUser(new User(u, u, u + "@x.com"));
        concSw.createGroup("cg", "ConcurrentGroup", uids);

        int threads = 16;
        int opsPerThread = 100;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch gate = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        SplitStrategy equal = new EqualSplitStrategy();

        for (int t = 0; t < threads; t++) {
            final int tid = t;
            futures.add(pool.submit(() -> {
                gate.await();
                for (int i = 0; i < opsPerThread; i++) {
                    String payer = uids.get((tid + i) % uids.size());
                    String other = uids.get((tid + i + 1) % uids.size());
                    // Reverse participant order on odd threads to stress lock ordering
                    List<SplitInput> ins = (tid % 2 == 0)
                            ? List.of(SplitInput.equal(payer), SplitInput.equal(other))
                            : List.of(SplitInput.equal(other), SplitInput.equal(payer));
                    concSw.addExpense("cg", "op", payer, 100L, ins, equal);
                    if (i % 10 == 0) {
                        concSw.settleUp(other, payer, 50L);
                    }
                }
                return null;
            }));
        }
        gate.countDown();
        pool.shutdown();
        check(pool.awaitTermination(15, TimeUnit.SECONDS), "Splitwise concurrency pool must terminate without deadlock");
        for (Future<?> f : futures) f.get();

        Map<String, Long> concNet = concSw.getNetBalances();
        long concSum = concNet.values().stream().mapToLong(Long::longValue).sum();
        check(concSum == 0L, "Concurrent net balances must sum to 0, got " + concSum);

        // Verify simplified plan zeroes all concurrent net balances
        List<SettlementTransaction> concPlan = concSw.simplifyDebts();
        Map<String, Long> checkMap = new HashMap<>(concNet);
        for (SettlementTransaction tx : concPlan) {
            checkMap.merge(tx.getFromUserId(), tx.getAmountCents(), Long::sum);
            checkMap.merge(tx.getToUserId(), -tx.getAmountCents(), Long::sum);
        }
        for (long v : checkMap.values()) {
            check(v == 0L, "Simplified plan must zero all balances after concurrent stress");
        }

        System.out.println("SplitwiseSystem: ALL TESTS PASSED");
    }
}
