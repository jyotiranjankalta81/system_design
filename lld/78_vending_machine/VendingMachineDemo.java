import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

public class VendingMachineDemo {

    // ========================== ENUMS & EXCEPTIONS ==========================

    /** All values stored in cents to avoid floating-point rounding bugs. */
    public enum Denomination {
        NICKEL(5),
        DIME(10),
        TWENTY_CENTS(20),
        QUARTER(25),
        ONE_DOLLAR(100),
        FIVE_DOLLAR(500);

        private final int cents;

        Denomination(int cents) {
            this.cents = cents;
        }

        public int getCents() {
            return cents;
        }
    }

    public enum StateName {
        IDLE,
        HAS_MONEY,
        DISPENSING,
        OUT_OF_STOCK
    }

    public static class InvalidStateException extends RuntimeException {
        public InvalidStateException(String message) {
            super(message);
        }
    }

    public static class InsufficientFundsException extends RuntimeException {
        public InsufficientFundsException(String message) {
            super(message);
        }
    }

    public static class InsufficientChangeException extends RuntimeException {
        public InsufficientChangeException(String message) {
            super(message);
        }
    }

    public static class ItemOutOfStockException extends RuntimeException {
        public ItemOutOfStockException(String message) {
            super(message);
        }
    }

    public static class InvalidSlotException extends RuntimeException {
        public InvalidSlotException(String message) {
            super(message);
        }
    }

    // ========================== DOMAIN ENTITIES ==========================

    public static final class Item {
        private final String name;
        private final int priceCents;

        public Item(String name, int priceCents) {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("Item name required");
            }
            if (priceCents <= 0) {
                throw new IllegalArgumentException("Item price must be positive");
            }
            this.name = name;
            this.priceCents = priceCents;
        }

        public String getName() {
            return name;
        }

        public int getPriceCents() {
            return priceCents;
        }
    }

    public static final class ItemShelf {
        private final String code;
        private Item item;
        private int quantity;

        public ItemShelf(String code, Item item, int quantity) {
            if (code == null || code.isBlank() || quantity < 0) {
                throw new IllegalArgumentException("Invalid shelf parameters");
            }
            this.code = code;
            this.item = Objects.requireNonNull(item);
            this.quantity = quantity;
        }

        public String getCode() {
            return code;
        }

        public Item getItem() {
            return item;
        }

        public int getQuantity() {
            return quantity;
        }

        public void restock(Item newItem, int addedQty) {
            if (addedQty <= 0) {
                throw new IllegalArgumentException("Added quantity must be positive");
            }
            this.item = Objects.requireNonNull(newItem);
            this.quantity += addedQty;
        }

        public void decrementOne() {
            if (quantity <= 0) {
                throw new ItemOutOfStockException("Shelf " + code + " is empty");
            }
            quantity--;
        }
    }

    public static final class Inventory {
        private final Map<String, ItemShelf> shelves = new HashMap<>();

        public void addShelf(String code, Item item, int quantity) {
            shelves.put(code, new ItemShelf(code, item, quantity));
        }

        public ItemShelf getShelf(String code) {
            ItemShelf shelf = shelves.get(code);
            if (shelf == null) {
                throw new InvalidSlotException("Unknown slot code: " + code);
            }
            return shelf;
        }

        public boolean hasAnyStock() {
            for (ItemShelf shelf : shelves.values()) {
                if (shelf.getQuantity() > 0) {
                    return true;
                }
            }
            return false;
        }

        public int getTotalItemsRemaining() {
            int sum = 0;
            for (ItemShelf shelf : shelves.values()) {
                sum += shelf.getQuantity();
            }
            return sum;
        }
    }

    public static final class CashRegister {
        private final EnumMap<Denomination, Integer> counts = new EnumMap<>(Denomination.class);

        public CashRegister() {
            for (Denomination d : Denomination.values()) {
                counts.put(d, 0);
            }
        }

        public void add(Denomination d, int qty) {
            if (qty < 0) {
                throw new IllegalArgumentException("Quantity cannot be negative");
            }
            counts.put(d, counts.get(d) + qty);
        }

        public void addAll(Map<Denomination, Integer> additions) {
            for (Map.Entry<Denomination, Integer> e : additions.entrySet()) {
                add(e.getKey(), e.getValue());
            }
        }

        public void deductAll(Map<Denomination, Integer> deductions) {
            for (Map.Entry<Denomination, Integer> e : deductions.entrySet()) {
                int current = counts.get(e.getKey());
                if (current < e.getValue()) {
                    throw new IllegalStateException("Insufficient denomination in register: " + e.getKey());
                }
                counts.put(e.getKey(), current - e.getValue());
            }
        }

        public Map<Denomination, Integer> snapshotWith(Map<Denomination, Integer> escrow) {
            EnumMap<Denomination, Integer> combined = new EnumMap<>(counts);
            for (Map.Entry<Denomination, Integer> e : escrow.entrySet()) {
                combined.put(e.getKey(), combined.getOrDefault(e.getKey(), 0) + e.getValue());
            }
            return combined;
        }

        public int getTotalCents() {
            int total = 0;
            for (Map.Entry<Denomination, Integer> e : counts.entrySet()) {
                total += e.getKey().getCents() * e.getValue();
            }
            return total;
        }

        public int getCount(Denomination d) {
            return counts.get(d);
        }
    }

    /** Bounded coin-change solver using dynamic programming (minimizes coin count). */
    public static final class BoundedChangeMaker {
        private BoundedChangeMaker() {
        }

        public static Optional<Map<Denomination, Integer>> computeChange(
                int targetCents, Map<Denomination, Integer> available) {
            if (targetCents == 0) {
                return Optional.of(Collections.emptyMap());
            }
            if (targetCents < 0) {
                return Optional.empty();
            }

            // Expand bounded items via binary splitting or direct DP over cents
            int[] minCoins = new int[targetCents + 1];
            int[] parentAmount = new int[targetCents + 1];
            Denomination[] parentDenom = new Denomination[targetCents + 1];
            final int INF = 1_000_000;
            for (int i = 1; i <= targetCents; i++) {
                minCoins[i] = INF;
                parentAmount[i] = -1;
            }

            List<Denomination> denoms = new ArrayList<>(List.of(Denomination.values()));
            denoms.sort(Comparator.comparingInt(Denomination::getCents).reversed());

            for (Denomination d : denoms) {
                int count = available.getOrDefault(d, 0);
                int value = d.getCents();
                for (int c = 0; c < count; c++) {
                    for (int amt = targetCents; amt >= value; amt--) {
                        if (minCoins[amt - value] + 1 < minCoins[amt]) {
                            minCoins[amt] = minCoins[amt - value] + 1;
                            parentAmount[amt] = amt - value;
                            parentDenom[amt] = d;
                        }
                    }
                }
            }

            if (minCoins[targetCents] >= INF) {
                return Optional.empty();
            }

            EnumMap<Denomination, Integer> result = new EnumMap<>(Denomination.class);
            int cur = targetCents;
            while (cur > 0) {
                Denomination d = parentDenom[cur];
                result.put(d, result.getOrDefault(d, 0) + 1);
                cur = parentAmount[cur];
            }
            return Optional.of(result);
        }
    }

    public static final class DispenseResult {
        private final Item item;
        private final Map<Denomination, Integer> change;
        private final int changeCents;

        public DispenseResult(Item item, Map<Denomination, Integer> change, int changeCents) {
            this.item = item;
            EnumMap<Denomination, Integer> copy = new EnumMap<>(Denomination.class);
            if (change != null) {
                copy.putAll(change);
            }
            this.change = Collections.unmodifiableMap(copy);
            this.changeCents = changeCents;
        }

        public Item getItem() {
            return item;
        }

        public Map<Denomination, Integer> getChange() {
            return change;
        }

        public int getChangeCents() {
            return changeCents;
        }
    }

    // ========================== STATE PATTERN ==========================

    public interface VendingState {
        StateName getName();

        void insertDenomination(VendingMachine vm, Denomination denomination);

        void selectItem(VendingMachine vm, String slotCode);

        DispenseResult dispense(VendingMachine vm);

        Map<Denomination, Integer> cancelAndRefund(VendingMachine vm);
    }

    public static final class IdleState implements VendingState {
        @Override
        public StateName getName() {
            return StateName.IDLE;
        }

        @Override
        public void insertDenomination(VendingMachine vm, Denomination denomination) {
            vm.addEscrow(denomination);
            vm.setState(vm.hasMoneyState);
        }

        @Override
        public void selectItem(VendingMachine vm, String slotCode) {
            throw new InvalidStateException("Insert money before selecting an item");
        }

        @Override
        public DispenseResult dispense(VendingMachine vm) {
            throw new InvalidStateException("Nothing selected to dispense");
        }

        @Override
        public Map<Denomination, Integer> cancelAndRefund(VendingMachine vm) {
            return Collections.emptyMap();
        }
    }

    public static final class HasMoneyState implements VendingState {
        @Override
        public StateName getName() {
            return StateName.HAS_MONEY;
        }

        @Override
        public void insertDenomination(VendingMachine vm, Denomination denomination) {
            vm.addEscrow(denomination);
        }

        @Override
        public void selectItem(VendingMachine vm, String slotCode) {
            ItemShelf shelf = vm.inventory.getShelf(slotCode);
            if (shelf.getQuantity() <= 0) {
                throw new ItemOutOfStockException("Slot " + slotCode + " is out of stock");
            }
            int price = shelf.getItem().getPriceCents();
            int paid = vm.getEscrowTotalCents();
            if (paid < price) {
                throw new InsufficientFundsException(
                        "Need " + price + " cents, inserted " + paid + " cents");
            }
            int changeNeeded = paid - price;
            Map<Denomination, Integer> pool = vm.cashRegister.snapshotWith(vm.escrow);
            Optional<Map<Denomination, Integer>> changePlan =
                    BoundedChangeMaker.computeChange(changeNeeded, pool);
            if (changePlan.isEmpty()) {
                throw new InsufficientChangeException(
                        "Cannot make exact change of " + changeNeeded + " cents; please cancel or insert exact amount");
            }
            vm.pendingSlotCode = slotCode;
            vm.pendingChangePlan = changePlan.get();
            vm.setState(vm.dispensingState);
        }

        @Override
        public DispenseResult dispense(VendingMachine vm) {
            throw new InvalidStateException("Select an item before dispensing");
        }

        @Override
        public Map<Denomination, Integer> cancelAndRefund(VendingMachine vm) {
            Map<Denomination, Integer> refund = vm.drainEscrow();
            vm.setState(vm.inventory.hasAnyStock() ? vm.idleState : vm.outOfStockState);
            return refund;
        }
    }

    public static final class DispensingState implements VendingState {
        @Override
        public StateName getName() {
            return StateName.DISPENSING;
        }

        @Override
        public void insertDenomination(VendingMachine vm, Denomination denomination) {
            throw new InvalidStateException("Dispensing in progress; cannot insert money");
        }

        @Override
        public void selectItem(VendingMachine vm, String slotCode) {
            throw new InvalidStateException("Dispensing in progress; cannot select another item");
        }

        @Override
        public DispenseResult dispense(VendingMachine vm) {
            ItemShelf shelf = vm.inventory.getShelf(vm.pendingSlotCode);
            Map<Denomination, Integer> change = vm.pendingChangePlan;

            // Commit atomically: move escrow into register, deduct change, decrement shelf
            vm.cashRegister.addAll(vm.drainEscrow());
            if (!change.isEmpty()) {
                vm.cashRegister.deductAll(change);
            }
            shelf.decrementOne();

            int changeCents = 0;
            for (Map.Entry<Denomination, Integer> e : change.entrySet()) {
                changeCents += e.getKey().getCents() * e.getValue();
            }

            vm.pendingSlotCode = null;
            vm.pendingChangePlan = null;
            vm.setState(vm.inventory.hasAnyStock() ? vm.idleState : vm.outOfStockState);
            return new DispenseResult(shelf.getItem(), change, changeCents);
        }

        @Override
        public Map<Denomination, Integer> cancelAndRefund(VendingMachine vm) {
            throw new InvalidStateException("Cannot cancel while dispensing");
        }
    }

    public static final class OutOfStockState implements VendingState {
        @Override
        public StateName getName() {
            return StateName.OUT_OF_STOCK;
        }

        @Override
        public void insertDenomination(VendingMachine vm, Denomination denomination) {
            throw new ItemOutOfStockException("Machine is completely out of stock");
        }

        @Override
        public void selectItem(VendingMachine vm, String slotCode) {
            throw new ItemOutOfStockException("Machine is completely out of stock");
        }

        @Override
        public DispenseResult dispense(VendingMachine vm) {
            throw new ItemOutOfStockException("Machine is completely out of stock");
        }

        @Override
        public Map<Denomination, Integer> cancelAndRefund(VendingMachine vm) {
            return Collections.emptyMap();
        }
    }

    // ========================== VENDING MACHINE CONTEXT ==========================

    public static final class VendingMachine {
        private final ReentrantLock lock = new ReentrantLock();
        private final Inventory inventory = new Inventory();
        private final CashRegister cashRegister = new CashRegister();
        private final EnumMap<Denomination, Integer> escrow = new EnumMap<>(Denomination.class);

        final VendingState idleState = new IdleState();
        final VendingState hasMoneyState = new HasMoneyState();
        final VendingState dispensingState = new DispensingState();
        final VendingState outOfStockState = new OutOfStockState();

        private VendingState currentState;
        private String pendingSlotCode;
        private Map<Denomination, Integer> pendingChangePlan;

        public VendingMachine() {
            for (Denomination d : Denomination.values()) {
                escrow.put(d, 0);
            }
            this.currentState = outOfStockState;
        }

        public void addShelf(String code, Item item, int qty) {
            lock.lock();
            try {
                inventory.addShelf(code, item, qty);
                if (currentState == outOfStockState && inventory.hasAnyStock()) {
                    currentState = idleState;
                }
            } finally {
                lock.unlock();
            }
        }

        public void restock(String code, Item item, int qty) {
            lock.lock();
            try {
                inventory.getShelf(code).restock(item, qty);
                if (currentState == outOfStockState && inventory.hasAnyStock()) {
                    currentState = idleState;
                }
            } finally {
                lock.unlock();
            }
        }

        public void loadCash(Denomination d, int qty) {
            lock.lock();
            try {
                cashRegister.add(d, qty);
            } finally {
                lock.unlock();
            }
        }

        public void insertDenomination(Denomination d) {
            Objects.requireNonNull(d);
            lock.lock();
            try {
                currentState.insertDenomination(this, d);
            } finally {
                lock.unlock();
            }
        }

        public void selectItem(String slotCode) {
            lock.lock();
            try {
                currentState.selectItem(this, slotCode);
            } finally {
                lock.unlock();
            }
        }

        public DispenseResult dispense() {
            lock.lock();
            try {
                return currentState.dispense(this);
            } finally {
                lock.unlock();
            }
        }

        public DispenseResult purchaseAtomically(String slotCode, List<Denomination> payment) {
            lock.lock();
            try {
                for (Denomination d : payment) {
                    currentState.insertDenomination(this, d);
                }
                currentState.selectItem(this, slotCode);
                return currentState.dispense(this);
            } catch (RuntimeException ex) {
                // Rollback escrow if machine is in HAS_MONEY
                if (currentState == hasMoneyState) {
                    currentState.cancelAndRefund(this);
                }
                throw ex;
            } finally {
                lock.unlock();
            }
        }

        public Map<Denomination, Integer> cancelAndRefund() {
            lock.lock();
            try {
                return currentState.cancelAndRefund(this);
            } finally {
                lock.unlock();
            }
        }

        public StateName getStateName() {
            lock.lock();
            try {
                return currentState.getName();
            } finally {
                lock.unlock();
            }
        }

        public int getEscrowTotalCents() {
            lock.lock();
            try {
                int sum = 0;
                for (Map.Entry<Denomination, Integer> e : escrow.entrySet()) {
                    sum += e.getKey().getCents() * e.getValue();
                }
                return sum;
            } finally {
                lock.unlock();
            }
        }

        public int getRegisterTotalCents() {
            lock.lock();
            try {
                return cashRegister.getTotalCents();
            } finally {
                lock.unlock();
            }
        }

        public int getTotalItemsRemaining() {
            lock.lock();
            try {
                return inventory.getTotalItemsRemaining();
            } finally {
                lock.unlock();
            }
        }

        void setState(VendingState next) {
            this.currentState = next;
        }

        void addEscrow(Denomination d) {
            escrow.put(d, escrow.get(d) + 1);
        }

        Map<Denomination, Integer> drainEscrow() {
            EnumMap<Denomination, Integer> copy = new EnumMap<>(Denomination.class);
            for (Map.Entry<Denomination, Integer> e : escrow.entrySet()) {
                if (e.getValue() > 0) {
                    copy.put(e.getKey(), e.getValue());
                    e.setValue(0);
                }
            }
            return copy;
        }
    }

    // ========================== SELF-TEST HARNESS ==========================

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("FAIL: " + message);
        }
    }

    public static void main(String[] args) throws Exception {
        // 1. Happy path + State transitions + Bounded DP change-making
        VendingMachine vm = new VendingMachine();
        check(vm.getStateName() == StateName.OUT_OF_STOCK, "Empty machine starts OUT_OF_STOCK");

        vm.addShelf("A1", new Item("Soda", 40), 1);
        vm.addShelf("B1", new Item("Chips", 75), 1);
        check(vm.getStateName() == StateName.IDLE, "Machine transitions to IDLE after stocking");

        // Setup coin trap where greedy fails: target change = 60 cents (100 - 40).
        // Available: 1x 25c, 3x 20c, 0x 10c, 0x 5c -> greedy picks 25c and gets stuck; DP finds 3x 20c!
        vm.loadCash(Denomination.QUARTER, 1);
        vm.loadCash(Denomination.TWENTY_CENTS, 3);

        vm.insertDenomination(Denomination.ONE_DOLLAR);
        check(vm.getStateName() == StateName.HAS_MONEY, "State should be HAS_MONEY");
        vm.selectItem("A1");
        check(vm.getStateName() == StateName.DISPENSING, "State should be DISPENSING");

        DispenseResult res = vm.dispense();
        check(res.getItem().getName().equals("Soda"), "Should dispense Soda");
        check(res.getChangeCents() == 60, "Change should be 60 cents");
        check(res.getChange().getOrDefault(Denomination.TWENTY_CENTS, 0) == 3,
                "Bounded DP should return 3x 20c (greedy would fail)");
        check(vm.getStateName() == StateName.IDLE, "State returns to IDLE while B1 remains");

        // 2. Insufficient change rollback + cancel refund
        vm.insertDenomination(Denomination.FIVE_DOLLAR); // 500c for 75c item -> needs 425c change (impossible)
        boolean changeFailCaught = false;
        try {
            vm.selectItem("B1");
        } catch (InsufficientChangeException ex) {
            changeFailCaught = true;
        }
        check(changeFailCaught, "InsufficientChangeException must be thrown when change unavailable");
        check(vm.getStateName() == StateName.HAS_MONEY, "State remains HAS_MONEY so user can cancel");
        Map<Denomination, Integer> refunded = vm.cancelAndRefund();
        check(refunded.getOrDefault(Denomination.FIVE_DOLLAR, 0) == 1, "Exact $5 note refunded on cancel");
        check(vm.getEscrowTotalCents() == 0, "Escrow cleared after refund");

        // 3. Exhaust last item -> OUT_OF_STOCK, then restock -> IDLE
        vm.insertDenomination(Denomination.ONE_DOLLAR);
        vm.selectItem("B1"); // needs 25c change; register has 1x 25c!
        DispenseResult chipsRes = vm.dispense();
        check(chipsRes.getChangeCents() == 25, "Chips change should be 25c");
        check(vm.getStateName() == StateName.OUT_OF_STOCK, "Machine should become OUT_OF_STOCK when all shelves empty");

        boolean outOfStockInsertCaught = false;
        try {
            vm.insertDenomination(Denomination.QUARTER);
        } catch (ItemOutOfStockException ex) {
            outOfStockInsertCaught = true;
        }
        check(outOfStockInsertCaught, "Inserting coin in OUT_OF_STOCK must fail");

        vm.restock("A1", new Item("Soda", 40), 2);
        check(vm.getStateName() == StateName.IDLE, "Restocking should transition machine back to IDLE");

        // 4. Multi-threaded concurrency stress test (ReentrantLock prevents overselling/corruption)
        VendingMachine concurrentVm = new VendingMachine();
        int initialStock = 50;
        concurrentVm.addShelf("C1", new Item("Water", 100), initialStock);
        concurrentVm.loadCash(Denomination.ONE_DOLLAR, 20);
        int initialRegisterCents = concurrentVm.getRegisterTotalCents();

        int numThreads = 12;
        int attemptsPerThread = 10; // 120 total attempts for 50 items
        ExecutorService pool = Executors.newFixedThreadPool(numThreads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger outOfStockCount = new AtomicInteger(0);

        List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < numThreads; t++) {
            futures.add(pool.submit((Callable<Void>) () -> {
                start.await();
                for (int i = 0; i < attemptsPerThread; i++) {
                    try {
                        DispenseResult r = concurrentVm.purchaseAtomically("C1", List.of(Denomination.ONE_DOLLAR));
                        if (r.getItem().getName().equals("Water")) {
                            successCount.incrementAndGet();
                        }
                    } catch (ItemOutOfStockException ex) {
                        outOfStockCount.incrementAndGet();
                    }
                }
                return null;
            }));
        }

        start.countDown();
        for (Future<?> f : futures) {
            f.get(10, TimeUnit.SECONDS);
        }
        pool.shutdown();

        check(successCount.get() == initialStock,
                "Exactly 50 purchases must succeed, got " + successCount.get());
        check(outOfStockCount.get() == numThreads * attemptsPerThread - initialStock,
                "Remaining 70 attempts must receive ItemOutOfStockException");
        check(concurrentVm.getTotalItemsRemaining() == 0, "Zero items must remain");
        check(concurrentVm.getStateName() == StateName.OUT_OF_STOCK, "Machine must be OUT_OF_STOCK");
        check(concurrentVm.getRegisterTotalCents() == initialRegisterCents + initialStock * 100,
                "Register cash accounting must match exact revenue");

        System.out.println("VendingMachineDemo: ALL TESTS PASSED (sold=" + successCount.get() + ")");
    }
}
