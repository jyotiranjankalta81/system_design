import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

public class ATMSystem {

    // ========================== ENUMS & EXCEPTIONS ==========================

    public enum NoteDenomination {
        HUNDRED(100),
        FIFTY(50),
        TWENTY(20),
        TEN(10);

        private final int value;

        NoteDenomination(int value) {
            this.value = value;
        }

        public int getValue() {
            return value;
        }
    }

    public enum StateName {
        IDLE,
        CARD_INSERTED,
        AUTHENTICATED,
        TRANSACTION
    }

    public enum TransactionType {
        BALANCE_INQUIRY,
        WITHDRAWAL,
        DEPOSIT,
        TRANSFER
    }

    public static class InvalidStateException extends RuntimeException {
        public InvalidStateException(String message) {
            super(message);
        }
    }

    public static class AuthenticationException extends RuntimeException {
        public AuthenticationException(String message) {
            super(message);
        }
    }

    public static class CardLockedException extends RuntimeException {
        public CardLockedException(String message) {
            super(message);
        }
    }

    public static class InsufficientAccountBalanceException extends RuntimeException {
        public InsufficientAccountBalanceException(String message) {
            super(message);
        }
    }

    public static class CashDispenseException extends RuntimeException {
        public CashDispenseException(String message) {
            super(message);
        }
    }

    // ========================== BANKING DOMAIN ==========================

    public static final class Account {
        private final String accountId;
        private final ReentrantLock lock = new ReentrantLock();
        private long balance;

        public Account(String accountId, long initialBalance) {
            if (accountId == null || accountId.isBlank() || initialBalance < 0) {
                throw new IllegalArgumentException("Invalid account parameters");
            }
            this.accountId = accountId;
            this.balance = initialBalance;
        }

        public String getAccountId() {
            return accountId;
        }

        public long getBalance() {
            lock.lock();
            try {
                return balance;
            } finally {
                lock.unlock();
            }
        }

        public void deposit(long amount) {
            if (amount <= 0) {
                throw new IllegalArgumentException("Deposit amount must be positive");
            }
            lock.lock();
            try {
                balance += amount;
            } finally {
                lock.unlock();
            }
        }

        public void withdraw(long amount) {
            if (amount <= 0) {
                throw new IllegalArgumentException("Withdrawal amount must be positive");
            }
            lock.lock();
            try {
                if (balance < amount) {
                    throw new InsufficientAccountBalanceException(
                            "Insufficient balance in " + accountId + ": balance=" + balance + ", requested=" + amount);
                }
                balance -= amount;
            } finally {
                lock.unlock();
            }
        }

        ReentrantLock getLock() {
            return lock;
        }

        void debitLocked(long amount) {
            if (balance < amount) {
                throw new InsufficientAccountBalanceException(
                        "Insufficient balance in " + accountId);
            }
            balance -= amount;
        }

        void creditLocked(long amount) {
            balance += amount;
        }
    }

    public static final class Card {
        private final String cardNumber;
        private final String accountId;
        private final String pin;
        private final int maxFailedAttempts;
        private final ReentrantLock lock = new ReentrantLock();
        private int failedAttempts = 0;
        private boolean locked = false;

        public Card(String cardNumber, String accountId, String pin, int maxFailedAttempts) {
            this.cardNumber = Objects.requireNonNull(cardNumber);
            this.accountId = Objects.requireNonNull(accountId);
            this.pin = Objects.requireNonNull(pin);
            this.maxFailedAttempts = maxFailedAttempts;
        }

        public String getCardNumber() {
            return cardNumber;
        }

        public String getAccountId() {
            return accountId;
        }

        public boolean isLocked() {
            lock.lock();
            try {
                return locked;
            } finally {
                lock.unlock();
            }
        }

        public void verifyPin(String inputPin) {
            lock.lock();
            try {
                if (locked) {
                    throw new CardLockedException("Card " + cardNumber + " is locked");
                }
                if (pin.equals(inputPin)) {
                    failedAttempts = 0;
                    return;
                }
                failedAttempts++;
                if (failedAttempts >= maxFailedAttempts) {
                    locked = true;
                    throw new CardLockedException(
                            "Card " + cardNumber + " locked after " + maxFailedAttempts + " failed attempts");
                }
                throw new AuthenticationException(
                        "Invalid PIN. Remaining attempts: " + (maxFailedAttempts - failedAttempts));
            } finally {
                lock.unlock();
            }
        }
    }

    public static final class BankService {
        private final Map<String, Account> accounts = new ConcurrentHashMap<>();
        private final Map<String, Card> cards = new ConcurrentHashMap<>();

        public void registerAccount(Account account) {
            accounts.put(account.getAccountId(), account);
        }

        public void registerCard(Card card) {
            if (!accounts.containsKey(card.getAccountId())) {
                throw new IllegalArgumentException("Account does not exist: " + card.getAccountId());
            }
            cards.put(card.getCardNumber(), card);
        }

        public Account getAccount(String accountId) {
            Account acc = accounts.get(accountId);
            if (acc == null) {
                throw new IllegalArgumentException("Unknown account: " + accountId);
            }
            return acc;
        }

        public void transfer(String fromAccountId, String toAccountId, long amount) {
            if (amount <= 0) {
                throw new IllegalArgumentException("Transfer amount must be positive");
            }
            if (fromAccountId.equals(toAccountId)) {
                throw new IllegalArgumentException("Cannot transfer to same account");
            }
            Account from = getAccount(fromAccountId);
            Account to = getAccount(toAccountId);

            // Canonical lock ordering by accountId prevents AB-BA deadlocks
            Account first = fromAccountId.compareTo(toAccountId) < 0 ? from : to;
            Account second = (first == from) ? to : from;

            first.getLock().lock();
            try {
                second.getLock().lock();
                try {
                    from.debitLocked(amount);
                    to.creditLocked(amount);
                } finally {
                    second.getLock().unlock();
                }
            } finally {
                first.getLock().unlock();
            }
        }
    }

    // ========================== CHAIN OF RESPONSIBILITY: CASH DISPENSER ==========================

    public static abstract class CashDispenserHandler {
        private CashDispenserHandler next;

        public CashDispenserHandler linkWith(CashDispenserHandler nextHandler) {
            this.next = nextHandler;
            return nextHandler;
        }

        protected abstract boolean canSatisfy(int remainingAmount, Map<NoteDenomination, Integer> dispensedOut);

        public final boolean dispense(int amount, Map<NoteDenomination, Integer> dispensedOut) {
            return canSatisfy(amount, dispensedOut);
        }

        protected boolean forwardToNext(int remaining, Map<NoteDenomination, Integer> dispensedOut) {
            if (remaining == 0) {
                return true;
            }
            if (next == null) {
                return false;
            }
            return next.canSatisfy(remaining, dispensedOut);
        }
    }

    public static final class NoteDispenser extends CashDispenserHandler {
        private final NoteDenomination denomination;
        private int noteCount;

        public NoteDispenser(NoteDenomination denomination, int initialCount) {
            if (initialCount < 0) {
                throw new IllegalArgumentException("Note count cannot be negative");
            }
            this.denomination = denomination;
            this.noteCount = initialCount;
        }

        public int getNoteCount() {
            return noteCount;
        }

        public void addNotes(int count) {
            if (count < 0) {
                throw new IllegalArgumentException("Cannot add negative notes");
            }
            this.noteCount += count;
        }

        @Override
        protected boolean canSatisfy(int remainingAmount, Map<NoteDenomination, Integer> dispensedOut) {
            int denomValue = denomination.getValue();
            int maxUsable = Math.min(remainingAmount / denomValue, noteCount);

            // Try from maxUsable down to 0 so downstream notes can resolve remainders
            for (int take = maxUsable; take >= 0; take--) {
                int leftover = remainingAmount - take * denomValue;
                if (forwardToNext(leftover, dispensedOut)) {
                    if (take > 0) {
                        noteCount -= take;
                        dispensedOut.put(denomination, take);
                    }
                    return true;
                }
            }
            return false;
        }
    }

    public static final class CashDispenserChain {
        private final ReentrantLock lock = new ReentrantLock();
        private final EnumMap<NoteDenomination, NoteDispenser> dispensers = new EnumMap<>(NoteDenomination.class);
        private final CashDispenserHandler head;
        private volatile boolean simulateHardwareJam = false;

        public CashDispenserChain(int count100, int count50, int count20, int count10) {
            NoteDispenser d100 = new NoteDispenser(NoteDenomination.HUNDRED, count100);
            NoteDispenser d50 = new NoteDispenser(NoteDenomination.FIFTY, count50);
            NoteDispenser d20 = new NoteDispenser(NoteDenomination.TWENTY, count20);
            NoteDispenser d10 = new NoteDispenser(NoteDenomination.TEN, count10);
            d100.linkWith(d50).linkWith(d20).linkWith(d10);

            dispensers.put(NoteDenomination.HUNDRED, d100);
            dispensers.put(NoteDenomination.FIFTY, d50);
            dispensers.put(NoteDenomination.TWENTY, d20);
            dispensers.put(NoteDenomination.TEN, d10);
            this.head = d100;
        }

        public void setSimulateHardwareJam(boolean simulateHardwareJam) {
            this.simulateHardwareJam = simulateHardwareJam;
        }

        public Map<NoteDenomination, Integer> dispenseCash(int amount) {
            if (amount <= 0 || amount % 10 != 0) {
                throw new CashDispenseException("Amount must be a positive multiple of $10: " + amount);
            }
            lock.lock();
            try {
                if (simulateHardwareJam) {
                    throw new CashDispenseException("ATM cash dispenser mechanical jam");
                }
                EnumMap<NoteDenomination, Integer> dispensed = new EnumMap<>(NoteDenomination.class);
                if (!head.dispense(amount, dispensed)) {
                    throw new CashDispenseException("ATM has insufficient note combinations for $" + amount);
                }
                return Collections.unmodifiableMap(dispensed);
            } finally {
                lock.unlock();
            }
        }

        public long getTotalCash() {
            lock.lock();
            try {
                long total = 0;
                for (Map.Entry<NoteDenomination, NoteDispenser> e : dispensers.entrySet()) {
                    total += (long) e.getKey().getValue() * e.getValue().getNoteCount();
                }
                return total;
            } finally {
                lock.unlock();
            }
        }

        public int getNoteCount(NoteDenomination denom) {
            lock.lock();
            try {
                return dispensers.get(denom).getNoteCount();
            } finally {
                lock.unlock();
            }
        }
    }

    // ========================== TRANSACTION REQUEST & RESULT ==========================

    public static final class TransactionRequest {
        private final TransactionType type;
        private final long amount;
        private final String targetAccountId;

        private TransactionRequest(TransactionType type, long amount, String targetAccountId) {
            this.type = type;
            this.amount = amount;
            this.targetAccountId = targetAccountId;
        }

        public static TransactionRequest balanceInquiry() {
            return new TransactionRequest(TransactionType.BALANCE_INQUIRY, 0, null);
        }

        public static TransactionRequest withdrawal(long amount) {
            return new TransactionRequest(TransactionType.WITHDRAWAL, amount, null);
        }

        public static TransactionRequest deposit(long amount) {
            return new TransactionRequest(TransactionType.DEPOSIT, amount, null);
        }

        public static TransactionRequest transfer(String targetAccountId, long amount) {
            return new TransactionRequest(TransactionType.TRANSFER, amount, Objects.requireNonNull(targetAccountId));
        }

        public TransactionType getType() {
            return type;
        }

        public long getAmount() {
            return amount;
        }

        public String getTargetAccountId() {
            return targetAccountId;
        }
    }

    public static final class TransactionResult {
        private final TransactionType type;
        private final long updatedBalance;
        private final Map<NoteDenomination, Integer> dispensedNotes;

        public TransactionResult(
                TransactionType type,
                long updatedBalance,
                Map<NoteDenomination, Integer> dispensedNotes) {
            this.type = type;
            this.updatedBalance = updatedBalance;
            EnumMap<NoteDenomination, Integer> copy = new EnumMap<>(NoteDenomination.class);
            if (dispensedNotes != null) {
                copy.putAll(dispensedNotes);
            }
            this.dispensedNotes = Collections.unmodifiableMap(copy);
        }

        public TransactionType getType() {
            return type;
        }

        public long getUpdatedBalance() {
            return updatedBalance;
        }

        public Map<NoteDenomination, Integer> getDispensedNotes() {
            return dispensedNotes;
        }
    }

    // ========================== ATM STATE PATTERN ==========================

    public interface ATMState {
        StateName getName();

        void insertCard(ATM atm, Card card);

        void enterPin(ATM atm, String pin);

        void selectTransaction(ATM atm, TransactionRequest request);

        TransactionResult executeTransaction(ATM atm);

        Card ejectCard(ATM atm);
    }

    public static final class IdleState implements ATMState {
        @Override
        public StateName getName() {
            return StateName.IDLE;
        }

        @Override
        public void insertCard(ATM atm, Card card) {
            Objects.requireNonNull(card);
            if (card.isLocked()) {
                throw new CardLockedException("Card " + card.getCardNumber() + " is locked");
            }
            atm.activeCard = card;
            atm.setState(atm.cardInsertedState);
        }

        @Override
        public void enterPin(ATM atm, String pin) {
            throw new InvalidStateException("Insert card before entering PIN");
        }

        @Override
        public void selectTransaction(ATM atm, TransactionRequest request) {
            throw new InvalidStateException("Insert card and authenticate first");
        }

        @Override
        public TransactionResult executeTransaction(ATM atm) {
            throw new InvalidStateException("No active transaction");
        }

        @Override
        public Card ejectCard(ATM atm) {
            throw new InvalidStateException("No card inserted");
        }
    }

    public static final class CardInsertedState implements ATMState {
        @Override
        public StateName getName() {
            return StateName.CARD_INSERTED;
        }

        @Override
        public void insertCard(ATM atm, Card card) {
            throw new InvalidStateException("Card already inserted");
        }

        @Override
        public void enterPin(ATM atm, String pin) {
            try {
                atm.activeCard.verifyPin(pin);
                atm.setState(atm.authenticatedState);
            } catch (CardLockedException lockedEx) {
                // Retain card or eject & reset ATM back to IDLE
                atm.activeCard = null;
                atm.pendingRequest = null;
                atm.setState(atm.idleState);
                throw lockedEx;
            }
        }

        @Override
        public void selectTransaction(ATM atm, TransactionRequest request) {
            throw new InvalidStateException("Authenticate with PIN first");
        }

        @Override
        public TransactionResult executeTransaction(ATM atm) {
            throw new InvalidStateException("Authenticate with PIN first");
        }

        @Override
        public Card ejectCard(ATM atm) {
            Card c = atm.activeCard;
            atm.activeCard = null;
            atm.setState(atm.idleState);
            return c;
        }
    }

    public static final class AuthenticatedState implements ATMState {
        @Override
        public StateName getName() {
            return StateName.AUTHENTICATED;
        }

        @Override
        public void insertCard(ATM atm, Card card) {
            throw new InvalidStateException("Session already active");
        }

        @Override
        public void enterPin(ATM atm, String pin) {
            throw new InvalidStateException("Already authenticated");
        }

        @Override
        public void selectTransaction(ATM atm, TransactionRequest request) {
            atm.pendingRequest = Objects.requireNonNull(request);
            atm.setState(atm.transactionState);
        }

        @Override
        public TransactionResult executeTransaction(ATM atm) {
            throw new InvalidStateException("Select a transaction first");
        }

        @Override
        public Card ejectCard(ATM atm) {
            Card c = atm.activeCard;
            atm.activeCard = null;
            atm.pendingRequest = null;
            atm.setState(atm.idleState);
            return c;
        }
    }

    public static final class TransactionState implements ATMState {
        @Override
        public StateName getName() {
            return StateName.TRANSACTION;
        }

        @Override
        public void insertCard(ATM atm, Card card) {
            throw new InvalidStateException("Transaction in progress");
        }

        @Override
        public void enterPin(ATM atm, String pin) {
            throw new InvalidStateException("Transaction in progress");
        }

        @Override
        public void selectTransaction(ATM atm, TransactionRequest request) {
            throw new InvalidStateException("Execute or cancel current transaction first");
        }

        @Override
        public TransactionResult executeTransaction(ATM atm) {
            TransactionRequest req = atm.pendingRequest;
            Account account = atm.bankService.getAccount(atm.activeCard.getAccountId());
            try {
                switch (req.getType()) {
                    case BALANCE_INQUIRY:
                        return new TransactionResult(TransactionType.BALANCE_INQUIRY, account.getBalance(), null);

                    case DEPOSIT:
                        account.deposit(req.getAmount());
                        return new TransactionResult(TransactionType.DEPOSIT, account.getBalance(), null);

                    case TRANSFER:
                        atm.bankService.transfer(account.getAccountId(), req.getTargetAccountId(), req.getAmount());
                        return new TransactionResult(TransactionType.TRANSFER, account.getBalance(), null);

                    case WITHDRAWAL:
                        long amount = req.getAmount();
                        if (amount > Integer.MAX_VALUE) {
                            throw new CashDispenseException("Amount exceeds ATM limit");
                        }
                        // Step 1: Debit bank account atomically
                        account.withdraw(amount);
                        try {
                            // Step 2: Dispense notes via Chain of Responsibility
                            Map<NoteDenomination, Integer> notes = atm.dispenserChain.dispenseCash((int) amount);
                            return new TransactionResult(TransactionType.WITHDRAWAL, account.getBalance(), notes);
                        } catch (RuntimeException dispenseFailure) {
                            // Step 3: Compensating rollback if physical dispensing fails
                            account.deposit(amount);
                            throw dispenseFailure;
                        }

                    default:
                        throw new IllegalStateException("Unsupported transaction type: " + req.getType());
                }
            } finally {
                atm.pendingRequest = null;
                atm.setState(atm.authenticatedState);
            }
        }

        @Override
        public Card ejectCard(ATM atm) {
            throw new InvalidStateException("Cannot eject card mid-transaction");
        }
    }

    // ========================== ATM CONTEXT ==========================

    public static final class ATM {
        private final String atmId;
        private final BankService bankService;
        private final CashDispenserChain dispenserChain;
        private final ReentrantLock atmLock = new ReentrantLock();

        final ATMState idleState = new IdleState();
        final ATMState cardInsertedState = new CardInsertedState();
        final ATMState authenticatedState = new AuthenticatedState();
        final ATMState transactionState = new TransactionState();

        private ATMState currentState = idleState;
        Card activeCard;
        TransactionRequest pendingRequest;

        public ATM(String atmId, BankService bankService, CashDispenserChain dispenserChain) {
            this.atmId = Objects.requireNonNull(atmId);
            this.bankService = Objects.requireNonNull(bankService);
            this.dispenserChain = Objects.requireNonNull(dispenserChain);
        }

        public String getAtmId() {
            return atmId;
        }

        public void insertCard(Card card) {
            atmLock.lock();
            try {
                currentState.insertCard(this, card);
            } finally {
                atmLock.unlock();
            }
        }

        public void enterPin(String pin) {
            atmLock.lock();
            try {
                currentState.enterPin(this, pin);
            } finally {
                atmLock.unlock();
            }
        }

        public void selectTransaction(TransactionRequest request) {
            atmLock.lock();
            try {
                currentState.selectTransaction(this, request);
            } finally {
                atmLock.unlock();
            }
        }

        public TransactionResult executeTransaction() {
            atmLock.lock();
            try {
                return currentState.executeTransaction(this);
            } finally {
                atmLock.unlock();
            }
        }

        public TransactionResult performTransaction(TransactionRequest request) {
            atmLock.lock();
            try {
                currentState.selectTransaction(this, request);
                return currentState.executeTransaction(this);
            } finally {
                atmLock.unlock();
            }
        }

        public Card ejectCard() {
            atmLock.lock();
            try {
                return currentState.ejectCard(this);
            } finally {
                atmLock.unlock();
            }
        }

        public StateName getStateName() {
            atmLock.lock();
            try {
                return currentState.getName();
            } finally {
                atmLock.unlock();
            }
        }

        void setState(ATMState next) {
            this.currentState = next;
        }
    }

    // ========================== SELF-TEST HARNESS ==========================

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("FAIL: " + message);
        }
    }

    public static void main(String[] args) throws Exception {
        BankService bank = new BankService();
        Account accA = new Account("ACC-A", 1000);
        Account accB = new Account("ACC-B", 500);
        bank.registerAccount(accA);
        bank.registerAccount(accB);

        Card cardA = new Card("4111-0001", "ACC-A", "1234", 3);
        Card cardB = new Card("4111-0002", "ACC-B", "9999", 3);
        bank.registerCard(cardA);
        bank.registerCard(cardB);

        // ATM has 1x$100, 3x$50, 5x$20, 5x$10 = $400
        CashDispenserChain dispenser = new CashDispenserChain(1, 3, 5, 5);
        ATM atm = new ATM("ATM-01", bank, dispenser);

        // 1. Happy path + State Transitions + Chain of Responsibility note breakdown
        check(atm.getStateName() == StateName.IDLE, "ATM starts IDLE");
        atm.insertCard(cardA);
        check(atm.getStateName() == StateName.CARD_INSERTED, "State should be CARD_INSERTED");
        atm.enterPin("1234");
        check(atm.getStateName() == StateName.AUTHENTICATED, "State should be AUTHENTICATED");

        atm.selectTransaction(TransactionRequest.withdrawal(180));
        check(atm.getStateName() == StateName.TRANSACTION, "State should be TRANSACTION");
        TransactionResult withdrawRes = atm.executeTransaction();
        check(atm.getStateName() == StateName.AUTHENTICATED, "State returns to AUTHENTICATED");
        check(withdrawRes.getUpdatedBalance() == 820, "Balance should be 820 after $180 withdrawal");
        check(withdrawRes.getDispensedNotes().get(NoteDenomination.HUNDRED) == 1, "1x $100 note");
        check(withdrawRes.getDispensedNotes().get(NoteDenomination.FIFTY) == 1, "1x $50 note");
        check(withdrawRes.getDispensedNotes().get(NoteDenomination.TWENTY) == 1, "1x $20 note");
        check(withdrawRes.getDispensedNotes().get(NoteDenomination.TEN) == 1, "1x $10 note");

        // Second withdrawal ($100) when $100 notes are depleted -> cascades to 2x $50
        TransactionResult secondW = atm.performTransaction(TransactionRequest.withdrawal(100));
        check(secondW.getDispensedNotes().get(NoteDenomination.FIFTY) == 2, "Should cascade to 2x $50 notes");
        check(secondW.getUpdatedBalance() == 720, "Balance should be 720");

        // Deposit & Transfer
        atm.performTransaction(TransactionRequest.deposit(80));
        check(accA.getBalance() == 800, "Balance after $80 deposit should be 800");
        atm.performTransaction(TransactionRequest.transfer("ACC-B", 200));
        check(accA.getBalance() == 600 && accB.getBalance() == 700, "Transfer should move $200 from A to B");

        // 2. Atomic Rollback when dispensing fails (un-dispensable $15, insufficient cash, hardware jam)
        long cashBefore = dispenser.getTotalCash();
        boolean nonMultipleCaught = false;
        try {
            atm.performTransaction(TransactionRequest.withdrawal(15));
        } catch (CashDispenseException ex) {
            nonMultipleCaught = true;
        }
        check(nonMultipleCaught, "$15 withdrawal must fail");
        check(accA.getBalance() == 600, "Account balance must roll back to 600 on $15 dispense failure");

        dispenser.setSimulateHardwareJam(true);
        boolean jamCaught = false;
        try {
            atm.performTransaction(TransactionRequest.withdrawal(20));
        } catch (CashDispenseException ex) {
            jamCaught = true;
        }
        check(jamCaught, "Hardware jam must throw CashDispenseException");
        check(accA.getBalance() == 600, "Account balance must roll back to 600 after jam");
        check(dispenser.getTotalCash() == cashBefore, "Dispenser inventory unchanged after jam");
        dispenser.setSimulateHardwareJam(false);

        atm.ejectCard();
        check(atm.getStateName() == StateName.IDLE, "ATM returns to IDLE after ejectCard");

        // 3. PIN Lockout after 3 failed attempts
        atm.insertCard(cardB);
        for (int attempt = 1; attempt <= 2; attempt++) {
            boolean authFailed = false;
            try {
                atm.enterPin("0000");
            } catch (AuthenticationException ex) {
                authFailed = true;
            }
            check(authFailed, "Attempt " + attempt + " should throw AuthenticationException");
            check(!cardB.isLocked(), "Card should not lock before 3rd attempt");
        }
        boolean lockedCaught = false;
        try {
            atm.enterPin("0000");
        } catch (CardLockedException ex) {
            lockedCaught = true;
        }
        check(lockedCaught, "3rd bad PIN must throw CardLockedException");
        check(cardB.isLocked(), "Card B must be locked");
        check(atm.getStateName() == StateName.IDLE, "ATM resets to IDLE on lockout");

        boolean lockedReinsertCaught = false;
        try {
            atm.insertCard(cardB);
        } catch (CardLockedException ex) {
            lockedReinsertCaught = true;
        }
        check(lockedReinsertCaught, "Re-inserting locked card must be rejected");

        // 4. Multi-threaded concurrency stress test: bidirectional transfers + concurrent withdrawals
        BankService stressBank = new BankService();
        Account s1 = new Account("S-1", 10_000);
        Account s2 = new Account("S-2", 10_000);
        stressBank.registerAccount(s1);
        stressBank.registerAccount(s2);
        Card c1 = new Card("C-1", "S-1", "1111", 3);
        Card c2 = new Card("C-2", "S-2", "2222", 3);
        stressBank.registerCard(c1);
        stressBank.registerCard(c2);

        CashDispenserChain disp1 = new CashDispenserChain(100, 100, 100, 100); // $18,000
        CashDispenserChain disp2 = new CashDispenserChain(100, 100, 100, 100);
        ATM atm1 = new ATM("ATM-1", stressBank, disp1);
        ATM atm2 = new ATM("ATM-2", stressBank, disp2);

        ExecutorService pool = Executors.newFixedThreadPool(10);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger withdrawnTotal = new AtomicInteger(0);
        List<Future<?>> futures = new ArrayList<>();

        // 4 threads doing opposing S-1 -> S-2 and S-2 -> S-1 transfers (tests deadlock freedom)
        for (int t = 0; t < 4; t++) {
            final boolean forward = (t % 2 == 0);
            futures.add(pool.submit((Callable<Void>) () -> {
                start.await();
                for (int i = 0; i < 200; i++) {
                    if (forward) {
                        stressBank.transfer("S-1", "S-2", 10);
                    } else {
                        stressBank.transfer("S-2", "S-1", 10);
                    }
                }
                return null;
            }));
        }

        // 2 ATM threads withdrawing concurrently from S-1 and S-2 on separate ATMs
        futures.add(pool.submit((Callable<Void>) () -> {
            start.await();
            atm1.insertCard(c1);
            atm1.enterPin("1111");
            for (int i = 0; i < 30; i++) {
                atm1.performTransaction(TransactionRequest.withdrawal(20));
                withdrawnTotal.addAndGet(20);
            }
            atm1.ejectCard();
            return null;
        }));
        futures.add(pool.submit((Callable<Void>) () -> {
            start.await();
            atm2.insertCard(c2);
            atm2.enterPin("2222");
            for (int i = 0; i < 30; i++) {
                atm2.performTransaction(TransactionRequest.withdrawal(30));
                withdrawnTotal.addAndGet(30);
            }
            atm2.ejectCard();
            return null;
        }));

        start.countDown();
        for (Future<?> f : futures) {
            f.get(10, TimeUnit.SECONDS);
        }
        pool.shutdown();

        long expectedRemaining = 20_000L - withdrawnTotal.get();
        long actualRemaining = s1.getBalance() + s2.getBalance();
        check(actualRemaining == expectedRemaining,
                "Conservation of money violated! expected=" + expectedRemaining + ", actual=" + actualRemaining);

        System.out.println("ATMSystem: ALL TESTS PASSED (remainingTotal=$" + actualRemaining + ")");
    }
}
