import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Thread-safe Library Management System (LLD 90).
 * Highlights:
 * - Entities: Book, BookItem (copy), Rack, Member, Librarian, Loan, Reservation, Fine
 * - Thread-safe CatalogIndex supporting search by Title, Author, ISBN, and Subject
 * - Observer pattern for waitlist/reservation availability notifications on book return
 * - Strategy pattern for FineCalculationStrategy (DailyFlatFineStrategy, TieredFineStrategy)
 * - Strict lock hierarchy (BookItem -> Member -> Waitlist) preventing deadlocks & double-checkout
 */
public class LibraryManagementSystem {

    // ==================== Enums & Exceptions ====================

    public enum BookItemStatus {
        AVAILABLE, LOANED, RESERVED, LOST
    }

    public enum ReservationStatus {
        WAITING, READY_FOR_PICKUP, FULFILLED, CANCELLED
    }

    public static class LibraryException extends RuntimeException {
        public LibraryException(String message) { super(message); }
    }

    public static class CopyUnavailableException extends LibraryException {
        public CopyUnavailableException(String message) { super(message); }
    }

    public static class BorrowingLimitExceededException extends LibraryException {
        public BorrowingLimitExceededException(String message) { super(message); }
    }

    // ==================== Core Domain Entities ====================

    public static final class Rack {
        private final String rackId;
        private final String locationCode;

        public Rack(String rackId, String locationCode) {
            this.rackId = Objects.requireNonNull(rackId, "rackId");
            this.locationCode = Objects.requireNonNull(locationCode, "locationCode");
        }

        public String getRackId() { return rackId; }
        public String getLocationCode() { return locationCode; }
    }

    public static final class Book {
        private final String isbn;
        private final String title;
        private final String author;
        private final String subject;

        public Book(String isbn, String title, String author, String subject) {
            this.isbn = Objects.requireNonNull(isbn, "isbn");
            this.title = Objects.requireNonNull(title, "title");
            this.author = Objects.requireNonNull(author, "author");
            this.subject = Objects.requireNonNull(subject, "subject");
        }

        public String getIsbn() { return isbn; }
        public String getTitle() { return title; }
        public String getAuthor() { return author; }
        public String getSubject() { return subject; }
    }

    /**
     * Physical copy of a Book placed on a Rack.
     * Protected by its dedicated ReentrantLock to guarantee single-checkout exclusivity.
     */
    public static final class BookItem {
        private final String barcode;
        private final Book book;
        private final Rack rack;
        private final ReentrantLock lock = new ReentrantLock();

        private BookItemStatus status = BookItemStatus.AVAILABLE;
        private String currentLoanId;
        private String reservedForMemberId;

        public BookItem(String barcode, Book book, Rack rack) {
            this.barcode = Objects.requireNonNull(barcode, "barcode");
            this.book = Objects.requireNonNull(book, "book");
            this.rack = Objects.requireNonNull(rack, "rack");
        }

        public String getBarcode() { return barcode; }
        public Book getBook() { return book; }
        public Rack getRack() { return rack; }
        ReentrantLock getLock() { return lock; }

        public BookItemStatus getStatus() {
            lock.lock();
            try { return status; } finally { lock.unlock(); }
        }

        BookItemStatus getStatusUnsafe() { return status; }
        void setStatusUnsafe(BookItemStatus status) { this.status = status; }
        String getCurrentLoanIdUnsafe() { return currentLoanId; }
        void setCurrentLoanIdUnsafe(String loanId) { this.currentLoanId = loanId; }
        String getReservedForMemberIdUnsafe() { return reservedForMemberId; }
        void setReservedForMemberIdUnsafe(String memberId) { this.reservedForMemberId = memberId; }
    }

    public static abstract class Account {
        private final String accountId;
        private final String name;
        private final String email;

        protected Account(String accountId, String name, String email) {
            this.accountId = Objects.requireNonNull(accountId);
            this.name = Objects.requireNonNull(name);
            this.email = Objects.requireNonNull(email);
        }

        public String getAccountId() { return accountId; }
        public String getName() { return name; }
        public String getEmail() { return email; }
    }

    public static final class Librarian extends Account {
        public Librarian(String accountId, String name, String email) {
            super(accountId, name, email);
        }
    }

    public static final class Fine {
        private final String fineId;
        private final String memberId;
        private final String loanId;
        private final BigDecimal amount;
        private final Instant assessedAt;
        private volatile boolean paid;

        public Fine(String fineId, String memberId, String loanId, BigDecimal amount, Instant assessedAt) {
            this.fineId = fineId;
            this.memberId = memberId;
            this.loanId = loanId;
            this.amount = amount.setScale(2, RoundingMode.HALF_UP);
            this.assessedAt = assessedAt;
            this.paid = false;
        }

        public String getFineId() { return fineId; }
        public String getMemberId() { return memberId; }
        public String getLoanId() { return loanId; }
        public BigDecimal getAmount() { return amount; }
        public Instant getAssessedAt() { return assessedAt; }
        public boolean isPaid() { return paid; }
        void markPaid() { this.paid = true; }
    }

    public static final class Member extends Account {
        private final ReentrantLock lock = new ReentrantLock();
        private final Set<String> activeLoanIds = new HashSet<>();
        private final List<Fine> fines = new ArrayList<>();

        public Member(String accountId, String name, String email) {
            super(accountId, name, email);
        }

        ReentrantLock getLock() { return lock; }

        int getActiveLoanCountUnsafe() { return activeLoanIds.size(); }
        void addActiveLoanUnsafe(String loanId) { activeLoanIds.add(loanId); }
        void removeActiveLoanUnsafe(String loanId) { activeLoanIds.remove(loanId); }
        void addFineUnsafe(Fine fine) { fines.add(fine); }

        public BigDecimal getUnpaidFineTotal() {
            lock.lock();
            try {
                BigDecimal sum = BigDecimal.ZERO;
                for (Fine f : fines) {
                    if (!f.isPaid()) sum = sum.add(f.getAmount());
                }
                return sum.setScale(2, RoundingMode.HALF_UP);
            } finally {
                lock.unlock();
            }
        }

        public List<Fine> getFinesSnapshot() {
            lock.lock();
            try {
                return Collections.unmodifiableList(new ArrayList<>(fines));
            } finally {
                lock.unlock();
            }
        }

        public int getActiveLoanCount() {
            lock.lock();
            try { return activeLoanIds.size(); } finally { lock.unlock(); }
        }
    }

    public static final class Loan {
        private final String loanId;
        private final String barcode;
        private final String isbn;
        private final String memberId;
        private final Instant issuedAt;
        private final Instant dueAt;
        private volatile Instant returnedAt;
        private volatile Fine fine;

        public Loan(String loanId, String barcode, String isbn, String memberId, Instant issuedAt, Instant dueAt) {
            this.loanId = loanId;
            this.barcode = barcode;
            this.isbn = isbn;
            this.memberId = memberId;
            this.issuedAt = issuedAt;
            this.dueAt = dueAt;
        }

        public String getLoanId() { return loanId; }
        public String getBarcode() { return barcode; }
        public String getIsbn() { return isbn; }
        public String getMemberId() { return memberId; }
        public Instant getIssuedAt() { return issuedAt; }
        public Instant getDueAt() { return dueAt; }
        public Instant getReturnedAt() { return returnedAt; }
        void setReturnedAt(Instant returnedAt) { this.returnedAt = returnedAt; }
        public Fine getFine() { return fine; }
        void setFine(Fine fine) { this.fine = fine; }
    }

    public static final class Reservation {
        private final String reservationId;
        private final String isbn;
        private final String memberId;
        private final Instant createdAt;
        private volatile ReservationStatus status = ReservationStatus.WAITING;
        private volatile String assignedBarcode;

        public Reservation(String reservationId, String isbn, String memberId, Instant createdAt) {
            this.reservationId = reservationId;
            this.isbn = isbn;
            this.memberId = memberId;
            this.createdAt = createdAt;
        }

        public String getReservationId() { return reservationId; }
        public String getIsbn() { return isbn; }
        public String getMemberId() { return memberId; }
        public Instant getCreatedAt() { return createdAt; }
        public ReservationStatus getStatus() { return status; }
        void setStatus(ReservationStatus status) { this.status = status; }
        public String getAssignedBarcode() { return assignedBarcode; }
        void setAssignedBarcode(String barcode) { this.assignedBarcode = barcode; }
    }

    // ==================== Observer Pattern: Waitlist Notifications ====================

    public interface ReservationObserver {
        void onBookAvailable(Reservation reservation, Book book, BookItem copy);
    }

    public static final class InMemoryNotificationObserver implements ReservationObserver {
        private final List<String> notifications = Collections.synchronizedList(new ArrayList<>());

        @Override
        public void onBookAvailable(Reservation reservation, Book book, BookItem copy) {
            notifications.add("NOTIFY member=" + reservation.getMemberId()
                    + " book='" + book.getTitle() + "' copy=" + copy.getBarcode()
                    + " reservation=" + reservation.getReservationId());
        }

        public List<String> getNotifications() {
            synchronized (notifications) {
                return Collections.unmodifiableList(new ArrayList<>(notifications));
            }
        }
    }

    // ==================== Strategy Pattern: Fine Calculation ====================

    public interface FineCalculationStrategy {
        BigDecimal calculateFine(Instant dueAt, Instant returnedAt);
    }

    public static final class DailyFlatFineStrategy implements FineCalculationStrategy {
        private final BigDecimal ratePerDay;

        public DailyFlatFineStrategy(BigDecimal ratePerDay) {
            this.ratePerDay = Objects.requireNonNull(ratePerDay);
        }

        @Override
        public BigDecimal calculateFine(Instant dueAt, Instant returnedAt) {
            if (!returnedAt.isAfter(dueAt)) return BigDecimal.ZERO.setScale(2, RoundingMode.HALF_UP);
            long overdueHours = ChronoUnit.HOURS.between(dueAt, returnedAt);
            long overdueDays = Math.max(1L, (overdueHours + 23) / 24); // ceiling days
            return ratePerDay.multiply(BigDecimal.valueOf(overdueDays)).setScale(2, RoundingMode.HALF_UP);
        }
    }

    public static final class TieredFineStrategy implements FineCalculationStrategy {
        private final BigDecimal firstWeekDailyRate;
        private final BigDecimal extendedDailyRate;

        public TieredFineStrategy(BigDecimal firstWeekDailyRate, BigDecimal extendedDailyRate) {
            this.firstWeekDailyRate = Objects.requireNonNull(firstWeekDailyRate);
            this.extendedDailyRate = Objects.requireNonNull(extendedDailyRate);
        }

        @Override
        public BigDecimal calculateFine(Instant dueAt, Instant returnedAt) {
            if (!returnedAt.isAfter(dueAt)) return BigDecimal.ZERO.setScale(2, RoundingMode.HALF_UP);
            long overdueHours = ChronoUnit.HOURS.between(dueAt, returnedAt);
            long days = Math.max(1L, (overdueHours + 23) / 24);
            long tier1 = Math.min(7L, days);
            long tier2 = Math.max(0L, days - 7L);
            return firstWeekDailyRate.multiply(BigDecimal.valueOf(tier1))
                    .add(extendedDailyRate.multiply(BigDecimal.valueOf(tier2)))
                    .setScale(2, RoundingMode.HALF_UP);
        }
    }

    // ==================== Thread-Safe Catalog Search Index ====================

    public static final class CatalogIndex {
        private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
        private final Map<String, Book> byIsbn = new HashMap<>();
        private final Map<String, Set<String>> titleIndex = new HashMap<>();
        private final Map<String, Set<String>> authorIndex = new HashMap<>();
        private final Map<String, Set<String>> subjectIndex = new HashMap<>();

        public void indexBook(Book book) {
            rwLock.writeLock().lock();
            try {
                byIsbn.put(book.getIsbn(), book);
                indexTokens(titleIndex, book.getTitle(), book.getIsbn());
                indexTokens(authorIndex, book.getAuthor(), book.getIsbn());
                indexTokens(subjectIndex, book.getSubject(), book.getIsbn());
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public Book findByIsbn(String isbn) {
            rwLock.readLock().lock();
            try {
                return byIsbn.get(isbn);
            } finally {
                rwLock.readLock().unlock();
            }
        }

        public List<Book> searchByTitle(String query) {
            return searchIndex(titleIndex, query);
        }

        public List<Book> searchByAuthor(String query) {
            return searchIndex(authorIndex, query);
        }

        public List<Book> searchBySubject(String query) {
            return searchIndex(subjectIndex, query);
        }

        private void indexTokens(Map<String, Set<String>> index, String text, String isbn) {
            for (String token : text.toLowerCase().split("\\s+")) {
                if (!token.isBlank()) {
                    index.computeIfAbsent(token, k -> new HashSet<>()).add(isbn);
                }
            }
            index.computeIfAbsent(text.toLowerCase(), k -> new HashSet<>()).add(isbn);
        }

        private List<Book> searchIndex(Map<String, Set<String>> index, String query) {
            if (query == null || query.isBlank()) return Collections.emptyList();
            String q = query.toLowerCase().trim();
            rwLock.readLock().lock();
            try {
                Set<String> matchedIsbns = new HashSet<>();
                Set<String> exact = index.get(q);
                if (exact != null) matchedIsbns.addAll(exact);
                for (Map.Entry<String, Set<String>> entry : index.entrySet()) {
                    if (entry.getKey().contains(q)) {
                        matchedIsbns.addAll(entry.getValue());
                    }
                }
                List<Book> results = new ArrayList<>(matchedIsbns.size());
                for (String isbn : matchedIsbns) {
                    Book b = byIsbn.get(isbn);
                    if (b != null) results.add(b);
                }
                return results;
            } finally {
                rwLock.readLock().unlock();
            }
        }
    }

    // ==================== Library Management Service ====================

    public static final class LibraryService {
        private static final class WaitlistQueue {
            final ReentrantLock lock = new ReentrantLock();
            final Deque<Reservation> queue = new ArrayDeque<>();
        }

        private final Clock clock;
        private final int maxBooksPerMember;
        private final Duration maxLoanDuration;
        private volatile FineCalculationStrategy fineStrategy;

        private final CatalogIndex catalogIndex = new CatalogIndex();
        private final Map<String, BookItem> copiesByBarcode = new ConcurrentHashMap<>();
        private final Map<String, List<BookItem>> copiesByIsbn = new ConcurrentHashMap<>();
        private final Map<String, Member> members = new ConcurrentHashMap<>();
        private final Map<String, Librarian> librarians = new ConcurrentHashMap<>();
        private final Map<String, Loan> loans = new ConcurrentHashMap<>();
        private final Map<String, WaitlistQueue> waitlists = new ConcurrentHashMap<>();
        private final List<ReservationObserver> observers = Collections.synchronizedList(new ArrayList<>());

        public LibraryService(Clock clock, int maxBooksPerMember, Duration maxLoanDuration,
                              FineCalculationStrategy fineStrategy) {
            this.clock = Objects.requireNonNull(clock);
            if (maxBooksPerMember <= 0) throw new IllegalArgumentException("maxBooksPerMember > 0");
            this.maxBooksPerMember = maxBooksPerMember;
            this.maxLoanDuration = Objects.requireNonNull(maxLoanDuration);
            this.fineStrategy = Objects.requireNonNull(fineStrategy);
        }

        public void setFineStrategy(FineCalculationStrategy fineStrategy) {
            this.fineStrategy = Objects.requireNonNull(fineStrategy);
        }

        public void addReservationObserver(ReservationObserver observer) {
            observers.add(Objects.requireNonNull(observer));
        }

        public void registerMember(Member member) {
            members.put(member.getAccountId(), member);
        }

        public void registerLibrarian(Librarian librarian) {
            librarians.put(librarian.getAccountId(), librarian);
        }

        public void addBookCopy(Librarian librarian, Book book, String barcode, Rack rack) {
            if (!librarians.containsKey(librarian.getAccountId())) {
                throw new LibraryException("Unauthorized librarian: " + librarian.getAccountId());
            }
            catalogIndex.indexBook(book);
            BookItem copy = new BookItem(barcode, book, rack);
            if (copiesByBarcode.putIfAbsent(barcode, copy) != null) {
                throw new LibraryException("Duplicate barcode: " + barcode);
            }
            copiesByIsbn.computeIfAbsent(book.getIsbn(), k -> Collections.synchronizedList(new ArrayList<>()))
                    .add(copy);
        }

        public CatalogIndex getCatalog() { return catalogIndex; }

        /**
         * Lock order: BookItem.lock -> Member.lock -> Waitlist.lock
         * Guarantees zero double-checkout of the same physical BookItem and deadlock freedom.
         */
        public Loan checkoutBookItem(String memberId, String barcode) {
            Member member = members.get(memberId);
            if (member == null) throw new LibraryException("Member not found: " + memberId);
            BookItem copy = copiesByBarcode.get(barcode);
            if (copy == null) throw new LibraryException("BookItem not found: " + barcode);

            copy.getLock().lock();
            try {
                member.getLock().lock();
                try {
                    if (member.getUnpaidFineTotal().compareTo(BigDecimal.ZERO) > 0) {
                        throw new LibraryException("Member has unpaid fines: " + member.getUnpaidFineTotal());
                    }
                    if (member.getActiveLoanCountUnsafe() >= maxBooksPerMember) {
                        throw new BorrowingLimitExceededException(
                                "Member " + memberId + " reached max active loans (" + maxBooksPerMember + ")");
                    }

                    BookItemStatus st = copy.getStatusUnsafe();
                    if (st == BookItemStatus.AVAILABLE) {
                        // ok
                    } else if (st == BookItemStatus.RESERVED) {
                        if (!memberId.equals(copy.getReservedForMemberIdUnsafe())) {
                            throw new CopyUnavailableException("Copy " + barcode + " is reserved for another member");
                        }
                        // Fulfill the READY_FOR_PICKUP reservation in waitlist if tracked
                        WaitlistQueue wq = waitlists.get(copy.getBook().getIsbn());
                        if (wq != null) {
                            wq.lock.lock();
                            try {
                                for (Reservation r : wq.queue) {
                                    if (r.getStatus() == ReservationStatus.READY_FOR_PICKUP
                                            && barcode.equals(r.getAssignedBarcode())) {
                                        r.setStatus(ReservationStatus.FULFILLED);
                                        wq.queue.remove(r);
                                        break;
                                    }
                                }
                            } finally {
                                wq.lock.unlock();
                            }
                        }
                        copy.setReservedForMemberIdUnsafe(null);
                    } else {
                        throw new CopyUnavailableException("Copy " + barcode + " is not available (status=" + st + ")");
                    }

                    Instant now = clock.instant();
                    String loanId = "LOAN-" + UUID.randomUUID().toString().substring(0, 8);
                    Loan loan = new Loan(loanId, barcode, copy.getBook().getIsbn(),
                            memberId, now, now.plus(maxLoanDuration));
                    loans.put(loanId, loan);

                    copy.setStatusUnsafe(BookItemStatus.LOANED);
                    copy.setCurrentLoanIdUnsafe(loanId);
                    member.addActiveLoanUnsafe(loanId);
                    return loan;
                } finally {
                    member.getLock().unlock();
                }
            } finally {
                copy.getLock().unlock();
            }
        }

        /**
         * Returns a physical BookItem, assesses any overdue fine, and assigns the copy
         * to the next waiting Reservation (if any) while notifying ReservationObservers.
         * Lock order: BookItem.lock -> Member.lock -> Waitlist.lock.
         */
        public Loan returnBookItem(String barcode) {
            BookItem copy = copiesByBarcode.get(barcode);
            if (copy == null) throw new LibraryException("BookItem not found: " + barcode);

            Reservation notifiedReservation = null;

            copy.getLock().lock();
            try {
                if (copy.getStatusUnsafe() != BookItemStatus.LOANED || copy.getCurrentLoanIdUnsafe() == null) {
                    throw new LibraryException("Copy " + barcode + " is not currently loaned");
                }
                Loan loan = loans.get(copy.getCurrentLoanIdUnsafe());
                Member member = members.get(loan.getMemberId());
                Instant now = clock.instant();

                member.getLock().lock();
                try {
                    loan.setReturnedAt(now);
                    member.removeActiveLoanUnsafe(loan.getLoanId());
                    BigDecimal fineAmt = fineStrategy.calculateFine(loan.getDueAt(), now);
                    if (fineAmt.compareTo(BigDecimal.ZERO) > 0) {
                        Fine fine = new Fine("FINE-" + UUID.randomUUID().toString().substring(0, 8),
                                member.getAccountId(), loan.getLoanId(), fineAmt, now);
                        loan.setFine(fine);
                        member.addFineUnsafe(fine);
                    }
                } finally {
                    member.getLock().unlock();
                }

                copy.setCurrentLoanIdUnsafe(null);

                // Check waitlist for this ISBN
                WaitlistQueue wq = waitlists.get(copy.getBook().getIsbn());
                if (wq != null) {
                    wq.lock.lock();
                    try {
                        for (Reservation r : wq.queue) {
                            if (r.getStatus() == ReservationStatus.WAITING) {
                                r.setStatus(ReservationStatus.READY_FOR_PICKUP);
                                r.setAssignedBarcode(barcode);
                                copy.setStatusUnsafe(BookItemStatus.RESERVED);
                                copy.setReservedForMemberIdUnsafe(r.getMemberId());
                                notifiedReservation = r;
                                break;
                            }
                        }
                    } finally {
                        wq.lock.unlock();
                    }
                }

                if (notifiedReservation == null) {
                    copy.setStatusUnsafe(BookItemStatus.AVAILABLE);
                }

                // Notify observers outside inner locks? Copy lock still protects status,
                // or notify immediately after releasing locks!
                if (notifiedReservation != null) {
                    Reservation finalRes = notifiedReservation;
                    List<ReservationObserver> obsSnapshot;
                    synchronized (observers) {
                        obsSnapshot = new ArrayList<>(observers);
                    }
                    for (ReservationObserver obs : obsSnapshot) {
                        obs.onBookAvailable(finalRes, copy.getBook(), copy);
                    }
                }
                return loan;
            } finally {
                copy.getLock().unlock();
            }
        }

        public Reservation reserveBook(String memberId, String isbn) {
            Member member = members.get(memberId);
            if (member == null) throw new LibraryException("Member not found: " + memberId);
            if (catalogIndex.findByIsbn(isbn) == null) throw new LibraryException("ISBN not in catalog: " + isbn);

            List<BookItem> copies = copiesByIsbn.getOrDefault(isbn, Collections.emptyList());
            for (BookItem c : copies) {
                if (c.getStatus() == BookItemStatus.AVAILABLE) {
                    throw new LibraryException("Available copy exists (" + c.getBarcode() + "); checkout directly instead of reserving");
                }
            }

            WaitlistQueue wq = waitlists.computeIfAbsent(isbn, k -> new WaitlistQueue());
            wq.lock.lock();
            try {
                for (Reservation r : wq.queue) {
                    if (r.getMemberId().equals(memberId)
                            && (r.getStatus() == ReservationStatus.WAITING || r.getStatus() == ReservationStatus.READY_FOR_PICKUP)) {
                        throw new LibraryException("Member already has an active reservation for ISBN " + isbn);
                    }
                }
                Reservation res = new Reservation("RES-" + UUID.randomUUID().toString().substring(0, 8),
                        isbn, memberId, clock.instant());
                wq.queue.addLast(res);
                return res;
            } finally {
                wq.lock.unlock();
            }
        }

        public void payAllFines(String memberId) {
            Member member = members.get(memberId);
            if (member == null) throw new LibraryException("Member not found: " + memberId);
            member.getLock().lock();
            try {
                for (Fine f : member.getFinesSnapshot()) {
                    f.markPaid();
                }
            } finally {
                member.getLock().unlock();
            }
        }
    }

    // ==================== Test Infrastructure & Self-Test Suite ====================

    static final class MutableClock extends Clock {
        private Instant instant;
        MutableClock(Instant initial) { this.instant = initial; }
        void advanceDays(long days) { this.instant = this.instant.plus(days, ChronoUnit.DAYS); }
        @Override public java.time.ZoneId getZone() { return java.time.ZoneOffset.UTC; }
        @Override public Clock withZone(java.time.ZoneId zone) { return this; }
        @Override public Instant instant() { return instant; }
    }

    private static void check(boolean cond, String msg) {
        if (!cond) throw new AssertionError("CHECK FAILED: " + msg);
    }

    public static void main(String[] args) throws Exception {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-01T10:00:00Z"));
        LibraryService lib = new LibraryService(
                clock, 2, Duration.ofDays(14), new DailyFlatFineStrategy(new BigDecimal("1.50")));

        InMemoryNotificationObserver notifier = new InMemoryNotificationObserver();
        lib.addReservationObserver(notifier);

        Librarian admin = new Librarian("L1", "Clara", "clara@lib.org");
        lib.registerLibrarian(admin);

        Member m1 = new Member("M1", "Alice", "alice@x.com");
        Member m2 = new Member("M2", "Bob", "bob@x.com");
        Member m3 = new Member("M3", "Charlie", "charlie@x.com");
        lib.registerMember(m1);
        lib.registerMember(m2);
        lib.registerMember(m3);

        Book ddia = new Book("978-1449373320", "Designing Data-Intensive Applications", "Martin Kleppmann", "Distributed Systems");
        Book cleanCode = new Book("978-0132350884", "Clean Code", "Robert Martin", "Software Engineering");
        Book effectiveJava = new Book("978-0134685991", "Effective Java", "Joshua Bloch", "Java");

        Rack r1 = new Rack("R1", "Floor1-Aisle2");
        lib.addBookCopy(admin, ddia, "BC-DDIA-1", r1);
        lib.addBookCopy(admin, cleanCode, "BC-CC-1", r1);
        lib.addBookCopy(admin, effectiveJava, "BC-EJ-1", r1);

        // 1. Catalog search index tests
        check(lib.getCatalog().searchByTitle("intensive").size() == 1, "Search by title token");
        check(lib.getCatalog().searchByAuthor("kleppmann").size() == 1, "Search by author");
        check(lib.getCatalog().searchBySubject("distributed").size() == 1, "Search by subject");
        check(lib.getCatalog().findByIsbn("978-0132350884").getTitle().equals("Clean Code"), "Lookup by ISBN");

        // 2. Checkout, waitlist reservation, return & observer notification
        Loan l1 = lib.checkoutBookItem("M1", "BC-DDIA-1");
        check(l1.getMemberId().equals("M1"), "M1 checked out BC-DDIA-1");

        // M2 tries to checkout same physical copy -> CopyUnavailableException
        boolean doubleCheckoutBlocked = false;
        try {
            lib.checkoutBookItem("M2", "BC-DDIA-1");
        } catch (CopyUnavailableException e) {
            doubleCheckoutBlocked = true;
        }
        check(doubleCheckoutBlocked, "Cannot double-checkout same physical copy");

        // M2 reserves ISBN while all copies loaned out
        Reservation resM2 = lib.reserveBook("M2", ddia.getIsbn());
        check(resM2.getStatus() == ReservationStatus.WAITING, "M2 reservation should be WAITING");

        // Advance clock by 16 days (2 days overdue beyond 14-day loan) -> return triggers fine + observer notification
        clock.advanceDays(16);
        Loan returned = lib.returnBookItem("BC-DDIA-1");
        check(returned.getFine() != null && returned.getFine().getAmount().compareTo(new BigDecimal("3.00")) == 0,
                "2 days * $1.50 = $3.00 fine");
        check(m1.getUnpaidFineTotal().compareTo(new BigDecimal("3.00")) == 0, "M1 has $3.00 unpaid fine");
        check(resM2.getStatus() == ReservationStatus.READY_FOR_PICKUP, "Reservation transitioned to READY_FOR_PICKUP");
        check(notifier.getNotifications().size() == 1, "Observer notified M2 on book return");

        // M1 blocked from borrowing while having unpaid fines
        boolean fineBlocked = false;
        try {
            lib.checkoutBookItem("M1", "BC-CC-1");
        } catch (LibraryException e) {
            fineBlocked = true;
        }
        check(fineBlocked, "Member with unpaid fines cannot checkout");
        lib.payAllFines("M1");
        check(m1.getUnpaidFineTotal().compareTo(BigDecimal.ZERO) == 0, "Fines cleared after payment");

        // M3 cannot hijack M2's RESERVED copy; M2 CAN check it out
        boolean hijackBlocked = false;
        try {
            lib.checkoutBookItem("M3", "BC-DDIA-1");
        } catch (CopyUnavailableException e) {
            hijackBlocked = true;
        }
        check(hijackBlocked, "M3 cannot checkout copy reserved for M2");
        lib.checkoutBookItem("M2", "BC-DDIA-1");
        check(resM2.getStatus() == ReservationStatus.FULFILLED, "Reservation FULFILLED once M2 checks out");

        // 3. Borrowing limit enforcement (max 2 active loans)
        lib.checkoutBookItem("M1", "BC-CC-1");
        lib.checkoutBookItem("M1", "BC-EJ-1");
        lib.addBookCopy(admin, effectiveJava, "BC-EJ-2", r1);
        boolean limitBlocked = false;
        try {
            lib.checkoutBookItem("M1", "BC-EJ-2");
        } catch (BorrowingLimitExceededException e) {
            limitBlocked = true;
        }
        check(limitBlocked, "Exceeding maxBooksPerMember (2) must throw BorrowingLimitExceededException");

        // 4. Strategy swap test: TieredFineStrategy (first 7 days $1/day, then $5/day)
        lib.setFineStrategy(new TieredFineStrategy(new BigDecimal("1.00"), new BigDecimal("5.00")));
        clock.advanceDays(24); // 10 days overdue beyond 14-day limit -> 7*1 + 3*5 = 22.00
        Loan tieredReturn = lib.returnBookItem("BC-CC-1");
        check(tieredReturn.getFine().getAmount().compareTo(new BigDecimal("22.00")) == 0,
                "Tiered fine expected 22.00, got " + tieredReturn.getFine().getAmount());

        // 5. Concurrency stress test: 20 threads race to checkout the SAME single physical copy
        lib.addBookCopy(admin, cleanCode, "BC-RACE-1", r1);
        int racers = 20;
        ExecutorService pool = Executors.newFixedThreadPool(racers);
        CountDownLatch gate = new CountDownLatch(1);
        AtomicInteger winners = new AtomicInteger(0);
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < racers; i++) {
            String mid = "RACE-M-" + i;
            lib.registerMember(new Member(mid, mid, mid + "@x.com"));
            futures.add(pool.submit(() -> {
                gate.await();
                try {
                    lib.checkoutBookItem(mid, "BC-RACE-1");
                    winners.incrementAndGet();
                } catch (CopyUnavailableException ignored) {
                }
                return null;
            }));
        }
        gate.countDown();
        pool.shutdown();
        check(pool.awaitTermination(10, TimeUnit.SECONDS), "Library concurrency pool must terminate");
        for (Future<?> f : futures) f.get();
        check(winners.get() == 1, "Exactly ONE thread may checkout BC-RACE-1, got " + winners.get());

        System.out.println("LibraryManagementSystem: ALL TESTS PASSED");
    }
}
