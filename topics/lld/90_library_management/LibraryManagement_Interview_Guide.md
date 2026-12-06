# 90. Design a Library Management System — Complete LLD Interview Guide

> **Priority:** P2 | **Key Concepts:** Entity Modeling (`Book` vs `BookItem`), Catalog Indexing, Borrowing Limits, Observer (Waitlist Notifications), Strategy (Fine Calculation), Deadlock-Free Lock Hierarchy  
> **Code:** [LibraryManagementSystem.java](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/90_library_management/LibraryManagementSystem.java)

---

## 1. Interview Clarifying Questions & Requirements

### Questions to Ask in the First 5 Minutes
1. **Book vs Physical Copy:** Can a library own multiple physical copies of the same ISBN? *(Yes: `Book` is bibliographic metadata; `BookItem` is a barcoded physical copy placed on a `Rack`.)*
2. **Borrowing Limits & Loan Period:** Is there a max active books limit per member (e.g., 5 books) and max loan days (e.g., 14 days)? *(Yes.)*
3. **Reservations / Waitlist:** What happens if all copies of an ISBN are checked out? *(Members join a FIFO waitlist; when a copy is returned, the next waiting member is notified and the copy becomes `RESERVED` for them.)*
4. **Fines:** How are overdue fines computed? *(Pluggable `FineCalculationStrategy`: daily flat rate vs tiered late fees.)*
5. **Concurrency:** Can two members concurrently try to borrow the last copy (`BookItem`)? *(Yes—only one must succeed; the other must receive `CopyUnavailableException`.)*

---

## 2. Core Entities & Class Diagram

```mermaid
classDiagram
    class Book {
        -String isbn
        -String title
        -String author
        -String subject
    }

    class BookItem {
        -String barcode
        -BookItemStatus status
        -String currentLoanId
        -String reservedForMemberId
        -ReentrantLock lock
    }

    class Rack {
        -String rackId
        -String locationCode
    }

    class Account {
        <<abstract>>
        -String accountId
        -String name
    }

    class Member {
        -int maxBorrowLimit
        -Set~String~ activeLoanIds
        -List~Fine~ fines
        -ReentrantLock lock
    }

    class Librarian

    class Loan {
        -String loanId
        -String barcode
        -String memberId
        -Instant issuedAt
        -Instant dueDate
        -Instant returnedAt
    }

    class CatalogIndex {
        -ReentrantReadWriteLock rwLock
        +searchByTitle(String) List~Book~
        +searchByAuthor(String) List~Book~
        +searchBySubject(String) List~Book~
        +findByIsbn(String) Book
    }

    class FineCalculationStrategy {
        <<interface>>
        +calculateFine(long overdueDays) BigDecimal
    }

    class ReservationObserver {
        <<interface>>
        +onBookAvailable(Reservation, BookItem)
    }

    Book "1" o-- "*" BookItem
    Rack "1" o-- "*" BookItem
    Account <|-- Member
    Account <|-- Librarian
    Member "1" -- "*" Loan
    LibraryService --> CatalogIndex
    LibraryService --> FineCalculationStrategy
    LibraryService --> ReservationObserver
```

---

## 3. SOLID Principles & Design Patterns Applied

1. **Separating `Book` (Metadata) from `BookItem` (Physical Asset):**
   - Prevents duplicating title/author/subject across 20 copies and allows tracking per-copy `Rack` location and `BookItemStatus` (`AVAILABLE`, `LOANED`, `RESERVED`, `LOST`).
2. **Observer Pattern (`ReservationObserver`):**
   - `LibraryService` notifies registered observers (`InMemoryNotificationObserver`) when a returned copy fulfills the head of a waitlist without coupling checkout/return logic to email/SMS transport.
3. **Strategy Pattern (`FineCalculationStrategy`):**
   - `DailyFlatFineStrategy` vs `TieredFineStrategy` can be swapped at runtime without changing `returnBookItem()`.
4. **ReadWriteLock Indexing (`CatalogIndex`):**
   - Maintains inverted indexes (`byTitle`, `byAuthor`, `bySubject`, `byIsbn`) protected by `ReentrantReadWriteLock` so concurrent catalog searches proceed in parallel while librarian additions acquire the write lock.

---

## 4. Concurrency, Deadlock Prevention & Edge Cases

- **Double-Checkout Race:** Two members try to check out the same `BookItem` barcode simultaneously. Each `BookItem` holds a dedicated `ReentrantLock`; only one acquires the copy in `AVAILABLE` (or `RESERVED` for that member) state.
- **Strict Lock Hierarchy (Deadlock Prevention):**
  - Operations touching multiple entities always acquire locks in the canonical order:
    `BookItem.lock -> Member.lock -> WaitlistQueue.lock`
  - Because no code path acquires `Member.lock` before `BookItem.lock`, circular wait is impossible.
- **Reserved Copy Hijack Guard:** When a copy is returned while a waitlist exists, `BookItem` transitions directly to `RESERVED` for the head waiting member (never `AVAILABLE`), so a walk-in borrower cannot steal a waitlisted copy.
- **Idempotency & Lost/Damaged Copies:** Returning an already-returned loan is rejected safely; `BookItemStatus.LOST` excludes copies from available circulation.

---

## 5. Complexity & Interview Rapid-Fire Q&A

- **Catalog Search (`byIsbn`):** $O(1)$ | **Token/Keyword Search (`title`/`author`/`subject`):** $O(K)$ matching books under shared read lock.
- **Checkout / Return:** $O(1)$ per copy + $O(1)$ FIFO waitlist pop.

**Q1: Why `BookItem` per-copy lock instead of a global `LibraryService` lock?**  
*A:* A global lock serializes borrowing Book A and Book B unnecessarily. Per-copy + per-member locks allow thousands of concurrent checkouts across different books and members.

**Q2: What if a reserved member doesn't pick up their book within 48 hours?**  
*A:* Add a `Reservation.expiresAt` timestamp and a periodic reaper / lazy check on `checkout`: if expired, mark reservation `CANCELLED` and offer the copy to the next member in the `WaitlistQueue`.

---

## 6. How to Compile & Run

```bash
javac -d /tmp/lld_90 lld/90_library_management/LibraryManagementSystem.java
java -cp /tmp/lld_90 LibraryManagementSystem
```
