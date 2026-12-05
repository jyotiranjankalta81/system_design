# BookMyShow / Ticketmaster (Seat Locking & Concurrency) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can lead a 45-minute System Design interview for a **BookMyShow / Ticketmaster Event Ticketing System** from scratch—covering **HLD**, **Seat-Map Concurrency & Zero Double-Booking**, **Distributed Seat Locking (`Redis` vs `SQL FOR UPDATE SKIP LOCKED` vs `OCC`)**, **Virtual Waiting Room for Stadium Concerts**, **Real-Time Seat Map Updates**, and **clean LLD**—without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Framing** | Functional (`browse events/venues`, `view seat map`, `lock seats for 10m`, `pay & issue ticket`, `release/expire`), Non-functional (**zero double-booking**, strong CP consistency on seat state, `< 100 ms` seat map read, high burst tolerance for Taylor Swift / IPL drops), **Assigned Seating vs GA**. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `50k` shows/events/day, `200`–`80,000` seats/venue, `100M` seat rows (`~15 GB` active DB), Read-to-Write ratio (`100:1`), Stadium Drop burst (`1M` users -> Virtual Queue -> `5,000` seat-locks/sec). |
| **09–13 min** | **3. API Design & Data Model** | APIs (`GET /shows/{id}/seats`, `POST /shows/{id}/hold`, `POST /bookings/{id}/confirm`, `DELETE /bookings/{id}`), `show_seats` table (`status`, `hold_id`, `hold_expires_at`, `version`), `bookings` table. |
| **13–19 min** | **4. High-Level Architecture** | CDN + Event Metadata Service, Virtual Waiting Room (for mega-events), Booking Service (Seat Lock Engine), Redis Cache / PubSub (live seat map), Payment Gateway, Ticket/QR Generator + Kafka. |
| **19–27 min** | **5. Deep Dive #1: Seat Locking & Concurrency Control** | The **Two-Users-Click-Seat-A12-Together** race, **DB Conditional Update / Optimistic Lock** vs **Pessimistic (`FOR UPDATE NOWAIT`)** vs **Redis Distributed Lease + DB Truth**, **All-or-Nothing Multi-Seat Locking** (deadlock prevention via sorted `seat_id`s). |
| **27–35 min** | **6. Deep Dive #2: Real-Time Seat Maps, Waiting Room & Contiguous Best-Available** | Why polling SQL for `80,000` seats melts DB (`Bitmap` / Redis Hash + SSE/WebSocket diff push), **Virtual Waiting Room** (FIFO admission for 80k-seat stadium drops), **"Best N Contiguous Seats" algorithm**. |
| **35–38 min** | **7. Deep Dive #3: Booking Lifecycle, Timeout Expiry & Refunds** | 10-min Hold Timer (`Delay Queue` + `DB Reaper`), race between **Payment Callback** and **10-min Hold Expiry**, preventing a user from hoarding 10 holds simultaneously, idempotent ticket generation. |
| **38–43 min** | **8. LLD (Low-Level Design)** | Class diagram, `ShowSeat`, `SeatLockManager` (Redis-style TTL hold + DB CAS commit), `ContiguousSeatFinder` (Strategy), `BookingService` (state machine + max-active-holds cap + payment race guard). |
| **43–45 min** | **9. Edge Cases & Rapid-Fire Q&A** | Payment succeeds 1s AFTER seat lock expired, user opens 5 tabs to lock 30 seats, venue layout vs show instance, Redis lock expires while DB still thinks held, orphan holds on app crash. |

---

## 1. Requirements & Core Framing (00–05 min)

### Functional Requirements (FR)
1. **Discovery & Show Listings:** Search movies/concerts/sports by city, date, venue, and genre.
2. **Interactive Seat Map:** View real-time seat availability (`AVAILABLE`, `HELD`, `BOOKED`) grouped by tier/section (`VIP`, `Gold`, `Silver`) and pricing.
3. **Seat Selection & Temporary Hold (`Lock`):** User selects specific seats (e.g., `[E4, E5, E6]`) — OR asks for "Best 3 Contiguous Seats" — and holds them exclusively for **`10 minutes`** while paying.
4. **Payment & Ticket Confirmation:** On payment success, atomically transition seats `HELD -> BOOKED` and issue a signed QR ticket; on cancel or 10-minute timeout, transition `HELD -> AVAILABLE`.

### Non-Functional Requirements (NFR)
1. **Zero Double-Booking (Absolute CP Invariant):** Two users MUST NEVER hold or book the same `(show_id, seat_id)` concurrently!
2. **All-or-Nothing Group Booking:** Selecting 4 seats must lock **all 4** or **none**—never leave a user paying for 2 of 4 seats.
3. **Mega-Event Spike Tolerance:** Handle normal cinema traffic (`~1k QPS`) AND Ticketmaster-style stadium drops (`500k–1M` users rushing `80,000` seats at 10:00 AM).
4. **Low-Latency Seat Map Reads (`< 100 ms`):** Seat map UI must stay snappy even when thousands of users view the same show simultaneously.

> **Interview Tip — Distinguish the Two Tiers of Scale Early:**
> *"BookMyShow has two very different traffic regimes: **(1) Normal Cinema Shows** (300 seats, moderate concurrency—a sharded Relational DB with conditional updates or Redis locks handles this easily), and **(2) Mega-Concert Drops** (80,000 seats, 1M concurrent fans—requires a Virtual Waiting Room in front of the seat map + Redis bitmap caching + Section-level admission so the seat map doesn't collapse!)."*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

1. **Data Sizing (`show_seats`):**
   - `50,000` active shows/events across cities $\times$ avg `500` seats/show (with a few 80k stadiums) $\approx \mathbf{25\text{M–50M}}$ active `show_seat` rows.
   - `~150 bytes/row` $\implies 50\text{M} \times 150\text{ B} \approx \mathbf{7.5\text{ GB}}$ (+ indexes $\approx 20\text{ GB}$).
   - *Takeaway:* Easily fits in RAM/NVMe on a **sharded PostgreSQL cluster** partitioned by `show_id` (all seats for one show live on the **same DB shard**, making multi-seat transactions **single-shard ACID**!).
2. **Traffic & Seat Map Caching:**
   - Peak `50,000` seat-map views/sec. Fetching 1,000 rows from SQL at `50k QPS` = `50M rows/sec` $\to$ **DB melts!**
   - **Fix:** Cache the entire show's seat status array in **Redis** (`500 seats * 1 byte = 500 B` per cinema, or `80 KB` per stadium) $\implies$ `50k QPS * 1 KB = 50 MB/s` (trivial for Redis + CDN/SSE!).

---

## 3. API Design & Data Model (09–13 min)

### Core REST APIs

```http
GET /v1/shows/{show_id}/seats?section_id=SEC_A
  -> 200 { show_id, version: 421, seats: [{ seat_id, row, col, tier, price_cents, status: "AVAILABLE|HELD|BOOKED" }] }

POST /v1/shows/{show_id}/holds   (Header: Idempotency-Key: uuid)
  Body: { user_id, seat_ids: ["E4", "E5", "E6"] }
  -> 201 { booking_id, status: "HELD", seat_ids: ["E4","E5","E6"], expires_at_ms, total_cents }
  # 409 CONFLICT { unavailable_seats: ["E5"] }

POST /v1/bookings/{booking_id}/confirm   (Header: Idempotency-Key: uuid)
  Body: { payment_tx_id }
  -> 200 { booking_id, status: "CONFIRMED", qr_tokens: [...] }
  # 410 GONE if hold expired before confirm!

DELETE /v1/bookings/{booking_id}
  -> 200 { booking_id, status: "RELEASED" }
```

### Core Relational Schema (Partitioned by `show_id`)

```sql
-- Static Venue Template (reused across thousands of shows!)
CREATE TABLE venue_seats (
    venue_id   VARCHAR(32),
    seat_id    VARCHAR(16),
    section    VARCHAR(16),
    row_label  VARCHAR(8),
    col_num    INT,
    PRIMARY KEY (venue_id, seat_id)
);

-- Per-Show Seat State (Sharded by show_id -> single-shard ACID for multi-seat locks!)
CREATE TABLE show_seats (
    show_id         VARCHAR(64) NOT NULL,
    seat_id         VARCHAR(16) NOT NULL,
    status          VARCHAR(16) NOT NULL, -- AVAILABLE | HELD | BOOKED
    booking_id      VARCHAR(64) NULL,
    hold_expires_ms BIGINT NULL,
    price_cents     INT NOT NULL,
    version         INT NOT NULL DEFAULT 1,
    PRIMARY KEY (show_id, seat_id)
);

CREATE TABLE bookings (
    booking_id      VARCHAR(64) PRIMARY KEY,
    show_id         VARCHAR(64) NOT NULL,
    user_id         VARCHAR(64) NOT NULL,
    idempotency_key VARCHAR(64) UNIQUE NOT NULL,
    status          VARCHAR(16) NOT NULL, -- HELD | CONFIRMED | RELEASED | EXPIRED
    seat_ids        TEXT[] NOT NULL,
    expires_at_ms   BIGINT NOT NULL,
    total_cents     INT NOT NULL
);
```

---

## 4. High-Level Architecture (13–19 min)

```mermaid
flowchart TB
    Users["Web / Mobile Fans"] --> Edge["API Gateway + Bot WAF"]
    Edge -->|"Mega-Events"| VWR["Virtual Waiting Room<br/>(Redis FIFO Queue + Admitted Token)"]
    Edge -->|"Normal Shows"| ReadSvc["Seat Map Read Service"]
    VWR -->|"Admitted Users"| ReadSvc

    ReadSvc -->|"Fast Read (Bitmap / Hash)"| RedisMap[("Redis Seat Map Cache<br/>+ Pub/Sub Diffs")]
    ReadSvc -->|"Live Push (SSE/WS)"| Users

    Edge -->|"Hold / Confirm / Cancel"| BookSvc["Booking & Seat-Lock Service<br/>(Routed by show_id)"]
    BookSvc <-->|"Single-Shard ACID TX"| ShowDB[("Sharded Show DB<br/>(Partitioned by show_id)")]
    BookSvc -->|"Fast Lease / Cache Sync"| RedisMap
    BookSvc --> PayGW["Payment Gateway"]
    BookSvc -->|"Outbox -> Kafka"| Kafka[("Kafka")]
    Kafka --> TicketSvc["Ticket / QR + Email Service"]
    DelayQ["Hold Expiry Reaper / Delay Queue"] -->|"10m TTL Check"| BookSvc
```

### Seat Hold -> Payment -> Confirm / Expiry Sequence

```mermaid
sequenceDiagram
    participant U1 as User A
    participant U2 as User B
    participant BS as Booking Service
    participant DB as Show DB (Shard for show_id)
    participant R as Redis Seat Map + PubSub

    par Concurrent Hold Attempts on Seat E5
        U1->>BS: Hold(show=S1, seats=[E4, E5])
        U2->>BS: Hold(show=S1, seats=[E5, E6])
    end

    BS->>DB: TX1 (Sorted [E4, E5]): UPDATE show_seats SET status='HELD', booking_id='B1', expires=t+10m<br/>WHERE show_id='S1' AND seat_id IN ('E4','E5') AND (status='AVAILABLE' OR (status='HELD' AND expires < now))
    Note over DB: Row lock on E5 grants to TX1 (2 rows updated == 2 -> COMMIT!)
    DB-->>BS: TX1 COMMITTED
    BS->>R: Update Redis seats [E4,E5]=HELD + Publish Diff

    DB-->>BS: TX2 updates only 1 of 2 rows (E5 already HELD!) -> ROLLBACK E6!
    BS-->>U2: 409 CONFLICT (Seat E5 unavailable)
    BS-->>U1: 201 HELD (booking_id=B1, ttl=10m)
```

---

## 5. Deep Dive #1: Seat Locking & Concurrency Control (19–27 min)

### 5.1 Comparing Seat-Locking Mechanisms (Pick the Winner!)

1. **Option A: Redis `SET NX PX` Only (Fast, Risky):**
   - Lock `seat:{show_id}:{seat_id}` in Redis with `TTL = 10m`.
   - *Flaw:* If you lock `[E4, E5, E6]`, `E4` & `E5` succeed and `E6` fails $\to$ manual rollback needed. Worse, if Redis primary crashes with async replication, a replica promotes *without* the lock $\to$ **double booking!**
2. **Option B: DB Pessimistic Lock (`SELECT ... FOR UPDATE NOWAIT`):**
   - Locks rows explicitly, checks status, updates, commits.
   - *Advantage:* Fails immediately (`NOWAIT`) instead of queuing 1,000 threads behind one slow lock; zero deadlocks if `seat_id`s are sorted!
3. **Option C: Single-Query Conditional Atomic Update in Sharded DB + Redis Cache (Recommended!):**
   ```sql
   UPDATE show_seats
   SET status = 'HELD', booking_id = :bid, hold_expires_ms = :exp, version = version + 1
   WHERE show_id = :sid
     AND seat_id = ANY(:sorted_seat_ids)
     AND (status = 'AVAILABLE' OR (status = 'HELD' AND hold_expires_ms < :now));
   -- Check affected_rows == len(sorted_seat_ids)! If < len, ROLLBACK!
   ```
   - **Why this is magical in an interview:**
     1. **Lazy Expiry Built-In:** Notice `OR (status = 'HELD' AND hold_expires_ms < :now)`! Even if the background reaper is 2 seconds late, a new buyer can **immediately** claim an expired seat atomically!
     2. **All-or-Nothing Atomicity:** Single-shard SQL transaction rolls back E4 if E5 wasn't updated.
     3. **Zero Deadlocks:** Passing `:sorted_seat_ids` acquires row locks in deterministic ascending order.
     4. **Redis sits in front as a fast read-cache + optional pre-filter** (rejecting obviously `BOOKED` seats before hitting SQL), while **SQL holds the absolute source of truth**!

---

## 6. Deep Dive #2: Real-Time Seat Maps, Waiting Room & Contiguous Search (27–35 min)

### 6.1 Real-Time Seat Map Caching (Why 80,000 Seats Don't Melt DB)
- A Taylor Swift concert has `80,000` seats across 40 sections.
- **Optimization #1 (Two-Level Map):** Load **Section Availability Summary** first (`Section 101: 420 seats left, $150`) from Redis Hash; only fetch individual seats for the **one section** the user zooms into (`~1,000` seats)!
- **Optimization #2 (Compact Representation + Live Diffs):**
  - Store section seat statuses in Redis Hash (`HGETALL show:S1:sec:101`) or bit-packed byte array (`2 bits/seat`: `00=Avail, 01=Held, 10=Booked` $\implies$ `80,000` seats = **`20 KB` total**!).
  - When `BookingService` holds/books/releases seats, it publishes `{show_id, seat_ids, new_status}` to **Redis Pub/Sub**, and edge WebSocket/SSE servers push tiny `50-byte` JSON diffs to active viewers!

### 6.2 Virtual Waiting Room (Mega-Event Admission)
- When `1,000,000` fans open the Taylor Swift page at 10:00:00:
  - Users join a **Redis-backed FIFO Queue** (`ZADD queue:{event_id} timestamp user_id` or randomized lottery at `t=0` so early bots don't monopolize!).
  - Admitter releases e.g. `2,000` users/sec with signed **`admission_jwt`** (`valid for 10 min`).
  - Without a valid `admission_jwt`, `/holds` and `/seats` reject at the Edge Gateway!

### 6.3 "Best N Contiguous Seats" Algorithm
- Users often say *"Give me 4 seats together in Gold Tier"* rather than clicking dots on a map.
- Group seats by `(tier, row_label)`, sort by `col_num`, and scan with a sliding window for `N` consecutive `AVAILABLE` seats with **no aisle gaps** (`col[i+1] == col[i] + 1`), scoring rows by proximity to **center-screen / stage optimal row** and **middle-of-row**!

---

## 7. Deep Dive #3: The Payment-vs-Expiry Race & Anti-Hoarding (35–38 min)

1. **The Deadly Race Condition (User Pays at `t = 10m01s`):**
   - Suppose User A's hold expired at `10m00s`. At `10m01s`, User B holds `E5`—AND User A's Payment Gateway webhook fires `PaymentSucceeded`!
   - **How to Handle Safely:**
     - `ConfirmBooking(booking_id)` runs an atomic SQL check:
       `UPDATE show_seats SET status='BOOKED' WHERE show_id=:s AND seat_id=ANY(:seats) AND booking_id=:bid AND status='HELD' AND hold_expires_ms >= :now`
     - **Case 1:** Still `HELD` by User A (even if `now` is 5s past `expires_ms`, **before** anyone else stole it!) $\to$ we can either honor a small **grace window (e.g., 30s)** if `booking_id` is still `A`, OR strictly reject if User B already claimed it!
     - **Case 2:** User B already stole `E5`! `ConfirmBooking` sees `affected_rows < len(seats)` $\to$ rolls back, marks `Booking A` `EXPIRED_REFUNDED`, and **automatically triggers an async Payment Refund** to User A! **Never double-book!**
2. **Anti-Seat-Hoarding:**
   - Cap active `HELD` bookings per `user_id` (`MAX_ACTIVE_HOLDS = 1` or `2` per show) and max seats per hold (`MAX_SEATS = 6–10`), preventing a bot from locking 500 seats for 10 minutes!

---

## 8. Low-Level Design (LLD) (38–43 min)

### Class Diagram

```mermaid
classDiagram
    class SeatStatus {
        <<enumeration>>
        AVAILABLE
        HELD
        BOOKED
    }

    class ShowSeat {
        +str show_id
        +str seat_id
        +str section
        +str row
        +int col
        +int price_cents
        +SeatStatus status
        +Optional~str~ booking_id
        +int hold_expires_ms
        +int version
    }

    class ContiguousSeatFinder {
        +find_best_contiguous(seats, count, preferred_section) List~str~
    }

    class Booking {
        +str booking_id
        +str show_id
        +str user_id
        +List~str~ seat_ids
        +BookingStatus status
        +int expires_at_ms
        +int total_cents
    }

    class BookingService {
        -Dict~str, Dict~str, ShowSeat~~ _show_seats
        -Dict~str, Booking~ _bookings
        -Dict~str, List~Callable~~ _map_listeners
        -ClockSource _clock
        +create_show(show_id, seats)
        +get_seat_map(show_id) List~SeatView~
        +hold_seats(show_id, user_id, seat_ids, idempotency_key) Booking
        +hold_best_available(show_id, user_id, count, section, idempotency_key) Booking
        +confirm_booking(booking_id, payment_tx_id) Booking
        +release_booking(booking_id) Booking
        +reap_expired_holds() int
    }

    BookingService *-- ShowSeat
    BookingService *-- Booking
    BookingService --> ContiguousSeatFinder
    ShowSeat *-- SeatStatus
```

### Key LLD Highlights
1. **Lazy Expiry Inside `hold_seats()` + Canonical Seat Sorting:** Seats are sorted by `seat_id` before validation/mutation. Any seat where `status == HELD and now >= hold_expires_ms` is treated as reclaimable atomically (and its prior expired `Booking` is marked `EXPIRED`), eliminating the gap between reaper ticks.
2. **Per-User Active Hold Quota (`MAX_ACTIVE_HOLDS_PER_SHOW = 1`):** Prevents a single user from locking multiple batches of seats simultaneously.
3. **Late-Payment Auto-Refund Guard:** If `confirm_booking()` detects the hold was already stolen by another user after expiry, it marks the booking `REFUND_REQUIRED` and triggers the refund callback instead of double-booking!
4. **Live Seat-Map Observer (`_map_listeners`):** Emits compact `(show_id, seat_ids, new_status)` delta events whenever seats change state, modeling Redis Pub/Sub -> WebSocket updates.

> **Reference Implementation:** See [bookmyshow_ticketmaster_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/bookmyshow_ticketmaster_lld.py) for a complete, runnable Python implementation with atomic multi-seat holds, lazy expiry reclamation, best-N contiguous seat finder, late-payment vs stolen-seat conflict handling, anti-hoarding limits, live seat-map diff listeners, and a 30-thread double-booking race test.

---

## 9. Edge Cases & Rapid-Fire Tricky Follow-ups (43–45 min)

1. **Q: "What if a user leaves 1 single stranded seat ('orphan seat') in a row?"**
   - *A:* Cinemas often enforce an **anti-orphan rule** at selection time: if selecting seats `[3, 4]` leaves seat `2` alone between `1 (BOOKED)` and `3 (YOU)`, reject or warn in UI before locking!
2. **Q: "What if a user refreshes the page while holding seats `[E4, E5]`?"**
   - *A:* `bookings` stores `user_id` + `expires_at_ms`. On reload, client calls `GET /users/{id}/active-holds?show_id=S1` and resumes the remaining countdown timer seamlessly—without losing their hold or double-locking!
3. **Q: "How do you prevent `Redis Seat Map Cache` from drifting out of sync with `ShowDB`?"**
   - *A:* Emit seat-change events via **Transactional Outbox / CDC** from `ShowDB` (or write-through with version numbers `seat.version`), and run a periodic `10s` full-snapshot reconciliation per active hot show so missed pub/sub diffs self-heal automatically.
4. **Q: "How do you handle General Admission (standing pit, 5,000 unnumbered tickets) alongside Assigned Seats?"**
   - *A:* Treat General Admission as a single counter row `(show_id, section='GA_PIT', available_count=5000)`—or bucketed into `K=16` counters using the exact Inventory Bucket Splitting pattern!
5. **Q: "What if the Payment Gateway charges the user, then our `confirm_booking` server crashes before returning 200?"**
   - *A:* Payment Gateway sends an asynchronous **webhook** (`payment.captured` with `booking_id`) AND client retries `POST /confirm` with the same `Idempotency-Key`. Both converge idempotently to `CONFIRMED` and issue the QR ticket!
