import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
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
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe Movie Ticket Booking System (LLD 86).
 * Highlights:
 * - Two-phase seat locking with TTL expiry (ACTIVE -> CONFIRMED | EXPIRED | CANCELLED)
 * - Deadlock-free canonical seat-ID lock ordering for multi-seat holds/confirmations
 * - Injectable Clock for deterministic TTL expiry testing
 * - Strategy pattern for seat pricing and PaymentGateway abstraction
 */
public class MovieTicketBookingSystem {

    // ==================== Domain Enums & Exceptions ====================

    public enum SeatCategory {
        SILVER, GOLD, PLATINUM
    }

    public enum SeatStatus {
        AVAILABLE, HELD, BOOKED
    }

    public enum HoldStatus {
        ACTIVE, CONFIRMED, EXPIRED, CANCELLED
    }

    public enum BookingStatus {
        CONFIRMED, CANCELLED
    }

    public enum PaymentStatus {
        SUCCESS, FAILED, REFUNDED
    }

    public static class BookingException extends RuntimeException {
        public BookingException(String message) {
            super(message);
        }
    }

    public static class SeatUnavailableException extends BookingException {
        public SeatUnavailableException(String message) {
            super(message);
        }
    }

    public static class HoldExpiredException extends BookingException {
        public HoldExpiredException(String message) {
            super(message);
        }
    }

    public static class PaymentFailedException extends BookingException {
        public PaymentFailedException(String message) {
            super(message);
        }
    }

    // ==================== Core Entities ====================

    public static final class City {
        private final String cityId;
        private final String name;

        public City(String cityId, String name) {
            this.cityId = Objects.requireNonNull(cityId, "cityId");
            this.name = Objects.requireNonNull(name, "name");
        }

        public String getCityId() { return cityId; }
        public String getName() { return name; }
    }

    public static final class Seat {
        private final String seatId;
        private final String rowLabel;
        private final int seatNumber;
        private final SeatCategory category;

        public Seat(String seatId, String rowLabel, int seatNumber, SeatCategory category) {
            this.seatId = Objects.requireNonNull(seatId, "seatId");
            this.rowLabel = Objects.requireNonNull(rowLabel, "rowLabel");
            if (seatNumber <= 0) throw new IllegalArgumentException("seatNumber must be positive");
            this.seatNumber = seatNumber;
            this.category = Objects.requireNonNull(category, "category");
        }

        public String getSeatId() { return seatId; }
        public String getRowLabel() { return rowLabel; }
        public int getSeatNumber() { return seatNumber; }
        public SeatCategory getCategory() { return category; }
    }

    public static final class Screen {
        private final String screenId;
        private final String name;
        private final Map<String, Seat> seatsById;

        public Screen(String screenId, String name, List<Seat> seats) {
            this.screenId = Objects.requireNonNull(screenId, "screenId");
            this.name = Objects.requireNonNull(name, "name");
            Map<String, Seat> map = new LinkedHashMap<>();
            for (Seat s : seats) {
                if (map.put(s.getSeatId(), s) != null) {
                    throw new IllegalArgumentException("Duplicate seatId in screen: " + s.getSeatId());
                }
            }
            this.seatsById = Collections.unmodifiableMap(map);
        }

        public String getScreenId() { return screenId; }
        public String getName() { return name; }
        public Map<String, Seat> getSeatsById() { return seatsById; }
        public Optional<Seat> findSeat(String seatId) { return Optional.ofNullable(seatsById.get(seatId)); }
    }

    public static final class Theatre {
        private final String theatreId;
        private final String name;
        private final City city;
        private final Map<String, Screen> screens = new ConcurrentHashMap<>();

        public Theatre(String theatreId, String name, City city) {
            this.theatreId = Objects.requireNonNull(theatreId, "theatreId");
            this.name = Objects.requireNonNull(name, "name");
            this.city = Objects.requireNonNull(city, "city");
        }

        public void addScreen(Screen screen) {
            screens.put(screen.getScreenId(), Objects.requireNonNull(screen));
        }

        public String getTheatreId() { return theatreId; }
        public String getName() { return name; }
        public City getCity() { return city; }
        public Optional<Screen> getScreen(String screenId) { return Optional.ofNullable(screens.get(screenId)); }
        public Collection<Screen> getScreens() { return Collections.unmodifiableCollection(screens.values()); }
    }

    public static final class Movie {
        private final String movieId;
        private final String title;
        private final Duration duration;

        public Movie(String movieId, String title, Duration duration) {
            this.movieId = Objects.requireNonNull(movieId, "movieId");
            this.title = Objects.requireNonNull(title, "title");
            this.duration = Objects.requireNonNull(duration, "duration");
        }

        public String getMovieId() { return movieId; }
        public String getTitle() { return title; }
        public Duration getDuration() { return duration; }
    }

    /**
     * Thread-safe per-seat inventory slot inside a specific Show.
     * Protected by its dedicated ReentrantLock; multi-seat operations MUST acquire
     * locks in canonical seatId ascending order to guarantee deadlock freedom.
     */
    public static final class ShowSeatState {
        private final Seat seat;
        private final ReentrantLock lock = new ReentrantLock();
        private SeatStatus status = SeatStatus.AVAILABLE;
        private String activeHoldId;
        private String bookingId;

        ShowSeatState(Seat seat) {
            this.seat = seat;
        }

        public Seat getSeat() { return seat; }
        ReentrantLock getLock() { return lock; }

        SeatStatus getStatus() { return status; }
        void setStatus(SeatStatus status) { this.status = status; }
        String getActiveHoldId() { return activeHoldId; }
        void setActiveHoldId(String activeHoldId) { this.activeHoldId = activeHoldId; }
        String getBookingId() { return bookingId; }
        void setBookingId(String bookingId) { this.bookingId = bookingId; }
    }

    public static final class Show {
        private final String showId;
        private final Movie movie;
        private final Theatre theatre;
        private final Screen screen;
        private final Instant startTime;
        private final Map<String, ShowSeatState> seatStates;

        public Show(String showId, Movie movie, Theatre theatre, Screen screen, Instant startTime) {
            this.showId = Objects.requireNonNull(showId, "showId");
            this.movie = Objects.requireNonNull(movie, "movie");
            this.theatre = Objects.requireNonNull(theatre, "theatre");
            this.screen = Objects.requireNonNull(screen, "screen");
            this.startTime = Objects.requireNonNull(startTime, "startTime");
            Map<String, ShowSeatState> map = new LinkedHashMap<>();
            for (Seat seat : screen.getSeatsById().values()) {
                map.put(seat.getSeatId(), new ShowSeatState(seat));
            }
            this.seatStates = Collections.unmodifiableMap(map);
        }

        public String getShowId() { return showId; }
        public Movie getMovie() { return movie; }
        public Theatre getTheatre() { return theatre; }
        public Screen getScreen() { return screen; }
        public Instant getStartTime() { return startTime; }
        Map<String, ShowSeatState> getSeatStates() { return seatStates; }
    }

    public static final class SeatHold {
        private final String holdId;
        private final String showId;
        private final String userId;
        private final List<String> seatIds; // canonically sorted
        private final Instant createdAt;
        private final Instant expiresAt;
        private final BigDecimal quotedAmount;
        private final ReentrantLock stateLock = new ReentrantLock();
        private HoldStatus status = HoldStatus.ACTIVE;

        SeatHold(String holdId, String showId, String userId, List<String> seatIds,
                 Instant createdAt, Instant expiresAt, BigDecimal quotedAmount) {
            this.holdId = holdId;
            this.showId = showId;
            this.userId = userId;
            this.seatIds = Collections.unmodifiableList(new ArrayList<>(seatIds));
            this.createdAt = createdAt;
            this.expiresAt = expiresAt;
            this.quotedAmount = quotedAmount;
        }

        public String getHoldId() { return holdId; }
        public String getShowId() { return showId; }
        public String getUserId() { return userId; }
        public List<String> getSeatIds() { return seatIds; }
        public Instant getCreatedAt() { return createdAt; }
        public Instant getExpiresAt() { return expiresAt; }
        public BigDecimal getQuotedAmount() { return quotedAmount; }

        public HoldStatus getStatus() {
            stateLock.lock();
            try {
                return status;
            } finally {
                stateLock.unlock();
            }
        }

        void setStatus(HoldStatus status) {
            stateLock.lock();
            try {
                this.status = status;
            } finally {
                stateLock.unlock();
            }
        }

        boolean isExpiredAt(Instant now) {
            return !now.isBefore(expiresAt);
        }
    }

    public static final class Payment {
        private final String paymentId;
        private final String bookingId;
        private final BigDecimal amount;
        private final Instant timestamp;
        private volatile PaymentStatus status;
        private final String reference;

        public Payment(String paymentId, String bookingId, BigDecimal amount, Instant timestamp,
                       PaymentStatus status, String reference) {
            this.paymentId = paymentId;
            this.bookingId = bookingId;
            this.amount = amount;
            this.timestamp = timestamp;
            this.status = status;
            this.reference = reference;
        }

        public String getPaymentId() { return paymentId; }
        public String getBookingId() { return bookingId; }
        public BigDecimal getAmount() { return amount; }
        public Instant getTimestamp() { return timestamp; }
        public PaymentStatus getStatus() { return status; }
        void setStatus(PaymentStatus status) { this.status = status; }
        public String getReference() { return reference; }
    }

    public static final class Booking {
        private final String bookingId;
        private final String showId;
        private final String userId;
        private final List<String> seatIds;
        private final BigDecimal totalAmount;
        private final Payment payment;
        private final Instant bookedAt;
        private volatile BookingStatus status;

        public Booking(String bookingId, String showId, String userId, List<String> seatIds,
                       BigDecimal totalAmount, Payment payment, Instant bookedAt) {
            this.bookingId = bookingId;
            this.showId = showId;
            this.userId = userId;
            this.seatIds = Collections.unmodifiableList(new ArrayList<>(seatIds));
            this.totalAmount = totalAmount;
            this.payment = payment;
            this.bookedAt = bookedAt;
            this.status = BookingStatus.CONFIRMED;
        }

        public String getBookingId() { return bookingId; }
        public String getShowId() { return showId; }
        public String getUserId() { return userId; }
        public List<String> getSeatIds() { return seatIds; }
        public BigDecimal getTotalAmount() { return totalAmount; }
        public Payment getPayment() { return payment; }
        public Instant getBookedAt() { return bookedAt; }
        public BookingStatus getStatus() { return status; }
        void setStatus(BookingStatus status) { this.status = status; }
    }

    // ==================== Pricing & Payment Abstractions (SOLID: OCP / DIP) ====================

    public interface PricingStrategy {
        BigDecimal calculatePrice(Show show, List<Seat> seats);
    }

    public static final class CategoryPricingStrategy implements PricingStrategy {
        private final Map<SeatCategory, BigDecimal> prices;

        public CategoryPricingStrategy(Map<SeatCategory, BigDecimal> prices) {
            this.prices = Collections.unmodifiableMap(new HashMap<>(prices));
        }

        @Override
        public BigDecimal calculatePrice(Show show, List<Seat> seats) {
            BigDecimal total = BigDecimal.ZERO;
            for (Seat s : seats) {
                BigDecimal unit = prices.get(s.getCategory());
                if (unit == null) {
                    throw new IllegalStateException("No price configured for category: " + s.getCategory());
                }
                total = total.add(unit);
            }
            return total;
        }
    }

    public interface PaymentGateway {
        Payment charge(String bookingId, String userId, BigDecimal amount, Instant now);
        void refund(Payment payment, Instant now);
    }

    public static final class SimulatedPaymentGateway implements PaymentGateway {
        private volatile boolean shouldFail;

        public SimulatedPaymentGateway(boolean shouldFail) {
            this.shouldFail = shouldFail;
        }

        public void setShouldFail(boolean shouldFail) {
            this.shouldFail = shouldFail;
        }

        @Override
        public Payment charge(String bookingId, String userId, BigDecimal amount, Instant now) {
            String pid = "PAY-" + UUID.randomUUID().toString().substring(0, 8);
            if (shouldFail) {
                return new Payment(pid, bookingId, amount, now, PaymentStatus.FAILED, "DECLINED");
            }
            return new Payment(pid, bookingId, amount, now, PaymentStatus.SUCCESS, "AUTH_OK");
        }

        @Override
        public void refund(Payment payment, Instant now) {
            payment.setStatus(PaymentStatus.REFUNDED);
        }
    }

    // ==================== Booking Service ====================

    public static final class MovieTicketBookingService {
        private final Clock clock;
        private final Duration holdTtl;
        private PricingStrategy pricingStrategy;
        private final PaymentGateway paymentGateway;

        private final Map<String, City> cities = new ConcurrentHashMap<>();
        private final Map<String, Theatre> theatres = new ConcurrentHashMap<>();
        private final Map<String, Movie> movies = new ConcurrentHashMap<>();
        private final Map<String, Show> shows = new ConcurrentHashMap<>();
        private final Map<String, SeatHold> holds = new ConcurrentHashMap<>();
        private final Map<String, Booking> bookings = new ConcurrentHashMap<>();

        public MovieTicketBookingService(Clock clock, Duration holdTtl,
                                         PricingStrategy pricingStrategy,
                                         PaymentGateway paymentGateway) {
            this.clock = Objects.requireNonNull(clock, "clock");
            if (holdTtl == null || holdTtl.isNegative() || holdTtl.isZero()) {
                throw new IllegalArgumentException("holdTtl must be positive");
            }
            this.holdTtl = holdTtl;
            this.pricingStrategy = Objects.requireNonNull(pricingStrategy, "pricingStrategy");
            this.paymentGateway = Objects.requireNonNull(paymentGateway, "paymentGateway");
        }

        public void setPricingStrategy(PricingStrategy pricingStrategy) {
            this.pricingStrategy = Objects.requireNonNull(pricingStrategy);
        }

        public void registerCity(City city) { cities.put(city.getCityId(), city); }
        public void registerTheatre(Theatre theatre) { theatres.put(theatre.getTheatreId(), theatre); }
        public void registerMovie(Movie movie) { movies.put(movie.getMovieId(), movie); }
        public void registerShow(Show show) { shows.put(show.getShowId(), show); }

        public List<Show> searchShows(String cityId, String movieTitleQuery) {
            String q = movieTitleQuery == null ? "" : movieTitleQuery.toLowerCase();
            List<Show> result = new ArrayList<>();
            for (Show show : shows.values()) {
                boolean cityMatch = cityId == null || show.getTheatre().getCity().getCityId().equals(cityId);
                boolean titleMatch = show.getMovie().getTitle().toLowerCase().contains(q);
                if (cityMatch && titleMatch) {
                    result.add(show);
                }
            }
            result.sort(Comparator.comparing(Show::getStartTime));
            return result;
        }

        /**
         * Phase 1: Acquire a temporary TTL hold on a set of seats.
         * Deadlock prevention: seatIds are deduplicated and sorted canonically before locking.
         * Lazy TTL expiry: if a seat is HELD by an expired hold, reclaim it atomically under lock.
         */
        public SeatHold holdSeats(String showId, String userId, List<String> requestedSeatIds) {
            Objects.requireNonNull(userId, "userId");
            if (requestedSeatIds == null || requestedSeatIds.isEmpty()) {
                throw new IllegalArgumentException("At least one seatId must be requested");
            }
            Show show = getShowOrThrow(showId);

            // Canonical deduplicated ascending order prevents circular wait (deadlock)
            List<String> sortedSeatIds = canonicalizeSeatIds(requestedSeatIds);
            List<ShowSeatState> seatStates = resolveSeatStates(show, sortedSeatIds);

            Instant now = clock.instant();
            List<Seat> seats = new ArrayList<>(seatStates.size());
            for (ShowSeatState s : seatStates) {
                seats.add(s.getSeat());
            }

            acquireAllInOrder(seatStates);
            try {
                // Reclaim expired holds lazily & validate availability
                for (ShowSeatState state : seatStates) {
                    reclaimIfExpired(state, now);
                    if (state.getStatus() != SeatStatus.AVAILABLE) {
                        throw new SeatUnavailableException(
                                "Seat " + state.getSeat().getSeatId() + " is not available (status=" + state.getStatus() + ")");
                    }
                }

                BigDecimal quoted = pricingStrategy.calculatePrice(show, seats);
                String holdId = "HOLD-" + UUID.randomUUID().toString().substring(0, 8);
                Instant expiresAt = now.plus(holdTtl);
                SeatHold hold = new SeatHold(holdId, showId, userId, sortedSeatIds, now, expiresAt, quoted);
                holds.put(holdId, hold);

                for (ShowSeatState state : seatStates) {
                    state.setStatus(SeatStatus.HELD);
                    state.setActiveHoldId(holdId);
                }
                return hold;
            } finally {
                releaseAllReverse(seatStates);
            }
        }

        /**
         * Phase 2: Confirm an active hold and charge payment.
         * Validates hold ownership, TTL expiry, and seat-hold consistency under canonical seat locks.
         */
        public Booking confirmBooking(String holdId, String userId) {
            SeatHold hold = holds.get(holdId);
            if (hold == null) {
                throw new BookingException("Hold not found: " + holdId);
            }
            if (!hold.getUserId().equals(userId)) {
                throw new BookingException("Hold belongs to a different user");
            }
            Show show = getShowOrThrow(hold.getShowId());
            List<ShowSeatState> seatStates = resolveSeatStates(show, hold.getSeatIds());
            Instant now = clock.instant();

            acquireAllInOrder(seatStates);
            try {
                if (hold.getStatus() == HoldStatus.CONFIRMED) {
                    throw new BookingException("Hold already confirmed: " + holdId);
                }
                if (hold.getStatus() == HoldStatus.CANCELLED) {
                    throw new BookingException("Hold was cancelled: " + holdId);
                }
                if (hold.getStatus() == HoldStatus.EXPIRED || hold.isExpiredAt(now)) {
                    releaseHoldSeatsUnderLock(hold, seatStates, HoldStatus.EXPIRED);
                    throw new HoldExpiredException("Hold expired at " + hold.getExpiresAt());
                }

                // Verify every seat still points to this hold
                for (ShowSeatState state : seatStates) {
                    if (state.getStatus() != SeatStatus.HELD || !holdId.equals(state.getActiveHoldId())) {
                        throw new SeatUnavailableException(
                                "Seat " + state.getSeat().getSeatId() + " is no longer held by " + holdId);
                    }
                }

                String bookingId = "BKG-" + UUID.randomUUID().toString().substring(0, 8);
                Payment payment = paymentGateway.charge(bookingId, userId, hold.getQuotedAmount(), now);
                if (payment.getStatus() != PaymentStatus.SUCCESS) {
                    // Release seats on payment failure so other customers aren't blocked
                    releaseHoldSeatsUnderLock(hold, seatStates, HoldStatus.CANCELLED);
                    throw new PaymentFailedException("Payment declined for hold " + holdId);
                }

                Booking booking = new Booking(
                        bookingId, show.getShowId(), userId, hold.getSeatIds(),
                        hold.getQuotedAmount(), payment, now);
                bookings.put(bookingId, booking);

                hold.setStatus(HoldStatus.CONFIRMED);
                for (ShowSeatState state : seatStates) {
                    state.setStatus(SeatStatus.BOOKED);
                    state.setActiveHoldId(null);
                    state.setBookingId(bookingId);
                }
                return booking;
            } finally {
                releaseAllReverse(seatStates);
            }
        }

        public void cancelBooking(String bookingId, String userId) {
            Booking booking = bookings.get(bookingId);
            if (booking == null) {
                throw new BookingException("Booking not found: " + bookingId);
            }
            if (!booking.getUserId().equals(userId)) {
                throw new BookingException("Booking belongs to a different user");
            }
            Show show = getShowOrThrow(booking.getShowId());
            List<ShowSeatState> seatStates = resolveSeatStates(show, booking.getSeatIds());
            Instant now = clock.instant();

            acquireAllInOrder(seatStates);
            try {
                if (booking.getStatus() == BookingStatus.CANCELLED) {
                    return; // idempotent
                }
                for (ShowSeatState state : seatStates) {
                    if (bookingId.equals(state.getBookingId())) {
                        state.setStatus(SeatStatus.AVAILABLE);
                        state.setBookingId(null);
                    }
                }
                booking.setStatus(BookingStatus.CANCELLED);
                paymentGateway.refund(booking.getPayment(), now);
            } finally {
                releaseAllReverse(seatStates);
            }
        }

        /**
         * Background/explicit sweeper that expires all stale ACTIVE holds and frees seats.
         */
        public int expireStaleHolds() {
            Instant now = clock.instant();
            int expiredCount = 0;
            for (SeatHold hold : holds.values()) {
                if (hold.getStatus() == HoldStatus.ACTIVE && hold.isExpiredAt(now)) {
                    Show show = shows.get(hold.getShowId());
                    if (show == null) continue;
                    List<ShowSeatState> seatStates = resolveSeatStates(show, hold.getSeatIds());
                    acquireAllInOrder(seatStates);
                    try {
                        if (hold.getStatus() == HoldStatus.ACTIVE && hold.isExpiredAt(now)) {
                            releaseHoldSeatsUnderLock(hold, seatStates, HoldStatus.EXPIRED);
                            expiredCount++;
                        }
                    } finally {
                        releaseAllReverse(seatStates);
                    }
                }
            }
            return expiredCount;
        }

        public Map<String, SeatStatus> getSeatAvailabilitySnapshot(String showId) {
            Show show = getShowOrThrow(showId);
            Instant now = clock.instant();
            List<ShowSeatState> all = new ArrayList<>(show.getSeatStates().values());
            all.sort(Comparator.comparing(s -> s.getSeat().getSeatId()));
            Map<String, SeatStatus> snapshot = new LinkedHashMap<>();
            acquireAllInOrder(all);
            try {
                for (ShowSeatState s : all) {
                    reclaimIfExpired(s, now);
                    snapshot.put(s.getSeat().getSeatId(), s.getStatus());
                }
                return snapshot;
            } finally {
                releaseAllReverse(all);
            }
        }

        // ---- Internal Helpers ----

        private Show getShowOrThrow(String showId) {
            Show show = shows.get(showId);
            if (show == null) throw new BookingException("Show not found: " + showId);
            return show;
        }

        private List<String> canonicalizeSeatIds(List<String> seatIds) {
            Set<String> unique = new HashSet<>(seatIds);
            if (unique.size() != seatIds.size()) {
                throw new IllegalArgumentException("Duplicate seatIds in request: " + seatIds);
            }
            List<String> sorted = new ArrayList<>(unique);
            Collections.sort(sorted);
            return sorted;
        }

        private List<ShowSeatState> resolveSeatStates(Show show, List<String> sortedSeatIds) {
            List<ShowSeatState> states = new ArrayList<>(sortedSeatIds.size());
            for (String seatId : sortedSeatIds) {
                ShowSeatState state = show.getSeatStates().get(seatId);
                if (state == null) {
                    throw new BookingException("Seat " + seatId + " does not exist in show " + show.getShowId());
                }
                states.add(state);
            }
            return states;
        }

        private void acquireAllInOrder(List<ShowSeatState> states) {
            for (ShowSeatState state : states) {
                state.getLock().lock();
            }
        }

        private void releaseAllReverse(List<ShowSeatState> states) {
            for (int i = states.size() - 1; i >= 0; i--) {
                states.get(i).getLock().unlock();
            }
        }

        private void reclaimIfExpired(ShowSeatState state, Instant now) {
            if (state.getStatus() == SeatStatus.HELD && state.getActiveHoldId() != null) {
                SeatHold existing = holds.get(state.getActiveHoldId());
                if (existing != null && (existing.getStatus() == HoldStatus.EXPIRED || existing.isExpiredAt(now))) {
                    existing.setStatus(HoldStatus.EXPIRED);
                    state.setStatus(SeatStatus.AVAILABLE);
                    state.setActiveHoldId(null);
                }
            }
        }

        private void releaseHoldSeatsUnderLock(SeatHold hold, List<ShowSeatState> seatStates, HoldStatus targetStatus) {
            hold.setStatus(targetStatus);
            for (ShowSeatState state : seatStates) {
                if (state.getStatus() == SeatStatus.HELD && hold.getHoldId().equals(state.getActiveHoldId())) {
                    state.setStatus(SeatStatus.AVAILABLE);
                    state.setActiveHoldId(null);
                }
            }
        }
    }

    // ==================== Test Infrastructure & Self-Test Suite ====================

    static final class MutableClock extends Clock {
        private final AtomicReference<Instant> current;

        MutableClock(Instant initial) {
            this.current = new AtomicReference<>(initial);
        }

        void advance(Duration d) {
            current.updateAndGet(t -> t.plus(d));
        }

        @Override public java.time.ZoneId getZone() { return java.time.ZoneOffset.UTC; }
        @Override public Clock withZone(java.time.ZoneId zone) { return this; }
        @Override public Instant instant() { return current.get(); }
    }

    private static void check(boolean condition, String msg) {
        if (!condition) {
            throw new AssertionError("CHECK FAILED: " + msg);
        }
    }

    public static void main(String[] args) throws Exception {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-05T10:00:00Z"));
        SimulatedPaymentGateway gateway = new SimulatedPaymentGateway(false);
        Map<SeatCategory, BigDecimal> prices = Map.of(
                SeatCategory.SILVER, new BigDecimal("150.00"),
                SeatCategory.GOLD, new BigDecimal("250.00"),
                SeatCategory.PLATINUM, new BigDecimal("400.00")
        );
        MovieTicketBookingService service = new MovieTicketBookingService(
                clock, Duration.ofMinutes(5), new CategoryPricingStrategy(prices), gateway);

        City city = new City("BLR", "Bengaluru");
        Theatre theatre = new Theatre("TH1", "PVR Orion", city);
        List<Seat> seats = new ArrayList<>();
        for (int i = 1; i <= 5; i++) seats.add(new Seat("A" + i, "A", i, SeatCategory.SILVER));
        for (int i = 1; i <= 5; i++) seats.add(new Seat("B" + i, "B", i, SeatCategory.GOLD));
        for (int i = 1; i <= 4; i++) seats.add(new Seat("C" + i, "C", i, SeatCategory.PLATINUM));
        Screen screen = new Screen("SCR1", "Audi 1", seats);
        theatre.addScreen(screen);
        Movie movie = new Movie("MOV1", "Interstellar", Duration.ofMinutes(169));
        Show show = new Show("SH1", movie, theatre, screen, Instant.parse("2026-12-05T18:00:00Z"));

        service.registerCity(city);
        service.registerTheatre(theatre);
        service.registerMovie(movie);
        service.registerShow(show);

        // 1. Happy path: search -> hold -> confirm -> cancel & refund
        List<Show> found = service.searchShows("BLR", "inter");
        check(found.size() == 1 && found.get(0).getShowId().equals("SH1"), "Search should find SH1");

        SeatHold hold1 = service.holdSeats("SH1", "user1", List.of("B2", "A1")); // out-of-order input
        check(hold1.getSeatIds().equals(List.of("A1", "B2")), "Hold seatIds must be canonically sorted");
        check(hold1.getQuotedAmount().compareTo(new BigDecimal("400.00")) == 0, "150 + 250 = 400");

        Booking booking1 = service.confirmBooking(hold1.getHoldId(), "user1");
        check(booking1.getStatus() == BookingStatus.CONFIRMED, "Booking should be CONFIRMED");
        check(booking1.getPayment().getStatus() == PaymentStatus.SUCCESS, "Payment should be SUCCESS");
        Map<String, SeatStatus> snap1 = service.getSeatAvailabilitySnapshot("SH1");
        check(snap1.get("A1") == SeatStatus.BOOKED && snap1.get("B2") == SeatStatus.BOOKED, "Seats should be BOOKED");

        // Cancel booking frees seats and refunds payment
        service.cancelBooking(booking1.getBookingId(), "user1");
        check(booking1.getStatus() == BookingStatus.CANCELLED, "Booking should be CANCELLED");
        check(booking1.getPayment().getStatus() == PaymentStatus.REFUNDED, "Payment should be REFUNDED");
        check(service.getSeatAvailabilitySnapshot("SH1").get("A1") == SeatStatus.AVAILABLE, "A1 freed after cancel");

        // 2. TTL Expiry test with injectable clock
        SeatHold hold2 = service.holdSeats("SH1", "user2", List.of("C1", "C2"));
        boolean blockedWhileHeld = false;
        try {
            service.holdSeats("SH1", "user3", List.of("C2"));
        } catch (SeatUnavailableException e) {
            blockedWhileHeld = true;
        }
        check(blockedWhileHeld, "C2 cannot be held by user3 while hold2 is active");

        clock.advance(Duration.ofMinutes(5)); // exactly at expiresAt -> expired
        boolean expiredThrown = false;
        try {
            service.confirmBooking(hold2.getHoldId(), "user2");
        } catch (HoldExpiredException e) {
            expiredThrown = true;
        }
        check(expiredThrown, "Confirming expired hold must throw HoldExpiredException");
        check(hold2.getStatus() == HoldStatus.EXPIRED, "Hold status must transition to EXPIRED");

        // user3 can now hold C1, C2 after expiry
        SeatHold hold3 = service.holdSeats("SH1", "user3", List.of("C1", "C2"));
        check(hold3.getStatus() == HoldStatus.ACTIVE, "user3 should acquire C1, C2 after expiry");
        service.confirmBooking(hold3.getHoldId(), "user3");

        // 3. Payment failure releases seats immediately
        gateway.setShouldFail(true);
        SeatHold hold4 = service.holdSeats("SH1", "user4", List.of("C3"));
        boolean payFailed = false;
        try {
            service.confirmBooking(hold4.getHoldId(), "user4");
        } catch (PaymentFailedException e) {
            payFailed = true;
        }
        check(payFailed, "Payment failure must throw PaymentFailedException");
        check(service.getSeatAvailabilitySnapshot("SH1").get("C3") == SeatStatus.AVAILABLE,
                "C3 must be released on payment failure");
        gateway.setShouldFail(false);

        // 4. Sweeper test for stale holds
        SeatHold staleHold = service.holdSeats("SH1", "user5", List.of("C4"));
        clock.advance(Duration.ofMinutes(6));
        int swept = service.expireStaleHolds();
        check(swept >= 1 && staleHold.getStatus() == HoldStatus.EXPIRED, "Sweeper must expire stale hold");
        check(service.getSeatAvailabilitySnapshot("SH1").get("C4") == SeatStatus.AVAILABLE, "C4 freed by sweeper");

        // 5. Strategy swapping test (OCP)
        service.setPricingStrategy((s, seatList) -> new BigDecimal("999.00"));
        SeatHold customHold = service.holdSeats("SH1", "vip", List.of("A5"));
        check(customHold.getQuotedAmount().compareTo(new BigDecimal("999.00")) == 0, "Strategy swap works");
        clock.advance(Duration.ofMinutes(6));
        service.expireStaleHolds();

        // 6. Multi-threaded concurrency stress test:
        // 20 threads race to book overlapping pairs with reversed input order (["B1","B2"] vs ["B2","B1"], etc.)
        // proving deadlock freedom + zero double-booking.
        service.setPricingStrategy(new CategoryPricingStrategy(prices));
        int threads = 20;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch startGate = new CountDownLatch(1);
        AtomicInteger confirmedCount = new AtomicInteger(0);
        List<Future<Booking>> futures = new ArrayList<>();

        for (int t = 0; t < threads; t++) {
            final int idx = t;
            futures.add(pool.submit(() -> {
                startGate.await();
                String uid = "concurrent-user-" + idx;
                // Alternate seat order to stress-test canonical lock ordering against deadlocks
                List<String> req = (idx % 2 == 0) ? List.of("A2", "A3") : List.of("A3", "A2");
                try {
                    SeatHold h = service.holdSeats("SH1", uid, req);
                    Booking b = service.confirmBooking(h.getHoldId(), uid);
                    confirmedCount.incrementAndGet();
                    return b;
                } catch (SeatUnavailableException e) {
                    return null;
                }
            }));
        }
        startGate.countDown();
        pool.shutdown();
        check(pool.awaitTermination(10, TimeUnit.SECONDS), "Concurrency pool must terminate without deadlock");

        List<Booking> winners = new ArrayList<>();
        for (Future<Booking> f : futures) {
            Booking b = f.get();
            if (b != null) winners.add(b);
        }
        check(confirmedCount.get() == 1 && winners.size() == 1,
                "Exactly ONE thread must win seats [A2, A3], got " + confirmedCount.get());

        // Also test 100 concurrent single-seat racers across 5 seats
        ExecutorService pool2 = Executors.newFixedThreadPool(16);
        CountDownLatch gate2 = new CountDownLatch(1);
        List<String> targetSeats = List.of("B1", "B2", "B3", "B4", "B5");
        Map<String, AtomicInteger> winPerSeat = new ConcurrentHashMap<>();
        targetSeats.forEach(s -> winPerSeat.put(s, new AtomicInteger(0)));
        List<Future<?>> f2 = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            final String target = targetSeats.get(i % targetSeats.size());
            final String uid = "racer-" + i;
            f2.add(pool2.submit(() -> {
                gate2.await();
                try {
                    SeatHold h = service.holdSeats("SH1", uid, List.of(target));
                    service.confirmBooking(h.getHoldId(), uid);
                    winPerSeat.get(target).incrementAndGet();
                } catch (SeatUnavailableException ignored) {
                }
                return null;
            }));
        }
        gate2.countDown();
        pool2.shutdown();
        check(pool2.awaitTermination(10, TimeUnit.SECONDS), "Second pool must terminate");
        for (Future<?> fut : f2) fut.get();
        for (String s : targetSeats) {
            check(winPerSeat.get(s).get() == 1, "Seat " + s + " must have exactly 1 winner");
        }

        System.out.println("MovieTicketBookingSystem: ALL TESTS PASSED");
    }
}
