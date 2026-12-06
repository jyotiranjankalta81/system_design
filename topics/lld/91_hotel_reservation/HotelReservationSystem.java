import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDate;
import java.time.Month;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

public class HotelReservationSystem {

    // ==================== Domain Enums & Exceptions ====================

    public enum RoomType {
        SINGLE(1, new BigDecimal("100.00")),
        DOUBLE(2, new BigDecimal("160.00")),
        DELUXE(3, new BigDecimal("240.00")),
        SUITE(4, new BigDecimal("400.00"));

        private final int maxOccupancy;
        private final BigDecimal defaultNightlyRate;

        RoomType(int maxOccupancy, BigDecimal defaultNightlyRate) {
            this.maxOccupancy = maxOccupancy;
            this.defaultNightlyRate = defaultNightlyRate;
        }

        public int getMaxOccupancy() {
            return maxOccupancy;
        }

        public BigDecimal getDefaultNightlyRate() {
            return defaultNightlyRate;
        }
    }

    public enum RoomStatus {
        AVAILABLE,
        MAINTENANCE
    }

    public enum ReservationStatus {
        CONFIRMED,
        CHECKED_IN,
        CHECKED_OUT,
        CANCELLED
    }

    public enum AddOnType {
        BREAKFAST,
        AIRPORT_PICKUP,
        SPA_ACCESS,
        EXTRA_BED
    }

    public static class InvalidDateRangeException extends RuntimeException {
        public InvalidDateRangeException(String message) {
            super(message);
        }
    }

    public static class RoomNotAvailableException extends RuntimeException {
        public RoomNotAvailableException(String message) {
            super(message);
        }
    }

    public static class InvalidReservationStateException extends RuntimeException {
        public InvalidReservationStateException(String message) {
            super(message);
        }
    }

    public static class EntityNotFoundException extends RuntimeException {
        public EntityNotFoundException(String message) {
            super(message);
        }
    }

    // ==================== Value Objects ====================

    /**
     * Half-open date interval [checkIn, checkOut).
     * Checkout on day D does NOT conflict with check-in on day D.
     */
    public static final class DateRange {
        private final LocalDate checkIn;
        private final LocalDate checkOut;

        public DateRange(LocalDate checkIn, LocalDate checkOut) {
            if (checkIn == null || checkOut == null) {
                throw new InvalidDateRangeException("Check-in and check-out dates must be non-null");
            }
            if (!checkIn.isBefore(checkOut)) {
                throw new InvalidDateRangeException(
                        "Check-in (" + checkIn + ") must be strictly before check-out (" + checkOut + ")");
            }
            this.checkIn = checkIn;
            this.checkOut = checkOut;
        }

        public LocalDate getCheckIn() {
            return checkIn;
        }

        public LocalDate getCheckOut() {
            return checkOut;
        }

        public long getNights() {
            return ChronoUnit.DAYS.between(checkIn, checkOut);
        }

        public boolean overlaps(DateRange other) {
            Objects.requireNonNull(other, "other DateRange cannot be null");
            return this.checkIn.isBefore(other.checkOut) && other.checkIn.isBefore(this.checkOut);
        }

        public List<LocalDate> nightsList() {
            List<LocalDate> nights = new ArrayList<>();
            for (LocalDate d = checkIn; d.isBefore(checkOut); d = d.plusDays(1)) {
                nights.add(d);
            }
            return nights;
        }

        @Override
        public String toString() {
            return "[" + checkIn + ", " + checkOut + ")";
        }
    }

    public static final class Guest {
        private final String guestId;
        private final String name;
        private final String email;
        private final String phone;

        public Guest(String guestId, String name, String email, String phone) {
            this.guestId = Objects.requireNonNull(guestId);
            this.name = Objects.requireNonNull(name);
            this.email = Objects.requireNonNull(email);
            this.phone = Objects.requireNonNull(phone);
        }

        public String getGuestId() { return guestId; }
        public String getName() { return name; }
        public String getEmail() { return email; }
        public String getPhone() { return phone; }
    }

    public static final class LineItem {
        private final String description;
        private final BigDecimal amount;

        public LineItem(String description, BigDecimal amount) {
            this.description = Objects.requireNonNull(description);
            this.amount = amount.setScale(2, RoundingMode.HALF_UP);
        }

        public String getDescription() { return description; }
        public BigDecimal getAmount() { return amount; }
    }

    // ==================== Strategy Pattern: Pricing ====================

    public interface RoomPricingStrategy {
        BigDecimal priceForNight(Room room, LocalDate date);
    }

    public static class StandardPricingStrategy implements RoomPricingStrategy {
        @Override
        public BigDecimal priceForNight(Room room, LocalDate date) {
            return room.getBasePricePerNight().setScale(2, RoundingMode.HALF_UP);
        }
    }

    public static class WeekendAndSeasonalPricingStrategy implements RoomPricingStrategy {
        private final BigDecimal weekendMultiplier;
        private final BigDecimal seasonalMultiplier;
        private final Set<Month> peakMonths;

        public WeekendAndSeasonalPricingStrategy(
                BigDecimal weekendMultiplier,
                BigDecimal seasonalMultiplier,
                Set<Month> peakMonths) {
            this.weekendMultiplier = Objects.requireNonNull(weekendMultiplier);
            this.seasonalMultiplier = Objects.requireNonNull(seasonalMultiplier);
            this.peakMonths = EnumSet.copyOf(peakMonths);
        }

        @Override
        public BigDecimal priceForNight(Room room, LocalDate date) {
            BigDecimal price = room.getBasePricePerNight();
            DayOfWeek dow = date.getDayOfWeek();
            if (dow == DayOfWeek.FRIDAY || dow == DayOfWeek.SATURDAY) {
                price = price.multiply(weekendMultiplier);
            }
            if (peakMonths.contains(date.getMonth())) {
                price = price.multiply(seasonalMultiplier);
            }
            return price.setScale(2, RoundingMode.HALF_UP);
        }
    }

    // ==================== Decorator Pattern: Room Stay & Add-Ons ====================

    public interface BookingComponent {
        BigDecimal getCost();
        String getDescription();
        List<LineItem> getLineItems();
        long getNights();
    }

    public static class BaseRoomStay implements BookingComponent {
        private final Room room;
        private final DateRange dateRange;
        private final RoomPricingStrategy pricingStrategy;

        public BaseRoomStay(Room room, DateRange dateRange, RoomPricingStrategy pricingStrategy) {
            this.room = Objects.requireNonNull(room);
            this.dateRange = Objects.requireNonNull(dateRange);
            this.pricingStrategy = Objects.requireNonNull(pricingStrategy);
        }

        @Override
        public BigDecimal getCost() {
            BigDecimal total = BigDecimal.ZERO;
            for (LocalDate night : dateRange.nightsList()) {
                total = total.add(pricingStrategy.priceForNight(room, night));
            }
            return total.setScale(2, RoundingMode.HALF_UP);
        }

        @Override
        public String getDescription() {
            return "Room " + room.getRoomNumber() + " (" + room.getRoomType() + ") for " + dateRange.getNights() + " night(s)";
        }

        @Override
        public List<LineItem> getLineItems() {
            List<LineItem> items = new ArrayList<>();
            for (LocalDate night : dateRange.nightsList()) {
                BigDecimal nightly = pricingStrategy.priceForNight(room, night);
                items.add(new LineItem("Room " + room.getRoomNumber() + " stay on " + night, nightly));
            }
            return items;
        }

        @Override
        public long getNights() {
            return dateRange.getNights();
        }
    }

    public static abstract class AddOnDecorator implements BookingComponent {
        protected final BookingComponent wrapped;

        protected AddOnDecorator(BookingComponent wrapped) {
            this.wrapped = Objects.requireNonNull(wrapped);
        }

        @Override
        public long getNights() {
            return wrapped.getNights();
        }
    }

    public static class BreakfastAddOn extends AddOnDecorator {
        private static final BigDecimal PER_NIGHT_PRICE = new BigDecimal("25.00");

        public BreakfastAddOn(BookingComponent wrapped) {
            super(wrapped);
        }

        private BigDecimal addOnCost() {
            return PER_NIGHT_PRICE.multiply(BigDecimal.valueOf(getNights())).setScale(2, RoundingMode.HALF_UP);
        }

        @Override
        public BigDecimal getCost() {
            return wrapped.getCost().add(addOnCost()).setScale(2, RoundingMode.HALF_UP);
        }

        @Override
        public String getDescription() {
            return wrapped.getDescription() + " + Breakfast";
        }

        @Override
        public List<LineItem> getLineItems() {
            List<LineItem> items = new ArrayList<>(wrapped.getLineItems());
            items.add(new LineItem("Breakfast Add-On (" + getNights() + " nights)", addOnCost()));
            return items;
        }
    }

    public static class AirportPickupAddOn extends AddOnDecorator {
        private static final BigDecimal FLAT_FEE = new BigDecimal("60.00");

        public AirportPickupAddOn(BookingComponent wrapped) {
            super(wrapped);
        }

        @Override
        public BigDecimal getCost() {
            return wrapped.getCost().add(FLAT_FEE).setScale(2, RoundingMode.HALF_UP);
        }

        @Override
        public String getDescription() {
            return wrapped.getDescription() + " + Airport Pickup";
        }

        @Override
        public List<LineItem> getLineItems() {
            List<LineItem> items = new ArrayList<>(wrapped.getLineItems());
            items.add(new LineItem("Airport Pickup (flat fee)", FLAT_FEE));
            return items;
        }
    }

    public static class SpaAccessAddOn extends AddOnDecorator {
        private static final BigDecimal PER_NIGHT_PRICE = new BigDecimal("40.00");

        public SpaAccessAddOn(BookingComponent wrapped) {
            super(wrapped);
        }

        private BigDecimal addOnCost() {
            return PER_NIGHT_PRICE.multiply(BigDecimal.valueOf(getNights())).setScale(2, RoundingMode.HALF_UP);
        }

        @Override
        public BigDecimal getCost() {
            return wrapped.getCost().add(addOnCost()).setScale(2, RoundingMode.HALF_UP);
        }

        @Override
        public String getDescription() {
            return wrapped.getDescription() + " + Spa Access";
        }

        @Override
        public List<LineItem> getLineItems() {
            List<LineItem> items = new ArrayList<>(wrapped.getLineItems());
            items.add(new LineItem("Spa Access Add-On (" + getNights() + " nights)", addOnCost()));
            return items;
        }
    }

    public static class ExtraBedAddOn extends AddOnDecorator {
        private static final BigDecimal PER_NIGHT_PRICE = new BigDecimal("35.00");

        public ExtraBedAddOn(BookingComponent wrapped) {
            super(wrapped);
        }

        private BigDecimal addOnCost() {
            return PER_NIGHT_PRICE.multiply(BigDecimal.valueOf(getNights())).setScale(2, RoundingMode.HALF_UP);
        }

        @Override
        public BigDecimal getCost() {
            return wrapped.getCost().add(addOnCost()).setScale(2, RoundingMode.HALF_UP);
        }

        @Override
        public String getDescription() {
            return wrapped.getDescription() + " + Extra Bed";
        }

        @Override
        public List<LineItem> getLineItems() {
            List<LineItem> items = new ArrayList<>(wrapped.getLineItems());
            items.add(new LineItem("Extra Bed Add-On (" + getNights() + " nights)", addOnCost()));
            return items;
        }
    }

    public static BookingComponent applyAddOns(BookingComponent base, List<AddOnType> addOns) {
        BookingComponent current = base;
        if (addOns == null) {
            return current;
        }
        for (AddOnType addOn : addOns) {
            current = switch (addOn) {
                case BREAKFAST -> new BreakfastAddOn(current);
                case AIRPORT_PICKUP -> new AirportPickupAddOn(current);
                case SPA_ACCESS -> new SpaAccessAddOn(current);
                case EXTRA_BED -> new ExtraBedAddOn(current);
            };
        }
        return current;
    }

    // ==================== Strategy Pattern: Cancellation Policy ====================

    public interface CancellationPolicy {
        BigDecimal calculateRefund(Reservation reservation, LocalDate cancelDate);
    }

    public static class TieredCancellationPolicy implements CancellationPolicy {
        @Override
        public BigDecimal calculateRefund(Reservation reservation, LocalDate cancelDate) {
            LocalDate checkIn = reservation.getDateRange().getCheckIn();
            long daysBefore = ChronoUnit.DAYS.between(cancelDate, checkIn);
            BigDecimal totalPaid = reservation.getInvoice().getTotalAmount();

            if (daysBefore >= 7) {
                return totalPaid.setScale(2, RoundingMode.HALF_UP); // 100% refund
            } else if (daysBefore >= 2) {
                return totalPaid.multiply(new BigDecimal("0.50")).setScale(2, RoundingMode.HALF_UP); // 50% refund
            } else {
                return BigDecimal.ZERO.setScale(2, RoundingMode.HALF_UP); // No refund
            }
        }
    }

    // ==================== Core Entities ====================

    public static final class Invoice {
        private final String invoiceId;
        private final String reservationId;
        private final List<LineItem> lineItems;
        private final BigDecimal subtotal;
        private final BigDecimal taxAmount;
        private final BigDecimal totalAmount;
        private final Instant issuedAt;
        private BigDecimal refundedAmount = BigDecimal.ZERO.setScale(2, RoundingMode.HALF_UP);

        public Invoice(String reservationId, List<LineItem> lineItems, BigDecimal taxRate) {
            this.invoiceId = "INV-" + UUID.randomUUID().toString().substring(0, 8);
            this.reservationId = Objects.requireNonNull(reservationId);
            this.lineItems = Collections.unmodifiableList(new ArrayList<>(lineItems));
            BigDecimal sum = BigDecimal.ZERO;
            for (LineItem item : this.lineItems) {
                sum = sum.add(item.getAmount());
            }
            this.subtotal = sum.setScale(2, RoundingMode.HALF_UP);
            this.taxAmount = this.subtotal.multiply(taxRate).setScale(2, RoundingMode.HALF_UP);
            this.totalAmount = this.subtotal.add(this.taxAmount).setScale(2, RoundingMode.HALF_UP);
            this.issuedAt = Instant.now();
        }

        public String getInvoiceId() { return invoiceId; }
        public String getReservationId() { return reservationId; }
        public List<LineItem> getLineItems() { return lineItems; }
        public BigDecimal getSubtotal() { return subtotal; }
        public BigDecimal getTaxAmount() { return taxAmount; }
        public BigDecimal getTotalAmount() { return totalAmount; }
        public Instant getIssuedAt() { return issuedAt; }

        public BigDecimal getRefundedAmount() { return refundedAmount; }
        void setRefundedAmount(BigDecimal refundedAmount) {
            this.refundedAmount = refundedAmount.setScale(2, RoundingMode.HALF_UP);
        }
    }

    public static final class Reservation {
        private final String reservationId;
        private final String hotelId;
        private final String roomId;
        private final Guest guest;
        private final DateRange dateRange;
        private final Instant createdAt;
        private final Invoice invoice;
        private ReservationStatus status;
        private Instant cancelledAt;

        public Reservation(
                String reservationId,
                String hotelId,
                String roomId,
                Guest guest,
                DateRange dateRange,
                Invoice invoice) {
            this.reservationId = reservationId;
            this.hotelId = hotelId;
            this.roomId = roomId;
            this.guest = guest;
            this.dateRange = dateRange;
            this.invoice = invoice;
            this.status = ReservationStatus.CONFIRMED;
            this.createdAt = Instant.now();
        }

        public String getReservationId() { return reservationId; }
        public String getHotelId() { return hotelId; }
        public String getRoomId() { return roomId; }
        public Guest getGuest() { return guest; }
        public DateRange getDateRange() { return dateRange; }
        public Invoice getInvoice() { return invoice; }
        public ReservationStatus getStatus() { return status; }
        public Instant getCreatedAt() { return createdAt; }
        public Instant getCancelledAt() { return cancelledAt; }

        public boolean isActiveBlockingBooking() {
            return status == ReservationStatus.CONFIRMED || status == ReservationStatus.CHECKED_IN;
        }

        void setStatus(ReservationStatus status) {
            this.status = status;
        }

        void markCancelled(BigDecimal refund) {
            this.status = ReservationStatus.CANCELLED;
            this.cancelledAt = Instant.now();
            this.invoice.setRefundedAmount(refund);
        }
    }

    public static final class Room {
        private final String roomId;
        private final String roomNumber;
        private final int floor;
        private final RoomType roomType;
        private final BigDecimal basePricePerNight;
        private final ReentrantLock lock = new ReentrantLock();
        private final List<Reservation> reservations = new ArrayList<>();
        private RoomStatus status = RoomStatus.AVAILABLE;

        public Room(String roomId, String roomNumber, int floor, RoomType roomType, BigDecimal basePricePerNight) {
            this.roomId = Objects.requireNonNull(roomId);
            this.roomNumber = Objects.requireNonNull(roomNumber);
            this.floor = floor;
            this.roomType = Objects.requireNonNull(roomType);
            this.basePricePerNight = (basePricePerNight != null ? basePricePerNight : roomType.getDefaultNightlyRate())
                    .setScale(2, RoundingMode.HALF_UP);
        }

        public String getRoomId() { return roomId; }
        public String getRoomNumber() { return roomNumber; }
        public int getFloor() { return floor; }
        public RoomType getRoomType() { return roomType; }
        public BigDecimal getBasePricePerNight() { return basePricePerNight; }
        public ReentrantLock getLock() { return lock; }

        public RoomStatus getStatus() {
            lock.lock();
            try {
                return status;
            } finally {
                lock.unlock();
            }
        }

        public void setStatus(RoomStatus newStatus) {
            lock.lock();
            try {
                this.status = Objects.requireNonNull(newStatus);
            } finally {
                lock.unlock();
            }
        }

        /**
         * Caller may hold lock or call directly for thread-safe availability snapshot.
         */
        public boolean isAvailableFor(DateRange requested) {
            lock.lock();
            try {
                return isAvailableForUnsafe(requested);
            } finally {
                lock.unlock();
            }
        }

        boolean isAvailableForUnsafe(DateRange requested) {
            if (status == RoomStatus.MAINTENANCE) {
                return false;
            }
            for (Reservation existing : reservations) {
                if (existing.isActiveBlockingBooking() && existing.getDateRange().overlaps(requested)) {
                    return false;
                }
            }
            return true;
        }

        void addReservationUnsafe(Reservation reservation) {
            reservations.add(reservation);
        }

        public List<Reservation> getActiveReservationsSnapshot() {
            lock.lock();
            try {
                List<Reservation> active = new ArrayList<>();
                for (Reservation r : reservations) {
                    if (r.isActiveBlockingBooking()) {
                        active.add(r);
                    }
                }
                return active;
            } finally {
                lock.unlock();
            }
        }
    }

    public static final class Hotel {
        private final String hotelId;
        private final String name;
        private final String city;
        private final Map<String, Room> rooms = new ConcurrentHashMap<>();

        public Hotel(String hotelId, String name, String city) {
            this.hotelId = Objects.requireNonNull(hotelId);
            this.name = Objects.requireNonNull(name);
            this.city = Objects.requireNonNull(city);
        }

        public String getHotelId() { return hotelId; }
        public String getName() { return name; }
        public String getCity() { return city; }

        public void addRoom(Room room) {
            Objects.requireNonNull(room);
            if (rooms.putIfAbsent(room.getRoomId(), room) != null) {
                throw new IllegalArgumentException("Duplicate roomId: " + room.getRoomId());
            }
        }

        public Room getRoom(String roomId) {
            Room room = rooms.get(roomId);
            if (room == null) {
                throw new EntityNotFoundException("Room not found: " + roomId + " in hotel " + hotelId);
            }
            return room;
        }

        public List<Room> getAllRooms() {
            return new ArrayList<>(rooms.values());
        }

        public List<Room> findAvailableRooms(DateRange dateRange, RoomType optionalType) {
            Objects.requireNonNull(dateRange);
            List<Room> available = new ArrayList<>();
            for (Room room : rooms.values()) {
                if (optionalType != null && room.getRoomType() != optionalType) {
                    continue;
                }
                if (room.isAvailableFor(dateRange)) {
                    available.add(room);
                }
            }
            available.sort(Comparator.comparing(Room::getRoomNumber));
            return available;
        }
    }

    // ==================== Reservation Service ====================

    public static class HotelReservationService {
        private static final BigDecimal DEFAULT_TAX_RATE = new BigDecimal("0.10");

        private final Map<String, Hotel> hotels = new ConcurrentHashMap<>();
        private final Map<String, Reservation> reservations = new ConcurrentHashMap<>();
        private volatile RoomPricingStrategy pricingStrategy;
        private volatile CancellationPolicy cancellationPolicy;
        private final BigDecimal taxRate;

        public HotelReservationService(RoomPricingStrategy pricingStrategy, CancellationPolicy cancellationPolicy) {
            this(pricingStrategy, cancellationPolicy, DEFAULT_TAX_RATE);
        }

        public HotelReservationService(
                RoomPricingStrategy pricingStrategy,
                CancellationPolicy cancellationPolicy,
                BigDecimal taxRate) {
            this.pricingStrategy = Objects.requireNonNull(pricingStrategy);
            this.cancellationPolicy = Objects.requireNonNull(cancellationPolicy);
            this.taxRate = Objects.requireNonNull(taxRate);
        }

        public void setPricingStrategy(RoomPricingStrategy pricingStrategy) {
            this.pricingStrategy = Objects.requireNonNull(pricingStrategy);
        }

        public void setCancellationPolicy(CancellationPolicy cancellationPolicy) {
            this.cancellationPolicy = Objects.requireNonNull(cancellationPolicy);
        }

        public void registerHotel(Hotel hotel) {
            Objects.requireNonNull(hotel);
            if (hotels.putIfAbsent(hotel.getHotelId(), hotel) != null) {
                throw new IllegalArgumentException("Duplicate hotelId: " + hotel.getHotelId());
            }
        }

        public Hotel getHotel(String hotelId) {
            Hotel hotel = hotels.get(hotelId);
            if (hotel == null) {
                throw new EntityNotFoundException("Hotel not found: " + hotelId);
            }
            return hotel;
        }

        public Reservation getReservation(String reservationId) {
            Reservation r = reservations.get(reservationId);
            if (r == null) {
                throw new EntityNotFoundException("Reservation not found: " + reservationId);
            }
            return r;
        }

        public List<Room> searchAvailableRooms(String hotelId, DateRange dateRange, RoomType optionalType) {
            return getHotel(hotelId).findAvailableRooms(dateRange, optionalType);
        }

        public Reservation bookRoom(
                String hotelId,
                String roomId,
                Guest guest,
                DateRange dateRange,
                List<AddOnType> addOns) {
            List<Reservation> result = bookRooms(hotelId, List.of(roomId), guest, dateRange, addOns);
            return result.get(0);
        }

        /**
         * Atomic multi-room booking with canonical roomId lock ordering to prevent AB-BA deadlocks.
         */
        public List<Reservation> bookRooms(
                String hotelId,
                List<String> roomIds,
                Guest guest,
                DateRange dateRange,
                List<AddOnType> addOns) {
            Objects.requireNonNull(guest, "Guest is required");
            Objects.requireNonNull(dateRange, "DateRange is required");
            if (roomIds == null || roomIds.isEmpty()) {
                throw new IllegalArgumentException("At least one roomId is required");
            }

            Hotel hotel = getHotel(hotelId);
            List<Room> sortedRooms = roomIds.stream()
                    .distinct()
                    .map(hotel::getRoom)
                    .sorted(Comparator.comparing(Room::getRoomId))
                    .toList();

            if (sortedRooms.size() != roomIds.size()) {
                throw new IllegalArgumentException("Duplicate roomIds in group booking request");
            }

            List<Room> lockedRooms = new ArrayList<>(sortedRooms.size());
            try {
                for (Room room : sortedRooms) {
                    room.getLock().lock();
                    lockedRooms.add(room);
                }

                // Phase 1: Validate all rooms before committing any reservation (all-or-nothing)
                for (Room room : sortedRooms) {
                    if (!room.isAvailableForUnsafe(dateRange)) {
                        throw new RoomNotAvailableException(
                                "Room " + room.getRoomNumber() + " (" + room.getRoomId()
                                        + ") is unavailable for " + dateRange);
                    }
                }

                // Phase 2: Price and commit reservations
                RoomPricingStrategy activePricing = this.pricingStrategy;
                List<Reservation> created = new ArrayList<>(sortedRooms.size());
                for (Room room : sortedRooms) {
                    String resId = "RES-" + UUID.randomUUID().toString().substring(0, 8);
                    BookingComponent stay = applyAddOns(
                            new BaseRoomStay(room, dateRange, activePricing),
                            addOns);
                    Invoice invoice = new Invoice(resId, stay.getLineItems(), taxRate);
                    Reservation reservation = new Reservation(
                            resId, hotelId, room.getRoomId(), guest, dateRange, invoice);
                    room.addReservationUnsafe(reservation);
                    reservations.put(resId, reservation);
                    created.add(reservation);
                }
                return created;
            } finally {
                for (int i = lockedRooms.size() - 1; i >= 0; i--) {
                    lockedRooms.get(i).getLock().unlock();
                }
            }
        }

        public void checkIn(String reservationId) {
            Reservation reservation = getReservation(reservationId);
            Room room = getHotel(reservation.getHotelId()).getRoom(reservation.getRoomId());
            room.getLock().lock();
            try {
                if (reservation.getStatus() != ReservationStatus.CONFIRMED) {
                    throw new InvalidReservationStateException(
                            "Cannot check in reservation in state " + reservation.getStatus());
                }
                reservation.setStatus(ReservationStatus.CHECKED_IN);
            } finally {
                room.getLock().unlock();
            }
        }

        public void checkOut(String reservationId) {
            Reservation reservation = getReservation(reservationId);
            Room room = getHotel(reservation.getHotelId()).getRoom(reservation.getRoomId());
            room.getLock().lock();
            try {
                if (reservation.getStatus() != ReservationStatus.CHECKED_IN) {
                    throw new InvalidReservationStateException(
                            "Cannot check out reservation in state " + reservation.getStatus());
                }
                reservation.setStatus(ReservationStatus.CHECKED_OUT);
            } finally {
                room.getLock().unlock();
            }
        }

        public Invoice cancelReservation(String reservationId, LocalDate cancelDate) {
            Objects.requireNonNull(cancelDate);
            Reservation reservation = getReservation(reservationId);
            Room room = getHotel(reservation.getHotelId()).getRoom(reservation.getRoomId());
            room.getLock().lock();
            try {
                if (reservation.getStatus() != ReservationStatus.CONFIRMED) {
                    throw new InvalidReservationStateException(
                            "Only CONFIRMED reservations can be cancelled; current state: "
                                    + reservation.getStatus());
                }
                BigDecimal refund = cancellationPolicy.calculateRefund(reservation, cancelDate);
                reservation.markCancelled(refund);
                return reservation.getInvoice();
            } finally {
                room.getLock().unlock();
            }
        }
    }

    // ==================== Self-Test Suite ====================

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("FAILED: " + message);
        }
    }

    public static void main(String[] args) throws Exception {
        testHappyPathPricingDecoratorsAndBackToBack();
        testOverlapRejectionAndMaintenance();
        testCancellationPolicyTiersAndRebooking();
        testLifecycleAndInvalidTransitions();
        testMultiRoomDeadlockFreeConcurrentLocking();
        testConcurrentBookingRaceStress();
        System.out.println("ALL HotelReservationSystem TESTS PASSED!");
    }

    private static void testHappyPathPricingDecoratorsAndBackToBack() {
        RoomPricingStrategy pricing = new WeekendAndSeasonalPricingStrategy(
                new BigDecimal("1.25"),
                new BigDecimal("1.50"),
                EnumSet.of(Month.JULY, Month.DECEMBER));
        HotelReservationService service = new HotelReservationService(
                pricing, new TieredCancellationPolicy(), new BigDecimal("0.10"));

        Hotel hotel = new Hotel("H1", "Grand Horizon", "NYC");
        Room r101 = new Room("R101", "101", 1, RoomType.DOUBLE, new BigDecimal("200.00"));
        Room r102 = new Room("R102", "102", 1, RoomType.SUITE, new BigDecimal("400.00"));
        hotel.addRoom(r101);
        hotel.addRoom(r102);
        service.registerHotel(hotel);

        Guest alice = new Guest("G1", "Alice", "alice@example.com", "555-0101");
        // 2026-07-03 is Friday (weekend + July peak) -> 200 * 1.25 * 1.50 = 375.00
        // 2026-07-04 is Saturday (weekend + July peak) -> 200 * 1.25 * 1.50 = 375.00
        // Room subtotal = 750.00; Breakfast (2 * 25 = 50.00); AirportPickup (60.00) -> subtotal = 860.00
        // Tax 10% = 86.00; Total = 946.00
        DateRange julyStay = new DateRange(LocalDate.of(2026, 7, 3), LocalDate.of(2026, 7, 5));
        Reservation res = service.bookRoom(
                "H1", "R101", alice, julyStay,
                List.of(AddOnType.BREAKFAST, AddOnType.AIRPORT_PICKUP));

        check(res.getStatus() == ReservationStatus.CONFIRMED, "Reservation should be CONFIRMED");
        check(res.getInvoice().getSubtotal().compareTo(new BigDecimal("860.00")) == 0,
                "Expected subtotal 860.00, got " + res.getInvoice().getSubtotal());
        check(res.getInvoice().getTaxAmount().compareTo(new BigDecimal("86.00")) == 0,
                "Expected tax 86.00, got " + res.getInvoice().getTaxAmount());
        check(res.getInvoice().getTotalAmount().compareTo(new BigDecimal("946.00")) == 0,
                "Expected total 946.00, got " + res.getInvoice().getTotalAmount());

        // Back-to-back [2026-07-05, 2026-07-07) on the same room must succeed
        Guest bob = new Guest("G2", "Bob", "bob@example.com", "555-0102");
        DateRange backToBack = new DateRange(LocalDate.of(2026, 7, 5), LocalDate.of(2026, 7, 7));
        Reservation res2 = service.bookRoom("H1", "R101", bob, backToBack, List.of());
        check(res2.getStatus() == ReservationStatus.CONFIRMED, "Back-to-back booking must succeed");

        // Search available rooms for July 3-5 should only return R102
        List<Room> available = service.searchAvailableRooms("H1", julyStay, null);
        check(available.size() == 1 && available.get(0).getRoomId().equals("R102"),
                "Only R102 should be available for July 3-5");
    }

    private static void testOverlapRejectionAndMaintenance() {
        HotelReservationService service = new HotelReservationService(
                new StandardPricingStrategy(), new TieredCancellationPolicy());
        Hotel hotel = new Hotel("H1", "City Inn", "SF");
        Room r1 = new Room("R1", "101", 1, RoomType.SINGLE, new BigDecimal("100.00"));
        Room r2 = new Room("R2", "102", 1, RoomType.SINGLE, new BigDecimal("100.00"));
        hotel.addRoom(r1);
        hotel.addRoom(r2);
        service.registerHotel(hotel);

        Guest g = new Guest("G1", "Carol", "c@x.com", "123");
        service.bookRoom("H1", "R1", g, new DateRange(LocalDate.of(2026, 8, 10), LocalDate.of(2026, 8, 15)), List.of());

        boolean overlapThrew = false;
        try {
            service.bookRoom("H1", "R1", g, new DateRange(LocalDate.of(2026, 8, 14), LocalDate.of(2026, 8, 16)), List.of());
        } catch (RoomNotAvailableException e) {
            overlapThrew = true;
        }
        check(overlapThrew, "Overlapping booking must throw RoomNotAvailableException");

        boolean invalidRangeThrew = false;
        try {
            new DateRange(LocalDate.of(2026, 8, 15), LocalDate.of(2026, 8, 15));
        } catch (InvalidDateRangeException e) {
            invalidRangeThrew = true;
        }
        check(invalidRangeThrew, "Zero-night range must throw InvalidDateRangeException");

        r2.setStatus(RoomStatus.MAINTENANCE);
        boolean maintenanceThrew = false;
        try {
            service.bookRoom("H1", "R2", g, new DateRange(LocalDate.of(2026, 8, 10), LocalDate.of(2026, 8, 12)), List.of());
        } catch (RoomNotAvailableException e) {
            maintenanceThrew = true;
        }
        check(maintenanceThrew, "Maintenance room must reject booking");
    }

    private static void testCancellationPolicyTiersAndRebooking() {
        HotelReservationService service = new HotelReservationService(
                new StandardPricingStrategy(), new TieredCancellationPolicy(), new BigDecimal("0.00"));
        Hotel hotel = new Hotel("H1", "Sea View", "LA");
        hotel.addRoom(new Room("R1", "101", 1, RoomType.DOUBLE, new BigDecimal("100.00")));
        service.registerHotel(hotel);
        Guest g = new Guest("G1", "Dan", "d@x.com", "111");
        DateRange stay = new DateRange(LocalDate.of(2026, 9, 20), LocalDate.of(2026, 9, 22));

        // Tier 1: >= 7 days before -> 100% refund
        Reservation r1 = service.bookRoom("H1", "R1", g, stay, List.of());
        Invoice inv1 = service.cancelReservation(r1.getReservationId(), LocalDate.of(2026, 9, 10));
        check(inv1.getRefundedAmount().compareTo(new BigDecimal("200.00")) == 0, "Expected 100% refund");

        // Dates freed -> can rebook immediately
        Reservation r2 = service.bookRoom("H1", "R1", g, stay, List.of());
        // Tier 2: 2..6 days before -> 50% refund
        Invoice inv2 = service.cancelReservation(r2.getReservationId(), LocalDate.of(2026, 9, 16));
        check(inv2.getRefundedAmount().compareTo(new BigDecimal("100.00")) == 0, "Expected 50% refund");

        // Tier 3: < 2 days before -> 0% refund
        Reservation r3 = service.bookRoom("H1", "R1", g, stay, List.of());
        Invoice inv3 = service.cancelReservation(r3.getReservationId(), LocalDate.of(2026, 9, 19));
        check(inv3.getRefundedAmount().compareTo(new BigDecimal("0.00")) == 0, "Expected 0% refund");
    }

    private static void testLifecycleAndInvalidTransitions() {
        HotelReservationService service = new HotelReservationService(
                new StandardPricingStrategy(), new TieredCancellationPolicy());
        Hotel hotel = new Hotel("H1", "Alpine", "Denver");
        hotel.addRoom(new Room("R1", "101", 1, RoomType.SINGLE, new BigDecimal("120.00")));
        service.registerHotel(hotel);
        Guest g = new Guest("G1", "Eve", "e@x.com", "222");

        Reservation r = service.bookRoom("H1", "R1", g,
                new DateRange(LocalDate.of(2026, 10, 1), LocalDate.of(2026, 10, 3)), List.of());

        boolean checkoutBeforeCheckin = false;
        try {
            service.checkOut(r.getReservationId());
        } catch (InvalidReservationStateException e) {
            checkoutBeforeCheckin = true;
        }
        check(checkoutBeforeCheckin, "Check-out before check-in must fail");

        service.checkIn(r.getReservationId());
        check(r.getStatus() == ReservationStatus.CHECKED_IN, "Expected CHECKED_IN");

        boolean cancelAfterCheckin = false;
        try {
            service.cancelReservation(r.getReservationId(), LocalDate.of(2026, 10, 1));
        } catch (InvalidReservationStateException e) {
            cancelAfterCheckin = true;
        }
        check(cancelAfterCheckin, "Cancel after check-in must fail");

        service.checkOut(r.getReservationId());
        check(r.getStatus() == ReservationStatus.CHECKED_OUT, "Expected CHECKED_OUT");
    }

    private static void testMultiRoomDeadlockFreeConcurrentLocking() throws Exception {
        HotelReservationService service = new HotelReservationService(
                new StandardPricingStrategy(), new TieredCancellationPolicy());
        Hotel hotel = new Hotel("H1", "Summit", "Seattle");
        hotel.addRoom(new Room("R1", "101", 1, RoomType.DOUBLE, null));
        hotel.addRoom(new Room("R2", "102", 1, RoomType.DOUBLE, null));
        service.registerHotel(hotel);

        Guest g1 = new Guest("G1", "A", "a@x.com", "1");
        Guest g2 = new Guest("G2", "B", "b@x.com", "2");
        DateRange range = new DateRange(LocalDate.of(2026, 11, 1), LocalDate.of(2026, 11, 4));

        // Opposite room orders [R1, R2] vs [R2, R1] must never deadlock
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger successes = new AtomicInteger();

        Callable<Void> t1 = () -> {
            ready.countDown();
            start.await();
            try {
                service.bookRooms("H1", List.of("R1", "R2"), g1, range, List.of());
                successes.incrementAndGet();
            } catch (RoomNotAvailableException ignored) { }
            return null;
        };
        Callable<Void> t2 = () -> {
            ready.countDown();
            start.await();
            try {
                service.bookRooms("H1", List.of("R2", "R1"), g2, range, List.of());
                successes.incrementAndGet();
            } catch (RoomNotAvailableException ignored) { }
            return null;
        };

        Future<Void> f1 = pool.submit(t1);
        Future<Void> f2 = pool.submit(t2);
        ready.await();
        start.countDown();
        f1.get(5, TimeUnit.SECONDS);
        f2.get(5, TimeUnit.SECONDS);
        pool.shutdown();

        check(successes.get() == 1, "Exactly 1 multi-room booking should win without deadlock");
    }

    private static void testConcurrentBookingRaceStress() throws Exception {
        HotelReservationService service = new HotelReservationService(
                new StandardPricingStrategy(), new TieredCancellationPolicy());
        Hotel hotel = new Hotel("H1", "Metro", "Chicago");
        Room hotRoom = new Room("HOT", "999", 9, RoomType.SUITE, new BigDecimal("500.00"));
        hotel.addRoom(hotRoom);
        for (int i = 0; i < 20; i++) {
            hotel.addRoom(new Room("R" + i, String.valueOf(200 + i), 2, RoomType.DOUBLE, null));
        }
        service.registerHotel(hotel);

        int threads = 32;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger hotSuccess = new AtomicInteger();
        AtomicInteger hotRejected = new AtomicInteger();

        DateRange range = new DateRange(LocalDate.of(2026, 12, 24), LocalDate.of(2026, 12, 27));
        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            final int idx = i;
            futures.add(pool.submit(() -> {
                start.await();
                Guest g = new Guest("G" + idx, "Guest" + idx, "g" + idx + "@x.com", "000");
                try {
                    service.bookRoom("H1", "HOT", g, range, List.of(AddOnType.SPA_ACCESS));
                    hotSuccess.incrementAndGet();
                } catch (RoomNotAvailableException e) {
                    hotRejected.incrementAndGet();
                }
                if (idx < 20) {
                    service.bookRoom("H1", "R" + idx, g, range, List.of());
                }
                return null;
            }));
        }
        start.countDown();
        for (Future<?> f : futures) {
            f.get(10, TimeUnit.SECONDS);
        }
        pool.shutdown();

        check(hotSuccess.get() == 1, "Exactly 1 thread must win HOT room, got " + hotSuccess.get());
        check(hotRejected.get() == threads - 1, "All other 31 threads must be rejected");
        check(hotRoom.getActiveReservationsSnapshot().size() == 1, "HOT room must have exactly 1 active booking");
        for (int i = 0; i < 20; i++) {
            check(hotel.getRoom("R" + i).getActiveReservationsSnapshot().size() == 1,
                    "Independent room R" + i + " must succeed concurrently");
        }
    }
}
