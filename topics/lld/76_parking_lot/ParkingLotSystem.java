import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

public class ParkingLotSystem {

    // ========================== ENUMS & EXCEPTIONS ==========================

    public enum VehicleType {
        MOTORCYCLE,
        CAR,
        TRUCK,
        ELECTRIC_CAR
    }

    public enum SpotType {
        MOTORCYCLE(1),
        COMPACT(2),
        LARGE(3),
        ELECTRIC(2);

        private final int sizeRank;

        SpotType(int sizeRank) {
            this.sizeRank = sizeRank;
        }

        public int getSizeRank() {
            return sizeRank;
        }

        public boolean canFit(VehicleType vehicleType) {
            switch (vehicleType) {
                case MOTORCYCLE:
                    return true; // Motorcycle can fit in any spot
                case CAR:
                    return this == COMPACT || this == LARGE || this == ELECTRIC;
                case TRUCK:
                    return this == LARGE;
                case ELECTRIC_CAR:
                    return this == ELECTRIC || this == COMPACT || this == LARGE;
                default:
                    return false;
            }
        }

        public int fitPenalty(VehicleType vehicleType) {
            if (!canFit(vehicleType)) {
                return Integer.MAX_VALUE;
            }
            switch (vehicleType) {
                case MOTORCYCLE:
                    return this == MOTORCYCLE ? 0 : (this == COMPACT ? 1 : 2);
                case CAR:
                    return this == COMPACT ? 0 : (this == LARGE ? 1 : 2);
                case TRUCK:
                    return 0;
                case ELECTRIC_CAR:
                    return this == ELECTRIC ? 0 : (this == COMPACT ? 1 : 2);
                default:
                    return Integer.MAX_VALUE;
            }
        }
    }

    public enum TicketStatus {
        ACTIVE,
        PAID
    }

    public static class ParkingLotFullException extends RuntimeException {
        public ParkingLotFullException(String message) {
            super(message);
        }
    }

    public static class InvalidTicketException extends RuntimeException {
        public InvalidTicketException(String message) {
            super(message);
        }
    }

    public static class DuplicateVehicleException extends RuntimeException {
        public DuplicateVehicleException(String message) {
            super(message);
        }
    }

    public static class PaymentException extends RuntimeException {
        public PaymentException(String message) {
            super(message);
        }
    }

    // ========================== VEHICLE HIERARCHY & FACTORY ==========================

    public static abstract class Vehicle {
        private final String licensePlate;
        private final VehicleType type;

        protected Vehicle(String licensePlate, VehicleType type) {
            if (licensePlate == null || licensePlate.isBlank()) {
                throw new IllegalArgumentException("License plate must not be blank");
            }
            this.licensePlate = licensePlate.trim().toUpperCase();
            this.type = Objects.requireNonNull(type, "Vehicle type required");
        }

        public String getLicensePlate() {
            return licensePlate;
        }

        public VehicleType getType() {
            return type;
        }
    }

    public static final class Motorcycle extends Vehicle {
        public Motorcycle(String licensePlate) {
            super(licensePlate, VehicleType.MOTORCYCLE);
        }
    }

    public static final class Car extends Vehicle {
        public Car(String licensePlate) {
            super(licensePlate, VehicleType.CAR);
        }
    }

    public static final class Truck extends Vehicle {
        public Truck(String licensePlate) {
            super(licensePlate, VehicleType.TRUCK);
        }
    }

    public static final class ElectricCar extends Vehicle {
        private final boolean chargingRequested;

        public ElectricCar(String licensePlate, boolean chargingRequested) {
            super(licensePlate, VehicleType.ELECTRIC_CAR);
            this.chargingRequested = chargingRequested;
        }

        public boolean isChargingRequested() {
            return chargingRequested;
        }
    }

    public static final class VehicleFactory {
        private VehicleFactory() {
        }

        public static Vehicle create(VehicleType type, String licensePlate) {
            switch (type) {
                case MOTORCYCLE:
                    return new Motorcycle(licensePlate);
                case CAR:
                    return new Car(licensePlate);
                case TRUCK:
                    return new Truck(licensePlate);
                case ELECTRIC_CAR:
                    return new ElectricCar(licensePlate, true);
                default:
                    throw new IllegalArgumentException("Unsupported vehicle type: " + type);
            }
        }
    }

    // ========================== CORE ENTITIES ==========================

    public static final class ParkingSpot {
        private final String spotId;
        private final int floorNumber;
        private final int distanceFromEntrance;
        private final SpotType spotType;
        private final boolean chargerAvailable;
        private final ReentrantLock lock = new ReentrantLock();
        private Vehicle parkedVehicle;

        public ParkingSpot(String spotId, int floorNumber, int distanceFromEntrance, SpotType spotType) {
            this.spotId = Objects.requireNonNull(spotId);
            this.floorNumber = floorNumber;
            this.distanceFromEntrance = distanceFromEntrance;
            this.spotType = Objects.requireNonNull(spotType);
            this.chargerAvailable = (spotType == SpotType.ELECTRIC);
        }

        public boolean tryOccupy(Vehicle vehicle) {
            if (!spotType.canFit(vehicle.getType())) {
                return false;
            }
            lock.lock();
            try {
                if (parkedVehicle != null) {
                    return false;
                }
                this.parkedVehicle = vehicle;
                return true;
            } finally {
                lock.unlock();
            }
        }

        public Vehicle vacate() {
            lock.lock();
            try {
                Vehicle v = this.parkedVehicle;
                this.parkedVehicle = null;
                return v;
            } finally {
                lock.unlock();
            }
        }

        public boolean isOccupied() {
            lock.lock();
            try {
                return parkedVehicle != null;
            } finally {
                lock.unlock();
            }
        }

        public String getSpotId() {
            return spotId;
        }

        public int getFloorNumber() {
            return floorNumber;
        }

        public int getDistanceFromEntrance() {
            return distanceFromEntrance;
        }

        public SpotType getSpotType() {
            return spotType;
        }

        public boolean isChargerAvailable() {
            return chargerAvailable;
        }
    }

    public static final class ParkingFloor {
        private final int floorNumber;
        private final List<ParkingSpot> spots;
        private final EnumMap<SpotType, AtomicInteger> availableCounts = new EnumMap<>(SpotType.class);

        public ParkingFloor(int floorNumber, List<ParkingSpot> spots) {
            this.floorNumber = floorNumber;
            this.spots = Collections.unmodifiableList(new ArrayList<>(spots));
            for (SpotType type : SpotType.values()) {
                availableCounts.put(type, new AtomicInteger(0));
            }
            for (ParkingSpot spot : this.spots) {
                if (!spot.isOccupied()) {
                    availableCounts.get(spot.getSpotType()).incrementAndGet();
                }
            }
        }

        public int getFloorNumber() {
            return floorNumber;
        }

        public List<ParkingSpot> getSpots() {
            return spots;
        }

        public void decrementAvailable(SpotType type) {
            availableCounts.get(type).decrementAndGet();
        }

        public void incrementAvailable(SpotType type) {
            availableCounts.get(type).incrementAndGet();
        }

        public int getAvailableCount(SpotType type) {
            return availableCounts.get(type).get();
        }

        public int getTotalAvailable() {
            int sum = 0;
            for (AtomicInteger count : availableCounts.values()) {
                sum += count.get();
            }
            return sum;
        }
    }

    public static final class ParkingTicket {
        private final String ticketId;
        private final String licensePlate;
        private final VehicleType vehicleType;
        private final boolean chargingSession;
        private final ParkingSpot spot;
        private final String entryGateId;
        private final Instant entryTime;
        private final ReentrantLock stateLock = new ReentrantLock();
        private TicketStatus status = TicketStatus.ACTIVE;
        private Instant exitTime;
        private BigDecimal amountPaid;

        public ParkingTicket(
                String ticketId,
                Vehicle vehicle,
                ParkingSpot spot,
                String entryGateId,
                Instant entryTime) {
            this.ticketId = ticketId;
            this.licensePlate = vehicle.getLicensePlate();
            this.vehicleType = vehicle.getType();
            this.chargingSession = (vehicle instanceof ElectricCar)
                    && ((ElectricCar) vehicle).isChargingRequested()
                    && spot.isChargerAvailable();
            this.spot = spot;
            this.entryGateId = entryGateId;
            this.entryTime = entryTime;
        }

        public String getTicketId() {
            return ticketId;
        }

        public String getLicensePlate() {
            return licensePlate;
        }

        public VehicleType getVehicleType() {
            return vehicleType;
        }

        public boolean isChargingSession() {
            return chargingSession;
        }

        public ParkingSpot getSpot() {
            return spot;
        }

        public String getEntryGateId() {
            return entryGateId;
        }

        public Instant getEntryTime() {
            return entryTime;
        }

        public TicketStatus getStatus() {
            stateLock.lock();
            try {
                return status;
            } finally {
                stateLock.unlock();
            }
        }

        public void markPaid(Instant exitTime, BigDecimal amountPaid) {
            stateLock.lock();
            try {
                if (this.status == TicketStatus.PAID) {
                    throw new InvalidTicketException("Ticket already paid: " + ticketId);
                }
                this.status = TicketStatus.PAID;
                this.exitTime = exitTime;
                this.amountPaid = amountPaid;
            } finally {
                stateLock.unlock();
            }
        }

        public ReentrantLock getStateLock() {
            return stateLock;
        }

        public Instant getExitTime() {
            return exitTime;
        }

        public BigDecimal getAmountPaid() {
            return amountPaid;
        }
    }

    public static final class Receipt {
        private final String ticketId;
        private final String spotId;
        private final String exitGateId;
        private final Instant entryTime;
        private final Instant exitTime;
        private final BigDecimal amountCharged;

        public Receipt(String ticketId, String spotId, String exitGateId,
                       Instant entryTime, Instant exitTime, BigDecimal amountCharged) {
            this.ticketId = ticketId;
            this.spotId = spotId;
            this.exitGateId = exitGateId;
            this.entryTime = entryTime;
            this.exitTime = exitTime;
            this.amountCharged = amountCharged;
        }

        public String getTicketId() {
            return ticketId;
        }

        public String getSpotId() {
            return spotId;
        }

        public String getExitGateId() {
            return exitGateId;
        }

        public Instant getEntryTime() {
            return entryTime;
        }

        public Instant getExitTime() {
            return exitTime;
        }

        public BigDecimal getAmountCharged() {
            return amountCharged;
        }
    }

    // ========================== STRATEGIES ==========================

    public interface SpotAllocationStrategy {
        Optional<ParkingSpot> allocateSpot(List<ParkingFloor> floors, Vehicle vehicle, int gateFloor);
    }

    public static final class NearestFirstAllocationStrategy implements SpotAllocationStrategy {
        @Override
        public Optional<ParkingSpot> allocateSpot(List<ParkingFloor> floors, Vehicle vehicle, int gateFloor) {
            List<ParkingFloor> orderedFloors = new ArrayList<>(floors);
            orderedFloors.sort(Comparator.comparingInt(f -> Math.abs(f.getFloorNumber() - gateFloor)));

            for (ParkingFloor floor : orderedFloors) {
                List<ParkingSpot> candidates = new ArrayList<>();
                for (ParkingSpot spot : floor.getSpots()) {
                    if (spot.getSpotType().canFit(vehicle.getType()) && !spot.isOccupied()) {
                        candidates.add(spot);
                    }
                }
                candidates.sort(Comparator.comparingInt(ParkingSpot::getDistanceFromEntrance));
                for (ParkingSpot candidate : candidates) {
                    if (candidate.tryOccupy(vehicle)) {
                        floor.decrementAvailable(candidate.getSpotType());
                        return Optional.of(candidate);
                    }
                }
            }
            return Optional.empty();
        }
    }

    public static final class BestFitAllocationStrategy implements SpotAllocationStrategy {
        @Override
        public Optional<ParkingSpot> allocateSpot(List<ParkingFloor> floors, Vehicle vehicle, int gateFloor) {
            List<ParkingSpot> candidates = new ArrayList<>();
            Map<Integer, ParkingFloor> floorLookup = new ConcurrentHashMap<>();
            for (ParkingFloor floor : floors) {
                floorLookup.put(floor.getFloorNumber(), floor);
                for (ParkingSpot spot : floor.getSpots()) {
                    if (spot.getSpotType().canFit(vehicle.getType()) && !spot.isOccupied()) {
                        candidates.add(spot);
                    }
                }
            }
            candidates.sort(
                    Comparator.<ParkingSpot>comparingInt(s -> s.getSpotType().fitPenalty(vehicle.getType()))
                            .thenComparingInt(s -> Math.abs(s.getFloorNumber() - gateFloor))
                            .thenComparingInt(ParkingSpot::getDistanceFromEntrance)
            );
            for (ParkingSpot candidate : candidates) {
                if (candidate.tryOccupy(vehicle)) {
                    floorLookup.get(candidate.getFloorNumber()).decrementAvailable(candidate.getSpotType());
                    return Optional.of(candidate);
                }
            }
            return Optional.empty();
        }
    }

    public interface PricingStrategy {
        BigDecimal calculateFee(ParkingTicket ticket, Instant exitTime);
    }

    public static final class HourlyPricingStrategy implements PricingStrategy {
        private final EnumMap<SpotType, BigDecimal> hourlyRates;

        public HourlyPricingStrategy(Map<SpotType, BigDecimal> rates) {
            this.hourlyRates = new EnumMap<>(SpotType.class);
            this.hourlyRates.putAll(rates);
        }

        @Override
        public BigDecimal calculateFee(ParkingTicket ticket, Instant exitTime) {
            long minutes = Math.max(1, Duration.between(ticket.getEntryTime(), exitTime).toMinutes());
            long billableHours = (minutes + 59) / 60;
            BigDecimal rate = hourlyRates.getOrDefault(ticket.getSpot().getSpotType(), BigDecimal.valueOf(5));
            return rate.multiply(BigDecimal.valueOf(billableHours)).setScale(2, RoundingMode.HALF_UP);
        }
    }

    public static final class FlatPlusHourlyPricingStrategy implements PricingStrategy {
        private final BigDecimal baseFlatFee;
        private final long baseHoursIncluded;
        private final BigDecimal additionalHourlyRate;

        public FlatPlusHourlyPricingStrategy(BigDecimal baseFlatFee, long baseHoursIncluded, BigDecimal additionalHourlyRate) {
            this.baseFlatFee = baseFlatFee;
            this.baseHoursIncluded = baseHoursIncluded;
            this.additionalHourlyRate = additionalHourlyRate;
        }

        @Override
        public BigDecimal calculateFee(ParkingTicket ticket, Instant exitTime) {
            long minutes = Math.max(1, Duration.between(ticket.getEntryTime(), exitTime).toMinutes());
            long billableHours = (minutes + 59) / 60;
            if (billableHours <= baseHoursIncluded) {
                return baseFlatFee.setScale(2, RoundingMode.HALF_UP);
            }
            long extraHours = billableHours - baseHoursIncluded;
            return baseFlatFee.add(additionalHourlyRate.multiply(BigDecimal.valueOf(extraHours)))
                    .setScale(2, RoundingMode.HALF_UP);
        }
    }

    public static final class EVChargingAddonPricingStrategy implements PricingStrategy {
        private final PricingStrategy baseStrategy;
        private final BigDecimal chargingFlatAddon;
        private final BigDecimal chargingPerHourAddon;

        public EVChargingAddonPricingStrategy(
                PricingStrategy baseStrategy,
                BigDecimal chargingFlatAddon,
                BigDecimal chargingPerHourAddon) {
            this.baseStrategy = Objects.requireNonNull(baseStrategy);
            this.chargingFlatAddon = chargingFlatAddon;
            this.chargingPerHourAddon = chargingPerHourAddon;
        }

        @Override
        public BigDecimal calculateFee(ParkingTicket ticket, Instant exitTime) {
            BigDecimal baseFee = baseStrategy.calculateFee(ticket, exitTime);
            if (!ticket.isChargingSession()) {
                return baseFee;
            }
            long minutes = Math.max(1, Duration.between(ticket.getEntryTime(), exitTime).toMinutes());
            long billableHours = (minutes + 59) / 60;
            BigDecimal addon = chargingFlatAddon.add(
                    chargingPerHourAddon.multiply(BigDecimal.valueOf(billableHours)));
            return baseFee.add(addon).setScale(2, RoundingMode.HALF_UP);
        }
    }

    // ========================== PARKING LOT & GATES ==========================

    public static final class ParkingLot {
        private final String name;
        private final List<ParkingFloor> floors;
        private final Map<Integer, ParkingFloor> floorByNumber = new ConcurrentHashMap<>();
        private final Map<String, ParkingTicket> tickets = new ConcurrentHashMap<>();
        private final Map<String, String> activePlateToTicket = new ConcurrentHashMap<>();
        private final AtomicLong ticketSeq = new AtomicLong(1000);
        private volatile SpotAllocationStrategy allocationStrategy;
        private volatile PricingStrategy pricingStrategy;
        private volatile Clock clock;

        public ParkingLot(
                String name,
                List<ParkingFloor> floors,
                SpotAllocationStrategy allocationStrategy,
                PricingStrategy pricingStrategy,
                Clock clock) {
            this.name = name;
            this.floors = Collections.unmodifiableList(new ArrayList<>(floors));
            for (ParkingFloor floor : this.floors) {
                floorByNumber.put(floor.getFloorNumber(), floor);
            }
            this.allocationStrategy = Objects.requireNonNull(allocationStrategy);
            this.pricingStrategy = Objects.requireNonNull(pricingStrategy);
            this.clock = Objects.requireNonNull(clock);
        }

        public void setAllocationStrategy(SpotAllocationStrategy allocationStrategy) {
            this.allocationStrategy = Objects.requireNonNull(allocationStrategy);
        }

        public void setPricingStrategy(PricingStrategy pricingStrategy) {
            this.pricingStrategy = Objects.requireNonNull(pricingStrategy);
        }

        public void setClock(Clock clock) {
            this.clock = Objects.requireNonNull(clock);
        }

        public ParkingTicket admitVehicle(Vehicle vehicle, String entryGateId, int gateFloor) {
            String plate = vehicle.getLicensePlate();
            String pendingMarker = "PENDING-" + UUID.randomUUID();
            if (activePlateToTicket.putIfAbsent(plate, pendingMarker) != null) {
                throw new DuplicateVehicleException("Vehicle already inside lot: " + plate);
            }
            try {
                Optional<ParkingSpot> spotOpt = allocationStrategy.allocateSpot(floors, vehicle, gateFloor);
                if (spotOpt.isEmpty()) {
                    activePlateToTicket.remove(plate, pendingMarker);
                    throw new ParkingLotFullException("No compatible spot available for " + vehicle.getType());
                }
                String ticketId = "TKT-" + ticketSeq.incrementAndGet();
                ParkingTicket ticket = new ParkingTicket(ticketId, vehicle, spotOpt.get(), entryGateId, clock.instant());
                tickets.put(ticketId, ticket);
                activePlateToTicket.replace(plate, pendingMarker, ticketId);
                return ticket;
            } catch (RuntimeException ex) {
                activePlateToTicket.remove(plate, pendingMarker);
                throw ex;
            }
        }

        public BigDecimal quoteFee(String ticketId) {
            ParkingTicket ticket = tickets.get(ticketId);
            if (ticket == null) {
                throw new InvalidTicketException("Unknown ticket: " + ticketId);
            }
            return pricingStrategy.calculateFee(ticket, clock.instant());
        }

        public Receipt exitVehicle(String ticketId, String exitGateId, BigDecimal paymentOffered) {
            ParkingTicket ticket = tickets.get(ticketId);
            if (ticket == null) {
                throw new InvalidTicketException("Unknown ticket: " + ticketId);
            }
            ReentrantLock tLock = ticket.getStateLock();
            tLock.lock();
            try {
                if (ticket.getStatus() == TicketStatus.PAID) {
                    throw new InvalidTicketException("Ticket already processed: " + ticketId);
                }
                Instant exitTime = clock.instant();
                BigDecimal fee = pricingStrategy.calculateFee(ticket, exitTime);
                if (paymentOffered == null || paymentOffered.compareTo(fee) < 0) {
                    throw new PaymentException("Insufficient payment. Required=" + fee + ", offered=" + paymentOffered);
                }
                ticket.markPaid(exitTime, fee);
                ParkingSpot spot = ticket.getSpot();
                spot.vacate();
                floorByNumber.get(spot.getFloorNumber()).incrementAvailable(spot.getSpotType());
                activePlateToTicket.remove(ticket.getLicensePlate(), ticketId);
                return new Receipt(ticketId, spot.getSpotId(), exitGateId, ticket.getEntryTime(), exitTime, fee);
            } finally {
                tLock.unlock();
            }
        }

        public int getTotalAvailableSpots() {
            return floors.stream().mapToInt(ParkingFloor::getTotalAvailable).sum();
        }

        public int getAvailableSpots(SpotType type) {
            return floors.stream().mapToInt(f -> f.getAvailableCount(type)).sum();
        }

        public int getActiveVehicleCount() {
            return activePlateToTicket.size();
        }

        public String getName() {
            return name;
        }
    }

    public static final class EntryGate {
        private final String gateId;
        private final int floorNumber;
        private final ParkingLot parkingLot;

        public EntryGate(String gateId, int floorNumber, ParkingLot parkingLot) {
            this.gateId = gateId;
            this.floorNumber = floorNumber;
            this.parkingLot = parkingLot;
        }

        public ParkingTicket enter(Vehicle vehicle) {
            return parkingLot.admitVehicle(vehicle, gateId, floorNumber);
        }
    }

    public static final class ExitGate {
        private final String gateId;
        private final ParkingLot parkingLot;

        public ExitGate(String gateId, ParkingLot parkingLot) {
            this.gateId = gateId;
            this.parkingLot = parkingLot;
        }

        public BigDecimal quote(String ticketId) {
            return parkingLot.quoteFee(ticketId);
        }

        public Receipt exit(String ticketId, BigDecimal payment) {
            return parkingLot.exitVehicle(ticketId, gateId, payment);
        }
    }

    // ========================== SELF-TEST HARNESS ==========================

    private static final class MutableClock extends Clock {
        private Instant current;

        MutableClock(Instant start) {
            this.current = start;
        }

        void advance(Duration d) {
            this.current = this.current.plus(d);
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return current;
        }
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("FAIL: " + message);
        }
    }

    private static ParkingLot buildSampleLot(MutableClock clock, SpotAllocationStrategy alloc, PricingStrategy pricing) {
        List<ParkingSpot> f1Spots = List.of(
                new ParkingSpot("F1-M1", 1, 1, SpotType.MOTORCYCLE),
                new ParkingSpot("F1-C1", 1, 2, SpotType.COMPACT),
                new ParkingSpot("F1-E1", 1, 3, SpotType.ELECTRIC),
                new ParkingSpot("F1-L1", 1, 4, SpotType.LARGE)
        );
        List<ParkingSpot> f2Spots = List.of(
                new ParkingSpot("F2-C1", 2, 1, SpotType.COMPACT),
                new ParkingSpot("F2-L1", 2, 2, SpotType.LARGE),
                new ParkingSpot("F2-E1", 2, 3, SpotType.ELECTRIC)
        );
        return new ParkingLot("CentralPlaza",
                List.of(new ParkingFloor(1, f1Spots), new ParkingFloor(2, f2Spots)),
                alloc, pricing, clock);
    }

    public static void main(String[] args) throws Exception {
        MutableClock clock = new MutableClock(Instant.parse("2026-01-01T10:00:00Z"));
        Map<SpotType, BigDecimal> rates = Map.of(
                SpotType.MOTORCYCLE, BigDecimal.valueOf(2),
                SpotType.COMPACT, BigDecimal.valueOf(5),
                SpotType.LARGE, BigDecimal.valueOf(10),
                SpotType.ELECTRIC, BigDecimal.valueOf(6)
        );
        PricingStrategy evPricing = new EVChargingAddonPricingStrategy(
                new HourlyPricingStrategy(rates),
                BigDecimal.valueOf(3),
                BigDecimal.valueOf(2));

        // 1. Happy path + BestFit strategy + EV charging addon
        ParkingLot lot = buildSampleLot(clock, new BestFitAllocationStrategy(), evPricing);
        EntryGate g1 = new EntryGate("ENTRY-1", 1, lot);
        ExitGate x1 = new ExitGate("EXIT-1", lot);

        check(lot.getTotalAvailableSpots() == 7, "Initial spot count should be 7");
        Vehicle car = VehicleFactory.create(VehicleType.CAR, "ka01ab1234");
        Vehicle ev = VehicleFactory.create(VehicleType.ELECTRIC_CAR, "ka01ev9999");

        ParkingTicket carTkt = g1.enter(car);
        check(carTkt.getSpot().getSpotId().equals("F1-C1"), "BestFit should pick F1-C1 for CAR");
        ParkingTicket evTkt = g1.enter(ev);
        check(evTkt.getSpot().getSpotId().equals("F1-E1"), "BestFit should pick F1-E1 for EV");
        check(evTkt.isChargingSession(), "EV on ELECTRIC spot should enable charging session");

        clock.advance(Duration.ofMinutes(95)); // 2 billable hours
        BigDecimal carQuote = x1.quote(carTkt.getTicketId());
        check(carQuote.compareTo(new BigDecimal("10.00")) == 0, "CAR 2h compact fee should be 10.00");
        BigDecimal evQuote = x1.quote(evTkt.getTicketId());
        // Base 6*2=12 + charging flat 3 + 2*2=4 => 19.00
        check(evQuote.compareTo(new BigDecimal("19.00")) == 0, "EV 2h fee with charging should be 19.00");

        Receipt carReceipt = x1.exit(carTkt.getTicketId(), new BigDecimal("10.00"));
        check(carReceipt.getAmountCharged().compareTo(new BigDecimal("10.00")) == 0, "Car receipt fee match");
        check(lot.getTotalAvailableSpots() == 6, "Available spots should increase back to 6 after exit");

        // 2. Runtime strategy swapping (NearestFirst & FlatPlusHourly)
        lot.setAllocationStrategy(new NearestFirstAllocationStrategy());
        lot.setPricingStrategy(new FlatPlusHourlyPricingStrategy(BigDecimal.valueOf(8), 2, BigDecimal.valueOf(4)));
        Vehicle moto = VehicleFactory.create(VehicleType.MOTORCYCLE, "KA01M1111");
        ParkingTicket motoTkt = g1.enter(moto);
        check(motoTkt.getSpot().getSpotId().equals("F1-M1"), "NearestFirst picks F1-M1 at distance 1");
        clock.advance(Duration.ofHours(4));
        Receipt motoReceipt = x1.exit(motoTkt.getTicketId(), new BigDecimal("20.00"));
        // 4 hours: 2 base (8) + 2 extra * 4 = 16.00
        check(motoReceipt.getAmountCharged().compareTo(new BigDecimal("16.00")) == 0, "FlatPlusHourly 4h fee should be 16.00");

        // 3. Edge cases: duplicate plate, insufficient payment, double exit, lot full
        boolean duplicateCaught = false;
        try {
            g1.enter(VehicleFactory.create(VehicleType.CAR, "KA01EV9999"));
        } catch (DuplicateVehicleException ex) {
            duplicateCaught = true;
        }
        check(duplicateCaught, "Duplicate active license plate must be rejected");

        boolean underpayCaught = false;
        try {
            x1.exit(evTkt.getTicketId(), BigDecimal.ONE);
        } catch (PaymentException ex) {
            underpayCaught = true;
        }
        check(underpayCaught, "Underpayment must throw PaymentException");
        x1.exit(evTkt.getTicketId(), new BigDecimal("100.00"));

        boolean doubleExitCaught = false;
        try {
            x1.exit(evTkt.getTicketId(), new BigDecimal("100.00"));
        } catch (InvalidTicketException ex) {
            doubleExitCaught = true;
        }
        check(doubleExitCaught, "Double exit on same ticket must fail");

        // Fill all LARGE spots (2 total) and verify 3rd truck gets ParkingLotFullException
        g1.enter(VehicleFactory.create(VehicleType.TRUCK, "TRK1"));
        g1.enter(VehicleFactory.create(VehicleType.TRUCK, "TRK2"));
        boolean fullCaught = false;
        try {
            g1.enter(VehicleFactory.create(VehicleType.TRUCK, "TRK3"));
        } catch (ParkingLotFullException ex) {
            fullCaught = true;
        }
        check(fullCaught, "3rd truck must fail when all LARGE spots occupied");

        // 4. Multi-threaded concurrency stress test across multiple entry/exit gates
        int totalSpots = 40;
        List<ParkingSpot> stressSpots = new ArrayList<>();
        for (int i = 0; i < totalSpots; i++) {
            stressSpots.add(new ParkingSpot("S-" + i, (i / 20) + 1, i % 20, SpotType.COMPACT));
        }
        ParkingLot stressLot = new ParkingLot(
                "StressLot",
                List.of(
                        new ParkingFloor(1, stressSpots.subList(0, 20)),
                        new ParkingFloor(2, stressSpots.subList(20, 40))),
                new BestFitAllocationStrategy(),
                new HourlyPricingStrategy(rates),
                clock);

        EntryGate gateA = new EntryGate("GA", 1, stressLot);
        EntryGate gateB = new EntryGate("GB", 2, stressLot);
        ExitGate exitA = new ExitGate("XA", stressLot);
        ExitGate exitB = new ExitGate("XB", stressLot);

        int numThreads = 16;
        int opsPerThread = 25;
        ExecutorService pool = Executors.newFixedThreadPool(numThreads);
        CountDownLatch startLatch = new CountDownLatch(1);
        ConcurrentHashMap<String, Boolean> spotCollisions = new ConcurrentHashMap<>();
        AtomicInteger successfulCycles = new AtomicInteger(0);
        AtomicBoolean raceDetected = new AtomicBoolean(false);

        List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < numThreads; t++) {
            final int tid = t;
            futures.add(pool.submit((Callable<Void>) () -> {
                startLatch.await();
                EntryGate entry = (tid % 2 == 0) ? gateA : gateB;
                ExitGate exit = (tid % 2 == 0) ? exitA : exitB;
                for (int i = 0; i < opsPerThread; i++) {
                    String plate = "C-" + tid + "-" + i;
                    try {
                        ParkingTicket ticket = entry.enter(VehicleFactory.create(VehicleType.CAR, plate));
                        String sid = ticket.getSpot().getSpotId();
                        if (spotCollisions.putIfAbsent(sid, Boolean.TRUE) != null) {
                            raceDetected.set(true);
                        }
                        BigDecimal fee = exit.quote(ticket.getTicketId());
                        spotCollisions.remove(sid);
                        exit.exit(ticket.getTicketId(), fee);
                        successfulCycles.incrementAndGet();
                    } catch (ParkingLotFullException ignored) {
                        // Acceptable under burst contention if >40 active simultaneously
                    }
                }
                return null;
            }));
        }

        startLatch.countDown();
        for (Future<?> f : futures) {
            f.get(10, TimeUnit.SECONDS);
        }
        pool.shutdown();

        check(!raceDetected.get(), "No two concurrent vehicles may occupy the same spotId simultaneously");
        check(successfulCycles.get() == numThreads * opsPerThread,
                "All 400 entry-exit cycles should complete without spot loss (got " + successfulCycles.get() + ")");
        check(stressLot.getTotalAvailableSpots() == totalSpots,
                "All spots must be free after stress test, got " + stressLot.getTotalAvailableSpots());
        check(stressLot.getActiveVehicleCount() == 0, "Zero active vehicles should remain");

        System.out.println("ParkingLotSystem: ALL TESTS PASSED (cycles=" + successfulCycles.get() + ")");
    }
}
