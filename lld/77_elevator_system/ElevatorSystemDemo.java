import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

public class ElevatorSystemDemo {

    // ========================== ENUMS & EXCEPTIONS ==========================

    public enum Direction {
        UP,
        DOWN
    }

    public enum ElevatorState {
        IDLE,
        MOVING_UP,
        MOVING_DOWN,
        MAINTENANCE
    }

    public enum DoorState {
        CLOSED,
        OPEN
    }

    public enum StepOutcome {
        IDLE,
        MOVED,
        ARRIVED_DOOR_OPENED,
        DOOR_CLOSED,
        OVERLOAD_HOLD,
        MAINTENANCE
    }

    public static class InvalidFloorException extends RuntimeException {
        public InvalidFloorException(String message) {
            super(message);
        }
    }

    public static class ElevatorUnavailableException extends RuntimeException {
        public ElevatorUnavailableException(String message) {
            super(message);
        }
    }

    // ========================== REQUESTS & SNAPSHOTS ==========================

    public static final class ExternalRequest {
        private final int floor;
        private final Direction direction;

        public ExternalRequest(int floor, Direction direction) {
            this.floor = floor;
            this.direction = Objects.requireNonNull(direction);
        }

        public int getFloor() {
            return floor;
        }

        public Direction getDirection() {
            return direction;
        }
    }

    public static final class InternalRequest {
        private final int elevatorId;
        private final int destinationFloor;

        public InternalRequest(int elevatorId, int destinationFloor) {
            this.elevatorId = elevatorId;
            this.destinationFloor = destinationFloor;
        }

        public int getElevatorId() {
            return elevatorId;
        }

        public int getDestinationFloor() {
            return destinationFloor;
        }
    }

    public static final class ElevatorSnapshot {
        private final int id;
        private final int currentFloor;
        private final ElevatorState state;
        private final DoorState doorState;
        private final int pendingStops;
        private final Integer highestUpStop;
        private final Integer lowestDownStop;

        public ElevatorSnapshot(
                int id,
                int currentFloor,
                ElevatorState state,
                DoorState doorState,
                int pendingStops,
                Integer highestUpStop,
                Integer lowestDownStop) {
            this.id = id;
            this.currentFloor = currentFloor;
            this.state = state;
            this.doorState = doorState;
            this.pendingStops = pendingStops;
            this.highestUpStop = highestUpStop;
            this.lowestDownStop = lowestDownStop;
        }

        public int getId() {
            return id;
        }

        public int getCurrentFloor() {
            return currentFloor;
        }

        public ElevatorState getState() {
            return state;
        }

        public DoorState getDoorState() {
            return doorState;
        }

        public int getPendingStops() {
            return pendingStops;
        }

        public Integer getHighestUpStop() {
            return highestUpStop;
        }

        public Integer getLowestDownStop() {
            return lowestDownStop;
        }
    }

    // ========================== ELEVATOR CAR ==========================

    public static final class ElevatorCar {
        private final int id;
        private final int minFloor;
        private final int maxFloor;
        private final int maxCapacityKg;
        private final ReentrantLock lock = new ReentrantLock();

        private int currentFloor;
        private ElevatorState state = ElevatorState.IDLE;
        private DoorState doorState = DoorState.CLOSED;
        private int currentLoadKg = 0;

        private final TreeSet<Integer> upStops = new TreeSet<>();
        private final TreeSet<Integer> downStops = new TreeSet<>(Comparator.reverseOrder());
        private final List<Integer> visitedHistory = new ArrayList<>();

        public ElevatorCar(int id, int minFloor, int maxFloor, int initialFloor, int maxCapacityKg) {
            if (minFloor > maxFloor || initialFloor < minFloor || initialFloor > maxFloor) {
                throw new IllegalArgumentException("Invalid floor bounds");
            }
            if (maxCapacityKg <= 0) {
                throw new IllegalArgumentException("Capacity must be positive");
            }
            this.id = id;
            this.minFloor = minFloor;
            this.maxFloor = maxFloor;
            this.currentFloor = initialFloor;
            this.maxCapacityKg = maxCapacityKg;
        }

        public int getId() {
            return id;
        }

        public void validateFloor(int floor) {
            if (floor < minFloor || floor > maxFloor) {
                throw new InvalidFloorException(
                        "Floor " + floor + " outside [" + minFloor + ", " + maxFloor + "]");
            }
        }

        public void addStop(int floor) {
            validateFloor(floor);
            lock.lock();
            try {
                if (state == ElevatorState.MAINTENANCE) {
                    throw new ElevatorUnavailableException("Elevator " + id + " is in MAINTENANCE");
                }
                if (floor > currentFloor) {
                    upStops.add(floor);
                    if (state == ElevatorState.IDLE) {
                        state = ElevatorState.MOVING_UP;
                    }
                } else if (floor < currentFloor) {
                    downStops.add(floor);
                    if (state == ElevatorState.IDLE) {
                        state = ElevatorState.MOVING_DOWN;
                    }
                } else {
                    if (state == ElevatorState.MOVING_DOWN) {
                        downStops.add(floor);
                    } else {
                        upStops.add(floor);
                    }
                }
            } finally {
                lock.unlock();
            }
        }

        public void setLoadKg(int loadKg) {
            if (loadKg < 0) {
                throw new IllegalArgumentException("Load cannot be negative");
            }
            lock.lock();
            try {
                this.currentLoadKg = loadKg;
                if (this.currentLoadKg > this.maxCapacityKg) {
                    this.doorState = DoorState.OPEN;
                }
            } finally {
                lock.unlock();
            }
        }

        public boolean isOverloaded() {
            lock.lock();
            try {
                return currentLoadKg > maxCapacityKg;
            } finally {
                lock.unlock();
            }
        }

        public void enterMaintenance() {
            lock.lock();
            try {
                upStops.clear();
                downStops.clear();
                doorState = DoorState.CLOSED;
                state = ElevatorState.MAINTENANCE;
            } finally {
                lock.unlock();
            }
        }

        public void exitMaintenance() {
            lock.lock();
            try {
                if (state == ElevatorState.MAINTENANCE) {
                    state = ElevatorState.IDLE;
                }
            } finally {
                lock.unlock();
            }
        }

        public StepOutcome step() {
            lock.lock();
            try {
                if (state == ElevatorState.MAINTENANCE) {
                    return StepOutcome.MAINTENANCE;
                }
                if (currentLoadKg > maxCapacityKg) {
                    doorState = DoorState.OPEN;
                    return StepOutcome.OVERLOAD_HOLD;
                }
                if (doorState == DoorState.OPEN) {
                    doorState = DoorState.CLOSED;
                    refreshDirectionAfterStopLocked();
                    return StepOutcome.DOOR_CLOSED;
                }

                // Check if requested stop is already at currentFloor
                if (state == ElevatorState.MOVING_UP || state == ElevatorState.IDLE) {
                    if (upStops.remove(currentFloor)) {
                        doorState = DoorState.OPEN;
                        visitedHistory.add(currentFloor);
                        refreshDirectionAfterStopLocked();
                        return StepOutcome.ARRIVED_DOOR_OPENED;
                    }
                }
                if (state == ElevatorState.MOVING_DOWN || state == ElevatorState.IDLE) {
                    if (downStops.remove(currentFloor)) {
                        doorState = DoorState.OPEN;
                        visitedHistory.add(currentFloor);
                        refreshDirectionAfterStopLocked();
                        return StepOutcome.ARRIVED_DOOR_OPENED;
                    }
                }

                refreshDirectionAfterStopLocked();
                if (state == ElevatorState.IDLE) {
                    return StepOutcome.IDLE;
                }

                if (state == ElevatorState.MOVING_UP) {
                    currentFloor++;
                    if (upStops.remove(currentFloor)) {
                        doorState = DoorState.OPEN;
                        visitedHistory.add(currentFloor);
                        refreshDirectionAfterStopLocked();
                        return StepOutcome.ARRIVED_DOOR_OPENED;
                    }
                    return StepOutcome.MOVED;
                }

                if (state == ElevatorState.MOVING_DOWN) {
                    currentFloor--;
                    if (downStops.remove(currentFloor)) {
                        doorState = DoorState.OPEN;
                        visitedHistory.add(currentFloor);
                        refreshDirectionAfterStopLocked();
                        return StepOutcome.ARRIVED_DOOR_OPENED;
                    }
                    return StepOutcome.MOVED;
                }
                return StepOutcome.IDLE;
            } finally {
                lock.unlock();
            }
        }

        private void refreshDirectionAfterStopLocked() {
            if (state == ElevatorState.MOVING_UP) {
                if (upStops.isEmpty()) {
                    state = downStops.isEmpty() ? ElevatorState.IDLE : ElevatorState.MOVING_DOWN;
                }
            } else if (state == ElevatorState.MOVING_DOWN) {
                if (downStops.isEmpty()) {
                    state = upStops.isEmpty() ? ElevatorState.IDLE : ElevatorState.MOVING_UP;
                }
            } else if (state == ElevatorState.IDLE) {
                if (!upStops.isEmpty()) {
                    state = ElevatorState.MOVING_UP;
                } else if (!downStops.isEmpty()) {
                    state = ElevatorState.MOVING_DOWN;
                }
            }
        }

        public ElevatorSnapshot getSnapshot() {
            lock.lock();
            try {
                return new ElevatorSnapshot(
                        id,
                        currentFloor,
                        state,
                        doorState,
                        upStops.size() + downStops.size(),
                        upStops.isEmpty() ? null : upStops.last(),
                        downStops.isEmpty() ? null : downStops.last());
            } finally {
                lock.unlock();
            }
        }

        public List<Integer> getVisitedHistory() {
            lock.lock();
            try {
                return Collections.unmodifiableList(new ArrayList<>(visitedHistory));
            } finally {
                lock.unlock();
            }
        }
    }

    // ========================== SCHEDULING STRATEGIES ==========================

    public interface ElevatorSchedulerStrategy {
        Optional<ElevatorCar> selectElevator(List<ElevatorCar> elevators, ExternalRequest request);
    }

    public static final class ScanLookSchedulerStrategy implements ElevatorSchedulerStrategy {
        @Override
        public Optional<ElevatorCar> selectElevator(List<ElevatorCar> elevators, ExternalRequest request) {
            ElevatorCar best = null;
            int bestScore = Integer.MAX_VALUE;

            for (ElevatorCar car : elevators) {
                ElevatorSnapshot snap = car.getSnapshot();
                if (snap.getState() == ElevatorState.MAINTENANCE) {
                    continue;
                }
                int score = computeLookCost(snap, request);
                if (score < bestScore) {
                    bestScore = score;
                    best = car;
                }
            }
            return Optional.ofNullable(best);
        }

        private int computeLookCost(ElevatorSnapshot snap, ExternalRequest req) {
            int cur = snap.getCurrentFloor();
            int target = req.getFloor();
            ElevatorState state = snap.getState();

            if (state == ElevatorState.IDLE) {
                return Math.abs(cur - target) + 1;
            }
            if (state == ElevatorState.MOVING_UP && req.getDirection() == Direction.UP && target >= cur) {
                return target - cur; // On the way UP
            }
            if (state == ElevatorState.MOVING_DOWN && req.getDirection() == Direction.DOWN && target <= cur) {
                return cur - target; // On the way DOWN
            }
            // Otherwise, must finish current sweep and reverse
            int turnaroundCost;
            if (state == ElevatorState.MOVING_UP) {
                int top = snap.getHighestUpStop() != null ? Math.max(cur, snap.getHighestUpStop()) : cur;
                turnaroundCost = (top - cur) + Math.abs(top - target);
            } else {
                int bottom = snap.getLowestDownStop() != null ? Math.min(cur, snap.getLowestDownStop()) : cur;
                turnaroundCost = (cur - bottom) + Math.abs(target - bottom);
            }
            return turnaroundCost + 100 + snap.getPendingStops();
        }
    }

    public static final class NearestIdleSchedulerStrategy implements ElevatorSchedulerStrategy {
        @Override
        public Optional<ElevatorCar> selectElevator(List<ElevatorCar> elevators, ExternalRequest request) {
            ElevatorCar bestIdle = null;
            int bestIdleDist = Integer.MAX_VALUE;
            ElevatorCar bestFallback = null;
            int bestFallbackScore = Integer.MAX_VALUE;

            for (ElevatorCar car : elevators) {
                ElevatorSnapshot snap = car.getSnapshot();
                if (snap.getState() == ElevatorState.MAINTENANCE) {
                    continue;
                }
                int dist = Math.abs(snap.getCurrentFloor() - request.getFloor());
                if (snap.getState() == ElevatorState.IDLE) {
                    if (dist < bestIdleDist) {
                        bestIdleDist = dist;
                        bestIdle = car;
                    }
                } else {
                    int score = dist + snap.getPendingStops() * 2;
                    if (score < bestFallbackScore) {
                        bestFallbackScore = score;
                        bestFallback = car;
                    }
                }
            }
            return Optional.ofNullable(bestIdle != null ? bestIdle : bestFallback);
        }
    }

    // ========================== CONTROLLER ==========================

    public static final class ElevatorController {
        private final List<ElevatorCar> elevators;
        private final Map<Integer, ElevatorCar> byId = new ConcurrentHashMap<>();
        private volatile ElevatorSchedulerStrategy schedulerStrategy;

        public ElevatorController(List<ElevatorCar> elevators, ElevatorSchedulerStrategy schedulerStrategy) {
            if (elevators == null || elevators.isEmpty()) {
                throw new IllegalArgumentException("At least one elevator required");
            }
            this.elevators = Collections.unmodifiableList(new ArrayList<>(elevators));
            for (ElevatorCar car : this.elevators) {
                byId.put(car.getId(), car);
            }
            this.schedulerStrategy = Objects.requireNonNull(schedulerStrategy);
        }

        public void setSchedulerStrategy(ElevatorSchedulerStrategy schedulerStrategy) {
            this.schedulerStrategy = Objects.requireNonNull(schedulerStrategy);
        }

        public int handleExternalRequest(ExternalRequest request) {
            // Validate bounds against first car (all share building bounds)
            elevators.get(0).validateFloor(request.getFloor());
            // Retry briefly in case chosen elevator entered maintenance concurrently
            for (int attempt = 0; attempt < 3; attempt++) {
                ElevatorCar chosen = schedulerStrategy.selectElevator(elevators, request)
                        .orElseThrow(() -> new ElevatorUnavailableException("No operational elevators available"));
                try {
                    chosen.addStop(request.getFloor());
                    return chosen.getId();
                } catch (ElevatorUnavailableException retryIfMaintenance) {
                    // Loop and re-select another elevator
                }
            }
            throw new ElevatorUnavailableException("All candidate elevators unavailable");
        }

        public void handleInternalRequest(InternalRequest request) {
            ElevatorCar car = byId.get(request.getElevatorId());
            if (car == null) {
                throw new IllegalArgumentException("Unknown elevator id: " + request.getElevatorId());
            }
            car.addStop(request.getDestinationFloor());
        }

        public void stepAll() {
            for (ElevatorCar car : elevators) {
                car.step();
            }
        }

        public boolean allIdleOrMaintenance() {
            for (ElevatorCar car : elevators) {
                ElevatorSnapshot s = car.getSnapshot();
                if (s.getState() != ElevatorState.IDLE && s.getState() != ElevatorState.MAINTENANCE) {
                    return false;
                }
                if (s.getDoorState() == DoorState.OPEN || s.getPendingStops() > 0) {
                    return false;
                }
            }
            return true;
        }

        public ElevatorCar getElevator(int id) {
            return byId.get(id);
        }
    }

    // ========================== SELF-TEST HARNESS ==========================

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("FAIL: " + message);
        }
    }

    public static void main(String[] args) throws Exception {
        // 1. Happy path: SCAN/LOOK picks elevator already moving toward caller
        ElevatorCar e1 = new ElevatorCar(1, 0, 10, 2, 700);
        ElevatorCar e2 = new ElevatorCar(2, 0, 10, 8, 700);
        ElevatorController controller = new ElevatorController(
                List.of(e1, e2), new ScanLookSchedulerStrategy());

        // Start e1 moving UP toward floor 9
        controller.handleInternalRequest(new InternalRequest(1, 9));
        controller.stepAll(); // e1 moves to floor 3
        check(e1.getSnapshot().getCurrentFloor() == 3, "E1 should be at floor 3");
        check(e1.getSnapshot().getState() == ElevatorState.MOVING_UP, "E1 should be MOVING_UP");

        // Caller on floor 5 going UP: SCAN/LOOK should assign E1 (2 floors away on the way up) over E2 (idle at 8)
        int assignedId = controller.handleExternalRequest(new ExternalRequest(5, Direction.UP));
        check(assignedId == 1, "SCAN/LOOK should assign E1 moving up through floor 5 (got " + assignedId + ")");

        // Step until all idle
        for (int i = 0; i < 30 && !controller.allIdleOrMaintenance(); i++) {
            controller.stepAll();
        }
        check(e1.getVisitedHistory().equals(List.of(5, 9)),
                "E1 should visit floor 5 then 9 in LOOK order, visited=" + e1.getVisitedHistory());
        check(e1.getSnapshot().getState() == ElevatorState.IDLE, "E1 should return to IDLE");

        // 2. Strategy swap to NearestIdle + Door Overload handling
        controller.setSchedulerStrategy(new NearestIdleSchedulerStrategy());
        int picked = controller.handleExternalRequest(new ExternalRequest(7, Direction.DOWN));
        check(picked == 2, "NearestIdle should pick E2 at floor 8 for floor 7 request");

        // Step twice so E2 reaches floor 7 and opens door
        controller.stepAll(); // arrives at 7, door opens
        check(e2.getSnapshot().getCurrentFloor() == 7, "E2 should arrive at floor 7");
        check(e2.getSnapshot().getDoorState() == DoorState.OPEN, "E2 door should be OPEN");

        // Simulate overload (850kg > 700kg)
        e2.setLoadKg(850);
        StepOutcome outcome = e2.step();
        check(outcome == StepOutcome.OVERLOAD_HOLD, "Overloaded elevator must hold with door OPEN");
        check(e2.getSnapshot().getDoorState() == DoorState.OPEN, "Door must remain OPEN during overload");

        // Reduce load and close door
        e2.setLoadKg(600);
        check(e2.step() == StepOutcome.DOOR_CLOSED, "Door should close once load is within limit");

        // 3. Maintenance & Invalid Floor edge cases
        e2.enterMaintenance();
        check(e2.getSnapshot().getState() == ElevatorState.MAINTENANCE, "E2 should be in MAINTENANCE");
        int routedToE1 = controller.handleExternalRequest(new ExternalRequest(6, Direction.DOWN));
        check(routedToE1 == 1, "Maintenance E2 must be skipped; request routed to E1");

        e1.enterMaintenance();
        boolean allMaintCaught = false;
        try {
            controller.handleExternalRequest(new ExternalRequest(4, Direction.UP));
        } catch (ElevatorUnavailableException ex) {
            allMaintCaught = true;
        }
        check(allMaintCaught, "Request when all elevators in MAINTENANCE must throw");

        boolean invalidFloorCaught = false;
        try {
            controller.handleInternalRequest(new InternalRequest(1, 99));
        } catch (InvalidFloorException ex) {
            invalidFloorCaught = true;
        }
        check(invalidFloorCaught, "Out-of-bounds floor must throw InvalidFloorException");

        // 4. Multi-threaded concurrency stress test (concurrent requests + stepping)
        List<ElevatorCar> fleet = List.of(
                new ElevatorCar(1, 0, 20, 0, 1000),
                new ElevatorCar(2, 0, 20, 10, 1000),
                new ElevatorCar(3, 0, 20, 20, 1000));
        ElevatorController stressCtrl = new ElevatorController(fleet, new ScanLookSchedulerStrategy());

        int producerThreads = 8;
        int requestsPerThread = 30;
        ExecutorService pool = Executors.newFixedThreadPool(producerThreads + 1);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger dispatched = new AtomicInteger(0);

        List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < producerThreads; t++) {
            final int tid = t;
            futures.add(pool.submit((Callable<Void>) () -> {
                start.await();
                for (int i = 0; i < requestsPerThread; i++) {
                    int floor = (tid * 7 + i * 3) % 21;
                    Direction dir = (floor % 2 == 0) ? Direction.UP : Direction.DOWN;
                    int elevId = stressCtrl.handleExternalRequest(new ExternalRequest(floor, dir));
                    stressCtrl.handleInternalRequest(new InternalRequest(elevId, (floor + 5) % 21));
                    dispatched.incrementAndGet();
                }
                return null;
            }));
        }
        // Concurrent stepper thread running while requests stream in
        futures.add(pool.submit((Callable<Void>) () -> {
            start.await();
            for (int tick = 0; tick < 60; tick++) {
                stressCtrl.stepAll();
            }
            return null;
        }));

        start.countDown();
        for (Future<?> f : futures) {
            f.get(10, TimeUnit.SECONDS);
        }
        pool.shutdown();

        // Drain all remaining stops deterministically
        for (int tick = 0; tick < 500 && !stressCtrl.allIdleOrMaintenance(); tick++) {
            stressCtrl.stepAll();
        }
        check(dispatched.get() == producerThreads * requestsPerThread, "All 240 requests dispatched");
        check(stressCtrl.allIdleOrMaintenance(), "All elevators must converge to IDLE with 0 pending stops");

        System.out.println("ElevatorSystemDemo: ALL TESTS PASSED (dispatched=" + dispatched.get() + ")");
    }
}
