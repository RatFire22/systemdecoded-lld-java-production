package in.systemdecoded.lld.elevator;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;

enum Direction { UP, DOWN, IDLE }

enum ElevatorState { IDLE, MOVING_UP, MOVING_DOWN, DOORS_OPEN, OVERLOADED, MAINTENANCE }

enum DoorState { CLOSED, OPEN }

record HallCall(int floor, Direction direction) {
    HallCall {
        if (direction == null || direction == Direction.IDLE) {
            throw new IllegalArgumentException("Hall call direction must be UP or DOWN");
        }
    }
}

record CarSnapshot(
        String carId,
        long stateEpoch,
        int currentFloor,
        Direction direction,
        ElevatorState state,
        DoorState doorState,
        int currentLoadKg,
        int maxLoadKg,
        int pendingStopCount,
        int minFloor,
        int maxFloor) {

    public boolean canServeFloor(int floor) {
        return floor >= minFloor && floor <= maxFloor;
    }

    public boolean isAvailableForPickup() {
        return state != ElevatorState.MAINTENANCE
                && state != ElevatorState.OVERLOADED
                && currentLoadKg < maxLoadKg;
    }
}

interface CarObserver {
    default void onFloorChanged(String carId, int floor, Direction direction) {}
    default void onStateChanged(String carId, ElevatorState oldState, ElevatorState newState) {}
    default void onDoorStateChanged(String carId, DoorState doorState) {}
    default void onCallServed(String carId, int floor, Set<HallCall> servedCalls) {}
}

final class DirectionAwareLookQueue {
    private final NavigableSet<Integer> upStops = new TreeSet<>();
    private final NavigableSet<Integer> downStops = new TreeSet<>();
    private final NavigableSet<Integer> deferredUp = new TreeSet<>();
    private final NavigableSet<Integer> deferredDown = new TreeSet<>();

    private final Set<Integer> cabinStops = new HashSet<>();
    private final Set<HallCall> assignedHallCalls = new HashSet<>();

    public record ServedResult(Set<HallCall> servedCalls, Direction nextDirection) {}

    public void addCabinStop(int target, int cur, Direction dir, boolean doorsOpen) {
        if (target == cur && doorsOpen) {
            return;
        }
        cabinStops.add(target);
        if (target > cur) {
            upStops.add(target);
        } else if (target < cur) {
            downStops.add(target);
        } else if (dir == Direction.DOWN) {
            downStops.add(target);
        } else {
            upStops.add(target);
        }
    }

    public void addHallCall(HallCall call, int cur, Direction dir, boolean doorsOpen) {
        assignedHallCalls.add(call);
        if (call.direction() == Direction.UP) {
            boolean behindUpSweep = dir == Direction.UP
                    && (call.floor() < cur || (call.floor() == cur && !doorsOpen));
            if (behindUpSweep) {
                deferredUp.add(call.floor());
            } else {
                upStops.add(call.floor());
            }
        } else {
            boolean behindDownSweep = dir == Direction.DOWN
                    && (call.floor() > cur || (call.floor() == cur && !doorsOpen));
            if (behindDownSweep) {
                deferredDown.add(call.floor());
            } else {
                downStops.add(call.floor());
            }
        }
    }

    public Set<HallCall> releaseAllAssignedHallCalls() {
        Set<HallCall> released = Set.copyOf(assignedHallCalls);
        assignedHallCalls.clear();
        upStops.retainAll(cabinStops);
        downStops.retainAll(cabinStops);
        deferredUp.clear();
        deferredDown.clear();
        return released;
    }

    public boolean shouldStopAt(int floor, Direction travel, boolean isFull) {
        if (cabinStops.contains(floor)) {
            return true;
        }
        if (isFull) {
            return false;
        }
        if (travel == Direction.UP) {
            if (assignedHallCalls.contains(new HallCall(floor, Direction.UP))) {
                return true;
            }
            return !hasWorkAbove(floor) && assignedHallCalls.contains(new HallCall(floor, Direction.DOWN));
        }
        if (travel == Direction.DOWN) {
            if (assignedHallCalls.contains(new HallCall(floor, Direction.DOWN))) {
                return true;
            }
            return !hasWorkBelow(floor) && assignedHallCalls.contains(new HallCall(floor, Direction.UP));
        }
        return assignedHallCalls.contains(new HallCall(floor, Direction.UP))
                || assignedHallCalls.contains(new HallCall(floor, Direction.DOWN));
    }

    public ServedResult serveFloor(int floor, Direction arrivalDir, boolean isFull) {
        cabinStops.remove(floor);
        Direction boardingDir = resolveBoardingDirection(floor, arrivalDir);
        Set<HallCall> servedCalls = new HashSet<>();

        if (!isFull) {
            if (boardingDir == Direction.UP || boardingDir == Direction.IDLE) {
                HallCall up = new HallCall(floor, Direction.UP);
                if (assignedHallCalls.remove(up)) {
                    servedCalls.add(up);
                }
            }
            if (boardingDir == Direction.DOWN || boardingDir == Direction.IDLE) {
                HallCall dn = new HallCall(floor, Direction.DOWN);
                if (assignedHallCalls.remove(dn)) {
                    servedCalls.add(dn);
                }
            }
        }

        if (!assignedHallCalls.contains(new HallCall(floor, Direction.UP)) && !cabinStops.contains(floor)) {
            upStops.remove(floor);
        }
        if (!assignedHallCalls.contains(new HallCall(floor, Direction.DOWN)) && !cabinStops.contains(floor)) {
            downStops.remove(floor);
        }

        Direction nextDir = computeNextDirection(floor, boardingDir);
        return new ServedResult(Set.copyOf(servedCalls), nextDir);
    }

    public Direction computeNextDirection(int cur, Direction dir) {
        if (isEmpty()) {
            return Direction.IDLE;
        }
        if (dir == Direction.UP || dir == Direction.IDLE) {
            if (hasWorkAbove(cur)) return Direction.UP;
            promoteDeferred();
            if (hasWorkBelow(cur)) return Direction.DOWN;
            if (hasWorkAbove(cur)) return Direction.UP;
        } else {
            if (hasWorkBelow(cur)) return Direction.DOWN;
            promoteDeferred();
            if (hasWorkAbove(cur)) return Direction.UP;
            if (hasWorkBelow(cur)) return Direction.DOWN;
        }
        return Direction.IDLE;
    }

    public boolean isEmpty() {
        return upStops.isEmpty() && downStops.isEmpty()
                && deferredUp.isEmpty() && deferredDown.isEmpty();
    }

    public boolean hasCabinStops() {
        return !cabinStops.isEmpty();
    }

    public int totalPendingStops() {
        return cabinStops.size() + assignedHallCalls.size();
    }

    public List<Integer> upStopsSnapshot() { return List.copyOf(upStops); }
    public List<Integer> downStopsSnapshot() { return List.copyOf(downStops.descendingSet()); }

    private Direction resolveBoardingDirection(int floor, Direction arrivalDir) {
        HallCall upHere = new HallCall(floor, Direction.UP);
        HallCall downHere = new HallCall(floor, Direction.DOWN);

        if (arrivalDir == Direction.UP) {
            if (hasWorkAbove(floor) || assignedHallCalls.contains(upHere)) return Direction.UP;
            if (hasWorkBelow(floor) || assignedHallCalls.contains(downHere)) return Direction.DOWN;
            return Direction.IDLE;
        }
        if (arrivalDir == Direction.DOWN) {
            if (hasWorkBelow(floor) || assignedHallCalls.contains(downHere)) return Direction.DOWN;
            if (hasWorkAbove(floor) || assignedHallCalls.contains(upHere)) return Direction.UP;
            return Direction.IDLE;
        }
        if (hasWorkAbove(floor) && assignedHallCalls.contains(upHere)) return Direction.UP;
        if (hasWorkBelow(floor) && assignedHallCalls.contains(downHere)) return Direction.DOWN;
        if (assignedHallCalls.contains(upHere)) return Direction.UP;
        if (assignedHallCalls.contains(downHere)) return Direction.DOWN;
        return Direction.IDLE;
    }

    private boolean hasWorkAbove(int floor) {
        return upStops.higher(floor) != null || downStops.higher(floor) != null;
    }

    private boolean hasWorkBelow(int floor) {
        return downStops.lower(floor) != null || upStops.lower(floor) != null;
    }

    private void promoteDeferred() {
        upStops.addAll(deferredUp);
        deferredUp.clear();
        downStops.addAll(deferredDown);
        deferredDown.clear();
    }
}

interface CarState {
    ElevatorState status();
    boolean acceptHallCall(ElevatorCar car, HallCall call, long expectedEpoch);
    boolean pressCabinButton(ElevatorCar car, int targetFloor);
    Set<HallCall> updateLoadKg(ElevatorCar car, int newLoadKg);
    Set<HallCall> requestMaintenance(ElevatorCar car);
    boolean resumeService(ElevatorCar car);
    Set<HallCall> step(ElevatorCar car);
}

final class IdleState implements CarState {
    @Override public ElevatorState status() { return ElevatorState.IDLE; }

    @Override
    public boolean acceptHallCall(ElevatorCar car, HallCall call, long expectedEpoch) {
        if (!car.validateCallAndEpoch(call, expectedEpoch)) return false;
        car.enqueueHallCall(call);
        car.recomputeDirectionAndTransitionFromIdle();
        car.publishSnapshot();
        return true;
    }

    @Override
    public boolean pressCabinButton(ElevatorCar car, int targetFloor) {
        if (!car.canAcceptFloor(targetFloor)) return false;
        car.enqueueCabinStop(targetFloor);
        car.recomputeDirectionAndTransitionFromIdle();
        car.publishSnapshot();
        return true;
    }

    @Override
    public Set<HallCall> updateLoadKg(ElevatorCar car, int newLoadKg) {
        return car.applyLoadChangeWhileStationary(newLoadKg);
    }

    @Override
    public Set<HallCall> requestMaintenance(ElevatorCar car) {
        Set<HallCall> released = car.releaseHallCalls();
        car.transitionTo(ElevatorCar.MAINTENANCE_STATE, Direction.IDLE, DoorState.CLOSED);
        car.publishSnapshot();
        return released;
    }

    @Override public boolean resumeService(ElevatorCar car) { return false; }

    @Override
    public Set<HallCall> step(ElevatorCar car) {
        if (car.shouldStopAtCurrent()) {
            return car.openDoorsAndServe();
        }
        car.recomputeDirectionAndTransitionFromIdle();
        if (car.state() instanceof MovingState) {
            return car.moveOneFloorAndCheckStop();
        }
        return Set.of();
    }
}

final class MovingState implements CarState {
    private final ElevatorState status;

    MovingState(ElevatorState status) {
        this.status = status;
    }

    @Override public ElevatorState status() { return status; }

    @Override
    public boolean acceptHallCall(ElevatorCar car, HallCall call, long expectedEpoch) {
        if (car.isMaintenanceRequested()) return false;
        if (!car.validateCallAndEpoch(call, expectedEpoch)) return false;
        car.enqueueHallCall(call);
        car.publishSnapshot();
        return true;
    }

    @Override
    public boolean pressCabinButton(ElevatorCar car, int targetFloor) {
        if (car.isMaintenanceRequested() || !car.canAcceptFloor(targetFloor)) return false;
        car.enqueueCabinStop(targetFloor);
        car.publishSnapshot();
        return true;
    }

    @Override
    public Set<HallCall> updateLoadKg(ElevatorCar car, int newLoadKg) {
        return car.applyLoadChangeWhileMoving(newLoadKg);
    }

    @Override
    public Set<HallCall> requestMaintenance(ElevatorCar car) {
        car.flagMaintenanceRequested();
        Set<HallCall> released = car.releaseHallCalls();
        car.publishSnapshot();
        return released;
    }

    @Override public boolean resumeService(ElevatorCar car) { return false; }

    @Override
    public Set<HallCall> step(ElevatorCar car) {
        if (car.shouldStopAtCurrent()) {
            return car.openDoorsAndServe();
        }
        if (car.recomputeMovingOrPark()) {
            return car.moveOneFloorAndCheckStop();
        }
        return Set.of();
    }
}

final class DoorsOpenState implements CarState {
    @Override public ElevatorState status() { return ElevatorState.DOORS_OPEN; }

    @Override
    public boolean acceptHallCall(ElevatorCar car, HallCall call, long expectedEpoch) {
        if (car.isMaintenanceRequested()) return false;
        if (!car.validateCallAndEpoch(call, expectedEpoch)) return false;
        car.enqueueHallCall(call);
        car.publishSnapshot();
        return true;
    }

    @Override
    public boolean pressCabinButton(ElevatorCar car, int targetFloor) {
        if (car.isMaintenanceRequested() || !car.canAcceptFloor(targetFloor)) return false;
        car.enqueueCabinStop(targetFloor);
        car.publishSnapshot();
        return true;
    }

    @Override
    public Set<HallCall> updateLoadKg(ElevatorCar car, int newLoadKg) {
        return car.applyLoadChangeWhileStationary(newLoadKg);
    }

    @Override
    public Set<HallCall> requestMaintenance(ElevatorCar car) {
        Set<HallCall> released = car.releaseHallCalls();
        if (car.hasCabinStops()) {
            car.flagMaintenanceRequested();
        } else {
            car.transitionTo(ElevatorCar.MAINTENANCE_STATE, Direction.IDLE, DoorState.CLOSED);
        }
        car.publishSnapshot();
        return released;
    }

    @Override public boolean resumeService(ElevatorCar car) { return false; }

    @Override
    public Set<HallCall> step(ElevatorCar car) {
        if (car.isOverloaded()) {
            Set<HallCall> released = car.releaseHallCalls();
            car.transitionTo(ElevatorCar.OVERLOADED_STATE, car.direction(), DoorState.OPEN);
            car.publishSnapshot();
            return released;
        }
        if (car.shouldStopAtCurrent()) {
            return car.openDoorsAndServe();
        }
        return car.closeDoorsAndAdvanceState();
    }
}

final class OverloadedState implements CarState {
    @Override public ElevatorState status() { return ElevatorState.OVERLOADED; }

    @Override public boolean acceptHallCall(ElevatorCar car, HallCall call, long expectedEpoch) { return false; }

    @Override
    public boolean pressCabinButton(ElevatorCar car, int targetFloor) {
        if (car.isMaintenanceRequested() || !car.canAcceptFloor(targetFloor)) return false;
        car.enqueueCabinStop(targetFloor);
        car.publishSnapshot();
        return true;
    }

    @Override
    public Set<HallCall> updateLoadKg(ElevatorCar car, int newLoadKg) {
        return car.applyLoadChangeWhileStationary(newLoadKg);
    }

    @Override
    public Set<HallCall> requestMaintenance(ElevatorCar car) {
        Set<HallCall> released = car.releaseHallCalls();
        DoorState safeDoor = car.isOverloaded() ? DoorState.OPEN : DoorState.CLOSED;
        car.transitionTo(ElevatorCar.MAINTENANCE_STATE, Direction.IDLE, safeDoor);
        car.publishSnapshot();
        return released;
    }

    @Override public boolean resumeService(ElevatorCar car) { return false; }

    @Override
    public Set<HallCall> step(ElevatorCar car) {
        return Set.of(); // Safety interlock: never close doors or move while overloaded
    }
}

final class MaintenanceState implements CarState {
    @Override public ElevatorState status() { return ElevatorState.MAINTENANCE; }

    @Override public boolean acceptHallCall(ElevatorCar car, HallCall call, long expectedEpoch) { return false; }

    @Override public boolean pressCabinButton(ElevatorCar car, int targetFloor) { return false; }

    @Override
    public Set<HallCall> updateLoadKg(ElevatorCar car, int newLoadKg) {
        car.setLoadKgDirectly(newLoadKg);
        car.publishSnapshot();
        return Set.of();
    }

    @Override public Set<HallCall> requestMaintenance(ElevatorCar car) { return Set.of(); }

    @Override
    public boolean resumeService(ElevatorCar car) {
        car.clearMaintenanceFlag();
        if (car.isOverloaded()) {
            car.transitionTo(ElevatorCar.OVERLOADED_STATE, Direction.IDLE, DoorState.OPEN);
        } else {
            car.transitionTo(ElevatorCar.IDLE_STATE, Direction.IDLE, DoorState.CLOSED);
        }
        car.publishSnapshot();
        return true;
    }

    @Override public Set<HallCall> step(ElevatorCar car) { return Set.of(); }
}

final class ElevatorCar {
    static final CarState IDLE_STATE = new IdleState();
    static final CarState MOVING_UP_STATE = new MovingState(ElevatorState.MOVING_UP);
    static final CarState MOVING_DOWN_STATE = new MovingState(ElevatorState.MOVING_DOWN);
    static final CarState DOORS_OPEN_STATE = new DoorsOpenState();
    static final CarState OVERLOADED_STATE = new OverloadedState();
    static final CarState MAINTENANCE_STATE = new MaintenanceState();

    private final String carId;
    private final int minFloor;
    private final int maxFloor;
    private final int maxLoadKg;
    private final ReentrantLock lock = new ReentrantLock();
    private final DirectionAwareLookQueue queue = new DirectionAwareLookQueue();
    private final List<CarObserver> observers = new CopyOnWriteArrayList<>();

    private long stateEpoch = 0L;
    private int currentFloor;
    private Direction direction = Direction.IDLE;
    private CarState state = IDLE_STATE;
    private DoorState doorState = DoorState.CLOSED;
    private int currentLoadKg = 0;
    private boolean maintenanceRequested = false;

    private volatile CarSnapshot snapshot;

    public ElevatorCar(String carId, int minFloor, int maxFloor, int startFloor, int maxLoadKg) {
        if (carId == null || carId.isBlank()) throw new IllegalArgumentException("carId must not be blank");
        if (minFloor >= maxFloor) throw new IllegalArgumentException("minFloor must be < maxFloor");
        if (startFloor < minFloor || startFloor > maxFloor) throw new IllegalArgumentException("startFloor out of bounds");
        if (maxLoadKg <= 0) throw new IllegalArgumentException("maxLoadKg must be positive");
        this.carId = carId;
        this.minFloor = minFloor;
        this.maxFloor = maxFloor;
        this.currentFloor = startFloor;
        this.maxLoadKg = maxLoadKg;
        this.snapshot = buildSnapshot();
    }

    public void attach(CarObserver observer) {
        if (observer != null) observers.add(observer);
    }

    public CarSnapshot snapshot() { return snapshot; }

    public List<Integer> upStopsSnapshot() {
        lock.lock();
        try { return queue.upStopsSnapshot(); } finally { lock.unlock(); }
    }

    public List<Integer> downStopsSnapshot() {
        lock.lock();
        try { return queue.downStopsSnapshot(); } finally { lock.unlock(); }
    }

    public boolean tryAcceptHallCall(HallCall call, long expectedEpoch) {
        lock.lock();
        try { return state.acceptHallCall(this, call, expectedEpoch); } finally { lock.unlock(); }
    }

    public boolean pressCabinButton(int targetFloor) {
        lock.lock();
        try {
            if (!canAcceptFloor(targetFloor)) {
                throw new IllegalArgumentException("Floor " + targetFloor + " out of range [" + minFloor + ", " + maxFloor + "]");
            }
            return state.pressCabinButton(this, targetFloor);
        } finally { lock.unlock(); }
    }

    public Set<HallCall> updateLoadKg(int newLoadKg) {
        lock.lock();
        try { return state.updateLoadKg(this, newLoadKg); } finally { lock.unlock(); }
    }

    public Set<HallCall> requestMaintenance() {
        lock.lock();
        try { return state.requestMaintenance(this); } finally { lock.unlock(); }
    }

    public boolean resumeService() {
        lock.lock();
        try { return state.resumeService(this); } finally { lock.unlock(); }
    }

    public Set<HallCall> advanceOneStep() {
        lock.lock();
        try { return state.step(this); } finally { lock.unlock(); }
    }

    // ---- package-private state hooks (always invoked under this.lock) ----

    CarState state() { return state; }
    Direction direction() { return direction; }
    boolean isMaintenanceRequested() { return maintenanceRequested; }
    boolean isOverloaded() { return currentLoadKg > maxLoadKg; }
    boolean hasCabinStops() { return queue.hasCabinStops(); }
    boolean canAcceptFloor(int floor) { return floor >= minFloor && floor <= maxFloor; }

    boolean validateCallAndEpoch(HallCall call, long expectedEpoch) {
        if (currentLoadKg >= maxLoadKg) return false;
        if (!canAcceptFloor(call.floor())) return false;
        if (stateEpoch != expectedEpoch) {
            boolean missedUp = direction == Direction.UP && call.direction() == Direction.UP
                    && (call.floor() < currentFloor || (call.floor() == currentFloor && doorState == DoorState.CLOSED));
            boolean missedDown = direction == Direction.DOWN && call.direction() == Direction.DOWN
                    && (call.floor() > currentFloor || (call.floor() == currentFloor && doorState == DoorState.CLOSED));
            if (missedUp || missedDown) return false;
        }
        return true;
    }

    void enqueueHallCall(HallCall call) {
        queue.addHallCall(call, currentFloor, direction, doorState == DoorState.OPEN);
    }

    void enqueueCabinStop(int targetFloor) {
        queue.addCabinStop(targetFloor, currentFloor, direction, doorState == DoorState.OPEN);
    }

    void flagMaintenanceRequested() { maintenanceRequested = true; }
    void clearMaintenanceFlag() { maintenanceRequested = false; }
    void setLoadKgDirectly(int newLoadKg) { currentLoadKg = Math.max(0, newLoadKg); }

    Set<HallCall> releaseHallCalls() {
        return queue.releaseAllAssignedHallCalls();
    }

    boolean shouldStopAtCurrent() {
        return queue.shouldStopAt(currentFloor, direction, currentLoadKg >= maxLoadKg);
    }

    void recomputeDirectionAndTransitionFromIdle() {
        Direction next = queue.computeNextDirection(currentFloor, direction);
        if (next == Direction.UP) {
            transitionTo(MOVING_UP_STATE, Direction.UP, DoorState.CLOSED);
        } else if (next == Direction.DOWN) {
            transitionTo(MOVING_DOWN_STATE, Direction.DOWN, DoorState.CLOSED);
        } else {
            direction = Direction.IDLE;
        }
    }

    boolean recomputeMovingOrPark() {
        if (isOverloaded() && queue.isEmpty()) {
            transitionTo(OVERLOADED_STATE, Direction.IDLE, DoorState.OPEN);
            publishSnapshot();
            return false;
        }
        Direction next = queue.computeNextDirection(currentFloor, direction);
        if (next == Direction.IDLE) {
            if (maintenanceRequested) {
                maintenanceRequested = false;
                transitionTo(MAINTENANCE_STATE, Direction.IDLE, DoorState.CLOSED);
            } else if (isOverloaded()) {
                transitionTo(OVERLOADED_STATE, Direction.IDLE, DoorState.OPEN);
            } else {
                transitionTo(IDLE_STATE, Direction.IDLE, DoorState.CLOSED);
            }
            publishSnapshot();
            return false;
        }
        CarState targetState = (next == Direction.UP) ? MOVING_UP_STATE : MOVING_DOWN_STATE;
        transitionTo(targetState, next, DoorState.CLOSED);
        return true;
    }

    Set<HallCall> moveOneFloorAndCheckStop() {
        if (doorState != DoorState.CLOSED) {
            throw new IllegalStateException("Safety interlock violation: attempted motion with open doors");
        }
        currentFloor += (direction == Direction.UP) ? 1 : -1;
        notifyFloorChanged();
        if (shouldStopAtCurrent()) {
            return openDoorsAndServe();
        }
        if (maintenanceRequested && queue.isEmpty()) {
            maintenanceRequested = false;
            transitionTo(MAINTENANCE_STATE, Direction.IDLE, DoorState.CLOSED);
        }
        publishSnapshot();
        return Set.of();
    }

    Set<HallCall> openDoorsAndServe() {
        boolean isFull = currentLoadKg >= maxLoadKg;
        DirectionAwareLookQueue.ServedResult res = queue.serveFloor(currentFloor, direction, isFull);
        CarState nextState = isOverloaded() ? OVERLOADED_STATE : DOORS_OPEN_STATE;
        transitionTo(nextState, res.nextDirection(), DoorState.OPEN);
        notifyCallServed(res.servedCalls());
        publishSnapshot();
        return res.servedCalls();
    }

    Set<HallCall> closeDoorsAndAdvanceState() {
        if (maintenanceRequested && queue.isEmpty()) {
            maintenanceRequested = false;
            transitionTo(MAINTENANCE_STATE, Direction.IDLE, DoorState.CLOSED);
            publishSnapshot();
            return Set.of();
        }
        Direction next = queue.computeNextDirection(currentFloor, direction);
        if (next == Direction.UP) {
            transitionTo(MOVING_UP_STATE, Direction.UP, DoorState.CLOSED);
        } else if (next == Direction.DOWN) {
            transitionTo(MOVING_DOWN_STATE, Direction.DOWN, DoorState.CLOSED);
        } else if (maintenanceRequested) {
            maintenanceRequested = false;
            transitionTo(MAINTENANCE_STATE, Direction.IDLE, DoorState.CLOSED);
        } else {
            transitionTo(IDLE_STATE, Direction.IDLE, DoorState.CLOSED);
        }
        publishSnapshot();
        return Set.of();
    }

    Set<HallCall> applyLoadChangeWhileStationary(int newLoadKg) {
        this.currentLoadKg = Math.max(0, newLoadKg);
        Set<HallCall> released = Set.of();
        if (currentLoadKg > maxLoadKg) {
            released = queue.releaseAllAssignedHallCalls();
            transitionTo(OVERLOADED_STATE, direction, DoorState.OPEN);
        } else if (currentLoadKg == maxLoadKg) {
            released = queue.releaseAllAssignedHallCalls();
            if (state == OVERLOADED_STATE) {
                transitionTo(DOORS_OPEN_STATE, direction, DoorState.OPEN);
            }
        } else if (state == OVERLOADED_STATE) {
            transitionTo(DOORS_OPEN_STATE, direction, DoorState.OPEN);
        }
        publishSnapshot();
        return released;
    }

    Set<HallCall> applyLoadChangeWhileMoving(int newLoadKg) {
        this.currentLoadKg = Math.max(0, newLoadKg);
        Set<HallCall> released = Set.of();
        if (currentLoadKg >= maxLoadKg) {
            released = queue.releaseAllAssignedHallCalls();
        }
        publishSnapshot();
        return released;
    }

    void transitionTo(CarState newState, Direction newDir, DoorState newDoorState) {
        ElevatorState oldStatus = this.state.status();
        DoorState oldDoor = this.doorState;
        this.state = newState;
        this.direction = newDir;
        this.doorState = newDoorState;
        if (oldDoor != newDoorState) {
            notifyDoorChanged(newDoorState);
        }
        if (oldStatus != newState.status()) {
            notifyStateChanged(oldStatus, newState.status());
        }
    }

    void publishSnapshot() {
        stateEpoch++;
        snapshot = buildSnapshot();
    }

    private CarSnapshot buildSnapshot() {
        return new CarSnapshot(
                carId, stateEpoch, currentFloor, direction, state.status(),
                doorState, currentLoadKg, maxLoadKg, queue.totalPendingStops(),
                minFloor, maxFloor);
    }

    private void notifyFloorChanged() {
        for (CarObserver o : observers) {
            try { o.onFloorChanged(carId, currentFloor, direction); } catch (Throwable ignored) {}
        }
    }

    private void notifyStateChanged(ElevatorState oldState, ElevatorState newState) {
        for (CarObserver o : observers) {
            try { o.onStateChanged(carId, oldState, newState); } catch (Throwable ignored) {}
        }
    }

    private void notifyDoorChanged(DoorState newDoor) {
        for (CarObserver o : observers) {
            try { o.onDoorStateChanged(carId, newDoor); } catch (Throwable ignored) {}
        }
    }

    private void notifyCallServed(Set<HallCall> served) {
        for (CarObserver o : observers) {
            try { o.onCallServed(carId, currentFloor, served); } catch (Throwable ignored) {}
        }
    }
}

final class ActiveHallCall {
    final HallCall key;
    final long createdAtNanos;
    volatile String assignedCarId;

    ActiveHallCall(HallCall key, long createdAtNanos) {
        this.key = key;
        this.createdAtNanos = createdAtNanos;
    }
}

interface DispatchStrategy {
    List<CarSnapshot> rankCandidates(List<CarSnapshot> snapshots, ActiveHallCall call, long nowNanos);
}

final class NearestAlignedStrategy implements DispatchStrategy {
    @Override
    public List<CarSnapshot> rankCandidates(List<CarSnapshot> snapshots, ActiveHallCall call, long nowNanos) {
        return snapshots.stream()
                .filter(CarSnapshot::isAvailableForPickup)
                .filter(c -> c.canServeFloor(call.key.floor()))
                .sorted(Comparator
                        .comparingInt((CarSnapshot c) -> score(c, call.key))
                        .thenComparingInt(CarSnapshot::pendingStopCount))
                .toList();
    }

    private int score(CarSnapshot car, HallCall call) {
        int dist = Math.abs(car.currentFloor() - call.floor());
        if (car.state() == ElevatorState.IDLE || car.direction() == Direction.IDLE) {
            return dist;
        }
        int penalty;
        if (car.direction() == Direction.UP) {
            if (call.floor() >= car.currentFloor() && call.direction() == Direction.UP) penalty = 0;
            else if (call.floor() >= car.currentFloor() && call.direction() == Direction.DOWN) penalty = 3;
            else penalty = 6;
        } else {
            if (call.floor() <= car.currentFloor() && call.direction() == Direction.DOWN) penalty = 0;
            else if (call.floor() <= car.currentFloor() && call.direction() == Direction.UP) penalty = 3;
            else penalty = 6;
        }
        return dist + penalty;
    }
}

final class EtaWithAgingStrategy implements DispatchStrategy {
    private static final double SEC_PER_FLOOR = 2.0;
    private static final double SEC_PER_STOP_DWELL = 9.0;
    private static final double OPPOSITE_DIR_PENALTY = 20.0;
    private static final double AGING_SLA_SECONDS = 45.0;

    @Override
    public List<CarSnapshot> rankCandidates(List<CarSnapshot> snapshots, ActiveHallCall call, long nowNanos) {
        double waitedSec = (nowNanos - call.createdAtNanos) / 1_000_000_000.0;
        double slaUrgency = Math.max(0.0, waitedSec - AGING_SLA_SECONDS);

        return snapshots.stream()
                .filter(CarSnapshot::isAvailableForPickup)
                .filter(c -> c.canServeFloor(call.key.floor()))
                .sorted(Comparator.comparingDouble(c -> score(c, call.key, slaUrgency)))
                .toList();
    }

    private double score(CarSnapshot car, HallCall call, double slaUrgency) {
        int dist = Math.abs(car.currentFloor() - call.floor());
        double travel = dist * SEC_PER_FLOOR;
        double stopCost = car.pendingStopCount() * SEC_PER_STOP_DWELL;

        if (car.direction() == Direction.IDLE) {
            return travel - (slaUrgency * 0.5);
        }
        boolean toward = (car.direction() == Direction.UP && call.floor() >= car.currentFloor())
                || (car.direction() == Direction.DOWN && call.floor() <= car.currentFloor());
        boolean sameDir = car.direction() == call.direction();
        if (toward && sameDir) {
            return travel + (stopCost * 0.5) - (slaUrgency * 0.25);
        }
        double effectivePenalty = Math.max(0.0, OPPOSITE_DIR_PENALTY - (slaUrgency * 0.5));
        return travel + stopCost + effectivePenalty;
    }
}

final class ElevatorSystem {
    private final Map<String, ElevatorCar> carsById;
    private final DispatchStrategy strategy;
    private final LongSupplier clock;
    private final int minFloor;
    private final int maxFloor;
    private final ConcurrentHashMap<HallCall, ActiveHallCall> activeHallCalls = new ConcurrentHashMap<>();

    public ElevatorSystem(List<ElevatorCar> cars, DispatchStrategy strategy, LongSupplier clock) {
        if (cars == null || cars.isEmpty()) throw new IllegalArgumentException("At least one car is required");
        Map<String, ElevatorCar> map = new LinkedHashMap<>();
        int min = Integer.MAX_VALUE;
        int max = Integer.MIN_VALUE;
        for (ElevatorCar car : cars) {
            CarSnapshot snap = car.snapshot();
            if (map.put(snap.carId(), car) != null) {
                throw new IllegalArgumentException("Duplicate carId: " + snap.carId());
            }
            min = Math.min(min, snap.minFloor());
            max = Math.max(max, snap.maxFloor());
        }
        this.carsById = Collections.unmodifiableMap(map);
        this.strategy = Objects.requireNonNull(strategy);
        this.clock = Objects.requireNonNull(clock);
        this.minFloor = min;
        this.maxFloor = max;
    }

    public boolean submitHallCall(int floor, Direction direction) {
        if (direction == null || direction == Direction.IDLE) {
            throw new IllegalArgumentException("Hall call direction must be UP or DOWN");
        }
        if (floor < minFloor || floor > maxFloor) {
            throw new IllegalArgumentException("Floor " + floor + " outside building range [" + minFloor + ", " + maxFloor + "]");
        }
        if (floor == maxFloor && direction == Direction.UP) {
            throw new IllegalArgumentException("Cannot request UP at top floor " + maxFloor);
        }
        if (floor == minFloor && direction == Direction.DOWN) {
            throw new IllegalArgumentException("Cannot request DOWN at bottom floor " + minFloor);
        }
        boolean anyOperational = carsById.values().stream()
                .map(ElevatorCar::snapshot)
                .anyMatch(s -> s.canServeFloor(floor) && s.state() != ElevatorState.MAINTENANCE);
        if (!anyOperational) {
            throw new IllegalStateException("No operational car available to serve floor " + floor);
        }

        HallCall key = new HallCall(floor, direction);
        ActiveHallCall call = activeHallCalls.computeIfAbsent(key, k -> new ActiveHallCall(k, clock.getAsLong()));
        tryAssign(call);
        return true;
    }

    public boolean pressCabinButton(String carId, int targetFloor) {
        ElevatorCar car = requireCar(carId);
        return car.pressCabinButton(targetFloor);
    }

    public void onCarLoadChanged(String carId, int newLoadKg) {
        ElevatorCar car = requireCar(carId);
        requeueAndRedispatch(car.updateLoadKg(newLoadKg));
    }

    public void requestMaintenance(String carId) {
        ElevatorCar car = requireCar(carId);
        requeueAndRedispatch(car.requestMaintenance());
    }

    public void resumeService(String carId) {
        ElevatorCar car = requireCar(carId);
        car.resumeService();
    }

    public void stepAll() {
        for (ElevatorCar car : carsById.values()) {
            Set<HallCall> served = car.advanceOneStep();
            served.forEach(activeHallCalls::remove);
        }
        activeHallCalls.values().stream()
                .filter(c -> c.assignedCarId == null)
                .sorted(Comparator.comparingLong(c -> c.createdAtNanos))
                .forEach(this::tryAssign);
    }

    public int activeHallCallCount() { return activeHallCalls.size(); }

    public CarSnapshot carSnapshot(String carId) { return requireCar(carId).snapshot(); }

    private ElevatorCar requireCar(String carId) {
        ElevatorCar car = carsById.get(carId);
        if (car == null) throw new IllegalArgumentException("Unknown carId: " + carId);
        return car;
    }

    private void requeueAndRedispatch(Set<HallCall> released) {
        for (HallCall key : released) {
            ActiveHallCall call = activeHallCalls.get(key);
            if (call != null) {
                synchronized (call) { call.assignedCarId = null; }
                tryAssign(call);
            }
        }
    }

    private void tryAssign(ActiveHallCall call) {
        synchronized (call) {
            if (call.assignedCarId != null || activeHallCalls.get(call.key) != call) {
                return;
            }
            long now = clock.getAsLong();
            List<CarSnapshot> snapshots = carsById.values().stream()
                    .map(ElevatorCar::snapshot)
                    .toList();
            List<CarSnapshot> ranked = strategy.rankCandidates(snapshots, call, now);

            for (CarSnapshot candidate : ranked) {
                ElevatorCar car = carsById.get(candidate.carId());
                if (car.tryAcceptHallCall(call.key, candidate.stateEpoch())) {
                    call.assignedCarId = candidate.carId();
                    return;
                }
            }
        }
    }
}
