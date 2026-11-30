package in.systemdecoded.lld.elevator;

import java.util.ArrayList;
import java.util.List;
import java.util.NavigableSet;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;

enum Direction { UP, DOWN, IDLE }

// The thread-safe core of this problem. Hall calls (any thread), cabin calls (any
// thread), and the car's own movement loop (one dedicated thread) all touch this.
// Every method is synchronized on the SAME monitor because the operations are
// compound — "check the current direction's bucket, and if empty, switch and
// check the other one" is one logical step, not something safe to build out of
// individually-thread-safe pieces. See the article for what goes wrong otherwise.
class StopManager {
    private final NavigableSet<Integer> upStops = new TreeSet<>();
    private final NavigableSet<Integer> downStops = new TreeSet<>();

    // Both hall calls and cabin calls bucket by POSITION relative to the car's
    // floor at the moment of the call — that's the only thing that determines
    // whether continuing in a given direction will actually reach it. (An
    // earlier version of this bucketed hall calls by their REQUESTED direction
    // instead, which is a real bug: a down-hall-call at a floor the car hasn't
    // reached yet would get queued into the down-sweep even when that floor is
    // numerically ABOVE the car, which requires heading UP to reach at all. See
    // the article for how this was caught and the refinement it deliberately
    // scopes out.)
    public synchronized void addStop(int floor, int currentFloor) {
        if (floor > currentFloor) {
            upStops.add(floor);
        } else if (floor < currentFloor) {
            downStops.add(floor);
        }
        // floor == currentFloor: already there, no-op
    }

    public synchronized boolean hasStops() {
        return !upStops.isEmpty() || !downStops.isEmpty();
    }

    public synchronized boolean consumeIfPresent(int floor) {
        return upStops.remove(floor) | downStops.remove(floor);
    }

    // The whole LOOK decision as ONE atomic step: given where the car is and
    // which way it's currently headed, decide the next floor to visit and what
    // direction results. Never partially decide and let another thread interleave.
    public synchronized StopResult pollNext(int currentFloor, Direction currentDirection) {
        if (currentDirection == Direction.IDLE) {
            Integer nearestUp = upStops.ceiling(currentFloor);
            Integer nearestDown = downStops.floor(currentFloor);
            if (nearestUp == null && nearestDown == null) {
                nearestUp = upStops.isEmpty() ? null : upStops.first();
                nearestDown = downStops.isEmpty() ? null : downStops.last();
            }
            if (nearestUp == null && nearestDown == null) {
                return null;
            }
            int chosen = (nearestDown == null ||
                    (nearestUp != null && Math.abs(nearestUp - currentFloor) <= Math.abs(nearestDown - currentFloor)))
                    ? nearestUp : nearestDown;
            upStops.remove(chosen);
            downStops.remove(chosen);
            Direction nextDir = Integer.compare(chosen, currentFloor) >= 0 ? Direction.UP : Direction.DOWN;
            return new StopResult(chosen, nextDir);
        }

        if (currentDirection != Direction.DOWN) {
            Integer next = upStops.ceiling(currentFloor + 1);
            if (next == null && !upStops.isEmpty()) {
                next = upStops.first();
            }
            if (next != null) {
                upStops.remove(next);
                Direction nextDir = Integer.compare(next, currentFloor) >= 0 ? Direction.UP : Direction.DOWN;
                return new StopResult(next, nextDir);
            }
        }
        if (currentDirection != Direction.UP) {
            Integer next = downStops.floor(currentFloor - 1);
            if (next == null && !downStops.isEmpty()) {
                next = downStops.last();
            }
            if (next != null) {
                downStops.remove(next);
                Direction nextDir = Integer.compare(next, currentFloor) >= 0 ? Direction.UP : Direction.DOWN;
                return new StopResult(next, nextDir);
            }
        }
        if (currentDirection == Direction.DOWN && !upStops.isEmpty()) {
            int next = upStops.pollFirst();
            Direction nextDir = Integer.compare(next, currentFloor) >= 0 ? Direction.UP : Direction.DOWN;
            return new StopResult(next, nextDir);
        }
        if (currentDirection == Direction.UP && !downStops.isEmpty()) {
            int next = downStops.pollLast();
            Direction nextDir = Integer.compare(next, currentFloor) >= 0 ? Direction.UP : Direction.DOWN;
            return new StopResult(next, nextDir);
        }
        return null;
    }

    public static class StopResult {
        public final int floor;
        public final Direction newDirection;
        public StopResult(int floor, Direction newDirection) {
            this.floor = floor;
            this.newDirection = newDirection;
        }
    }
}

interface CarObserver {
    void onArrival(ElevatorCar car, int floor);
    void onStateChanged(ElevatorCar car, CarState oldState, CarState newState);
}

interface CarState {
    void addStop(ElevatorCar car, int floor);
    void requestMaintenance(ElevatorCar car);
    void resumeService(ElevatorCar car);
    String name();
}

class IdleState implements CarState {
    @Override
    public void addStop(ElevatorCar car, int floor) {
        car.enqueueStop(floor);
        car.wakeMovementLoop();
    }

    @Override
    public void requestMaintenance(ElevatorCar car) {
        car.setState(new MaintenanceState()); // safe to transition immediately — car is stationary and idle
    }

    @Override
    public void resumeService(ElevatorCar car) {
        // already in service
    }

    @Override
    public String name() { return "IDLE"; }
}

class MovingState implements CarState {
    @Override
    public void addStop(ElevatorCar car, int floor) {
        car.enqueueStop(floor);
        car.wakeMovementLoop();
    }

    @Override
    public void requestMaintenance(ElevatorCar car) {
        // Can't halt mid-move — flag it, and the movement loop checks this flag
        // at the next safe point (right after arriving at a floor) rather than
        // stopping between floors.
        car.flagMaintenanceRequested();
    }

    @Override
    public void resumeService(ElevatorCar car) {
        // already in service
    }

    @Override
    public String name() { return "MOVING"; }
}

class MaintenanceState implements CarState {
    @Override
    public void addStop(ElevatorCar car, int floor) {
        throw new IllegalStateException("Car is in maintenance, not accepting calls");
    }

    @Override
    public void requestMaintenance(ElevatorCar car) {
        // already there
    }

    @Override
    public void resumeService(ElevatorCar car) {
        car.setState(new IdleState());
        car.wakeMovementLoop();
    }

    @Override
    public String name() { return "MAINTENANCE"; }
}

interface IdleParkingStrategy {
    Integer parkingFloorFor(ElevatorCar car, int lobbyFloor);
}

class ReturnToLobbyPolicy implements IdleParkingStrategy {
    @Override
    public Integer parkingFloorFor(ElevatorCar car, int lobbyFloor) {
        return car.getCurrentFloor() == lobbyFloor ? null : lobbyFloor;
    }
}

class ElevatorCar {
    private final int id;
    private final StopManager stopManager = new StopManager();
    private final List<CarObserver> observers = new CopyOnWriteArrayList<>();
    private final IdleParkingStrategy parkingStrategy;
    private final int lobbyFloor;
    private final long msPerFloor;

    private volatile int currentFloor;
    private volatile Direction direction = Direction.IDLE;
    private volatile CarState state = new IdleState();
    private volatile boolean maintenanceRequested = false;
    private volatile boolean running = true;

    private final Object wakeLock = new Object();
    private Thread movementThread;

    public ElevatorCar(int id, int startFloor, int lobbyFloor, IdleParkingStrategy parkingStrategy, long msPerFloor) {
        this.id = id;
        this.currentFloor = startFloor;
        this.lobbyFloor = lobbyFloor;
        this.parkingStrategy = parkingStrategy;
        this.msPerFloor = msPerFloor;
    }

    public void start() {
        movementThread = new Thread(this::runLoop, "car-" + id);
        movementThread.setDaemon(true);
        movementThread.start();
    }

    public void stop() {
        running = false;
        wakeMovementLoop();
    }

    public void attach(CarObserver o) { observers.add(o); }

    public int getId() { return id; }
    public int getCurrentFloor() { return currentFloor; }
    public Direction getDirection() { return direction; }
    public CarState getState() { return state; }
    public boolean hasStops() { return stopManager.hasStops(); }

    public void addHallCall(int floor, Direction requestedDirection) {
        // requestedDirection is accepted (a real hall panel does have up/down
        // buttons) but does not affect scheduling here — see StopManager's
        // comment and the article for the refinement this scopes out.
        state.addStop(this, floor);
    }

    public void addCabinCall(int floor) {
        state.addStop(this, floor);
    }

    public void requestMaintenance() { state.requestMaintenance(this); }
    public void resumeService() { state.resumeService(this); }

    // ---- package-private hooks called by CarState implementations ----

    void enqueueStop(int floor) {
        stopManager.addStop(floor, currentFloor);
    }

    void wakeMovementLoop() {
        synchronized (wakeLock) {
            wakeLock.notifyAll();
        }
    }

    void flagMaintenanceRequested() { maintenanceRequested = true; }

    void setState(CarState newState) {
        CarState old;
        synchronized (wakeLock) {
            old = state;
            state = newState;
        }
        for (CarObserver o : observers) {
            try {
                o.onStateChanged(this, old, newState);
            } catch (Throwable ignored) {
                // Never let a faulty observer kill the car movement thread
            }
        }
    }

    // ---- the movement loop: the ONE thread that owns currentFloor/direction ----

    private void runLoop() {
        while (running) {
            if (maintenanceRequested) {
                maintenanceRequested = false;
                setState(new MaintenanceState());
            }

            if (state instanceof MaintenanceState) {
                waitOnLock();
                continue;
            }

            StopManager.StopResult next = stopManager.pollNext(currentFloor, direction);
            if (next == null) {
                // No real stops. Consider repositioning toward the parking floor —
                // but do it ONE floor per loop iteration, not as a single blocking
                // move, so a call arriving mid-reposition is picked up on the very
                // next iteration instead of being ignored until we reach the lobby.
                Integer parkFloor = parkingStrategy.parkingFloorFor(this, lobbyFloor);
                if (parkFloor != null && parkFloor != currentFloor) {
                    // We are physically moving during a reposition, so report the
                    // true motion direction (not IDLE) — the dispatcher reads this
                    // to decide car availability and same-direction preference.
                    Direction motion = parkFloor > currentFloor ? Direction.UP : Direction.DOWN;
                    direction = motion;
                    if (!(state instanceof MovingState)) {
                        setState(new MovingState());
                    }
                    stepOneFloor(motion);
                    continue; // re-poll immediately: a new call may now be pending
                }
                // Genuinely nothing to do and already parked (or no parking policy).
                if (!(state instanceof IdleState)) {
                    direction = Direction.IDLE;
                    setState(new IdleState());
                }
                waitOnLock();
                continue;
            }

            if (!(state instanceof MovingState)) {
                setState(new MovingState());
            }
            direction = next.newDirection;
            moveToward(next.floor, next.newDirection);
        }
    }

    // Move exactly one floor in the given direction, emitting an arrival event
    // only if the floor we land on is an actual pending/target floor is handled
    // by the caller — here we just advance the shaft one step. Used by the
    // interruptible reposition path.
    private void stepOneFloor(Direction motion) {
        int step = motion == Direction.UP ? 1 : -1;
        sleep(msPerFloor);
        if (running) {
            currentFloor += step;
        }
    }

    private void moveToward(int targetFloor, Direction dir) {
        int step = Integer.compare(targetFloor, currentFloor);
        while (currentFloor != targetFloor && running) {
            sleep(msPerFloor);
            currentFloor += step;
            // Re-check StopManager on every intermediate floor so newly added
            // on-the-way stops are served immediately instead of flown past.
            if (currentFloor != targetFloor && stopManager.consumeIfPresent(currentFloor)) {
                notifyArrival(currentFloor);
            }
        }
        if (running) {
            notifyArrival(currentFloor);
        }
    }

    private void notifyArrival(int floor) {
        for (CarObserver o : observers) {
            try {
                o.onArrival(this, floor);
            } catch (Throwable ignored) {
                // Never let a faulty observer kill the car movement thread
            }
        }
    }

    private void waitOnLock() {
        synchronized (wakeLock) {
            try {
                wakeLock.wait(50); // small timeout so maintenance flags/shutdown are noticed promptly
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }
}

interface DispatchStrategy {
    ElevatorCar selectCar(List<ElevatorCar> cars, int floor, Direction requestedDirection);
}

// Prefer a car already moving in the requested direction that hasn't passed the
// call yet; otherwise the nearest idle car; otherwise the nearest car overall
// (it will detour). A real system would weigh load and door-cycle time too —
// this is deliberately the simplest heuristic that's still LOOK-aware.
class NearestCarStrategy implements DispatchStrategy {
    @Override
    public ElevatorCar selectCar(List<ElevatorCar> cars, int floor, Direction requestedDirection) {
        ElevatorCar best = null;
        int bestDistance = Integer.MAX_VALUE;

        for (ElevatorCar car : cars) {
            if (car.getState() instanceof MaintenanceState) continue;

            boolean sameDirectionAndNotPassed =
                    car.getDirection() == requestedDirection &&
                    ((requestedDirection == Direction.UP && car.getCurrentFloor() <= floor) ||
                     (requestedDirection == Direction.DOWN && car.getCurrentFloor() >= floor));

            int distance = Math.abs(car.getCurrentFloor() - floor);
            if (sameDirectionAndNotPassed && distance < bestDistance) {
                best = car;
                bestDistance = distance;
            }
        }
        if (best != null) return best;

        for (ElevatorCar car : cars) {
            if (car.getState() instanceof MaintenanceState) continue;
            if (car.getDirection() == Direction.IDLE) {
                int distance = Math.abs(car.getCurrentFloor() - floor);
                if (distance < bestDistance) {
                    best = car;
                    bestDistance = distance;
                }
            }
        }
        if (best != null) return best;

        for (ElevatorCar car : cars) {
            if (car.getState() instanceof MaintenanceState) continue;
            int distance = Math.abs(car.getCurrentFloor() - floor);
            if (distance < bestDistance) {
                best = car;
                bestDistance = distance;
            }
        }
        return best;
    }
}

class Building {
    private final List<ElevatorCar> cars = new ArrayList<>();
    private final DispatchStrategy dispatchStrategy;

    public Building(DispatchStrategy dispatchStrategy) {
        this.dispatchStrategy = dispatchStrategy;
    }

    public void addCar(ElevatorCar car) {
        cars.add(car);
        car.start();
    }

    public List<ElevatorCar> getCars() { return cars; }

    public void submitHallCall(int floor, Direction requestedDirection) {
        ElevatorCar chosen = dispatchStrategy.selectCar(cars, floor, requestedDirection);
        if (chosen == null) throw new IllegalStateException("No car available to serve this call");
        chosen.addHallCall(floor, requestedDirection);
    }

    public void shutdown() {
        for (ElevatorCar car : cars) car.stop();
    }
}
