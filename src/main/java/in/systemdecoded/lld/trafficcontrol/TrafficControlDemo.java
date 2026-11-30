package in.systemdecoded.lld.trafficcontrol;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

enum SignalGroup {
    NS, EW;

    public SignalGroup other() {
        return this == NS ? EW : NS;
    }
}

enum Direction {
    NORTH(SignalGroup.NS), SOUTH(SignalGroup.NS), EAST(SignalGroup.EW), WEST(SignalGroup.EW);

    public final SignalGroup group;

    Direction(SignalGroup group) {
        this.group = group;
    }
}

enum LightColor { RED, YELLOW, GREEN }

// A fixed 6-phase cycle. Only GREEN phases have a real min/max range — YELLOW and
// ALL_RED are fixed safety timings (min == base == max) that are never shortened
// or extended by anything in this system, including emergency preemption.
enum Phase {
    NS_GREEN(LightColor.GREEN, LightColor.RED, 600, 200, 1200),
    NS_YELLOW(LightColor.YELLOW, LightColor.RED, 200, 200, 200),
    ALL_RED_1(LightColor.RED, LightColor.RED, 100, 100, 100),
    EW_GREEN(LightColor.RED, LightColor.GREEN, 600, 200, 1200),
    EW_YELLOW(LightColor.RED, LightColor.YELLOW, 200, 200, 200),
    ALL_RED_2(LightColor.RED, LightColor.RED, 100, 100, 100);

    public final LightColor nsColor;
    public final LightColor ewColor;
    public final long baseDurationMs;
    public final long minDurationMs;
    public final long maxDurationMs;

    Phase(LightColor nsColor, LightColor ewColor, long baseDurationMs, long minDurationMs, long maxDurationMs) {
        this.nsColor = nsColor;
        this.ewColor = ewColor;
        this.baseDurationMs = baseDurationMs;
        this.minDurationMs = minDurationMs;
        this.maxDurationMs = maxDurationMs;
    }

    public LightColor colorFor(SignalGroup group) {
        return group == SignalGroup.NS ? nsColor : ewColor;
    }

    public boolean isGreenFor(SignalGroup group) {
        return colorFor(group) == LightColor.GREEN;
    }

    public Phase next() {
        Phase[] cycle = values();
        return cycle[(this.ordinal() + 1) % cycle.length];
    }
}

// Subjects notify this on whatever thread they're running on. Implementations
// MUST NOT mutate shared intersection state directly here — see IntersectionController.
interface TrafficEventObserver {
    void onEmergencyVehicle(Direction direction);
    void onHeavyTraffic(SignalGroup group);
}

abstract class Sensor {
    private final List<TrafficEventObserver> observers = new CopyOnWriteArrayList<>();

    public void attach(TrafficEventObserver observer) {
        observers.add(observer);
    }

    public void detach(TrafficEventObserver observer) {
        observers.remove(observer);
    }

    protected void notifyEmergencyVehicle(Direction direction) {
        for (TrafficEventObserver o : observers) {
            o.onEmergencyVehicle(direction);
        }
    }

    protected void notifyHeavyTraffic(SignalGroup group) {
        for (TrafficEventObserver o : observers) {
            o.onHeavyTraffic(group);
        }
    }
}

class EmergencyVehicleSensor extends Sensor {
    // Simulates hardware detection. Deliberately callable from any thread — a real
    // sensor's polling/interrupt thread has no reason to know or care which thread
    // the intersection controller does its own bookkeeping on.
    public void detect(Direction approachingFrom) {
        notifyEmergencyVehicle(approachingFrom);
    }
}

class TrafficDensitySensor extends Sensor {
    public void detectHeavyTraffic(SignalGroup group) {
        notifyHeavyTraffic(group);
    }
}

// The intersection's own orchestrator. Deliberately NOT a classic GoF Singleton
// (private constructor + static getInstance()) — see the design-decision note in
// the article. One instance per intersection, constructed normally, held by
// whoever owns it (a city-wide registry, a test harness, etc).
class IntersectionController implements TrafficEventObserver {
    // The single thread that is the ONLY thing ever allowed to mutate currentPhase
    // or pendingAdvance. Every external entry point marshals onto this thread
    // instead of touching state on the caller's thread.
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();

    // volatile so getColor()/getCurrentPhase() (called from arbitrary reader
    // threads — a UI, a monitoring dashboard) see the latest value published by
    // the single writer thread, without needing their own synchronization.
    private volatile Phase currentPhase;
    private volatile long phaseStartNanos;

    // Only ever touched on the executor thread — no synchronization needed
    // because a single-threaded executor can never run two of its own tasks
    // concurrently, so this can't race with itself.
    private ScheduledFuture<?> pendingAdvance;

    public void start() {
        executor.submit(() -> {
            currentPhase = Phase.NS_GREEN;
            phaseStartNanos = System.nanoTime();
            scheduleAdvance(currentPhase.baseDurationMs);
        });
    }

    public LightColor getColor(Direction direction) {
        return currentPhase.colorFor(direction.group);
    }

    public Phase getCurrentPhase() {
        return currentPhase;
    }

    @Override
    public void onEmergencyVehicle(Direction direction) {
        executor.submit(() -> handleEmergency(direction));
    }

    @Override
    public void onHeavyTraffic(SignalGroup group) {
        executor.submit(() -> handleHeavyTraffic(group));
    }

    public void shutdown() {
        executor.shutdownNow();
    }

    // ---- Everything below this line only ever runs on the single executor thread ----

    private void advance() {
        currentPhase = currentPhase.next();
        phaseStartNanos = System.nanoTime();
        scheduleAdvance(currentPhase.baseDurationMs);
    }

    private void scheduleAdvance(long delayMs) {
        if (pendingAdvance != null) {
            pendingAdvance.cancel(false);
        }
        pendingAdvance = executor.schedule(this::advance, Math.max(delayMs, 0), TimeUnit.MILLISECONDS);
    }

    private void handleEmergency(Direction direction) {
        SignalGroup target = direction.group;

        if (currentPhase.isGreenFor(target)) {
            return; // already serving this direction, nothing to do
        }

        if (currentPhase.isGreenFor(target.other())) {
            // The opposing group is currently green — the only phase we're ever
            // allowed to shorten. Yellow / all-red are fixed and untouched.
            long elapsedMs = (System.nanoTime() - phaseStartNanos) / 1_000_000;
            long minMs = currentPhase.minDurationMs;
            if (elapsedMs >= minMs) {
                advance(); // cut straight to that group's YELLOW right now
            } else {
                scheduleAdvance(minMs - elapsedMs); // sooner, but never below minimum
            }
        }
        // else: currentPhase is YELLOW or ALL_RED — fixed. Do nothing; the fixed
        // cycle reaches the target group's green on its own right after these
        // mandatory safety phases complete.
    }

    private void handleHeavyTraffic(SignalGroup group) {
        if (!currentPhase.isGreenFor(group)) {
            return; // only extends an ALREADY-active green for this group
        }
        long elapsedMs = (System.nanoTime() - phaseStartNanos) / 1_000_000;
        long maxMs = currentPhase.maxDurationMs;
        if (elapsedMs >= maxMs) {
            return; // already at the cap
        }
        scheduleAdvance(maxMs - elapsedMs);
    }
}
