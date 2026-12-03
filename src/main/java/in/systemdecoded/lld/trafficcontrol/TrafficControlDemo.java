package in.systemdecoded.lld.trafficcontrol;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

enum Aspect {
    RED,
    YELLOW,
    GREEN,
    FLASHING_RED,
    WALK,
    FLASHING_DONT_WALK,
    DONT_WALK,
    UNKNOWN;

    public boolean isActiveTraffic() {
        return this == GREEN || this == YELLOW || this == WALK || this == FLASHING_DONT_WALK;
    }
}

enum ControllerStage {
    GREEN,
    YELLOW,
    ALL_RED,
    FAIL_SAFE
}

record SignalGroupId(String id) {
    SignalGroupId {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("SignalGroupId must not be blank");
        }
    }
}

record PhaseSpec(
        String phaseId,
        Set<SignalGroupId> greenGroups,
        Set<SignalGroupId> pedestrianWalkGroups,
        Duration minGreen,
        Duration defaultGreen,
        Duration maxGreen,
        Duration yellowClearance,
        Duration allRedClearance) {

    PhaseSpec {
        if (phaseId == null || phaseId.isBlank()) {
            throw new IllegalArgumentException("phaseId must not be blank");
        }
        Objects.requireNonNull(greenGroups, "greenGroups");
        Objects.requireNonNull(pedestrianWalkGroups, "pedestrianWalkGroups");
        Objects.requireNonNull(minGreen, "minGreen");
        Objects.requireNonNull(defaultGreen, "defaultGreen");
        Objects.requireNonNull(maxGreen, "maxGreen");
        Objects.requireNonNull(yellowClearance, "yellowClearance");
        Objects.requireNonNull(allRedClearance, "allRedClearance");

        if (greenGroups.isEmpty()) {
            throw new IllegalArgumentException("Phase must activate at least one vehicle green group");
        }
        if (minGreen.isNegative() || minGreen.isZero()) {
            throw new IllegalArgumentException("minGreen must be > 0");
        }
        if (defaultGreen.compareTo(minGreen) < 0) {
            throw new IllegalArgumentException("defaultGreen must be >= minGreen");
        }
        if (maxGreen.compareTo(defaultGreen) < 0) {
            throw new IllegalArgumentException("maxGreen must be >= defaultGreen");
        }
        if (yellowClearance.isNegative() || yellowClearance.isZero()) {
            throw new IllegalArgumentException("yellowClearance must be > 0");
        }
        if (allRedClearance.isNegative() || allRedClearance.isZero()) {
            throw new IllegalArgumentException("allRedClearance must be > 0");
        }

        greenGroups = Set.copyOf(greenGroups);
        pedestrianWalkGroups = Set.copyOf(pedestrianWalkGroups);
        for (SignalGroupId ped : pedestrianWalkGroups) {
            if (greenGroups.contains(ped)) {
                throw new IllegalArgumentException("Group cannot be both vehicle green and pedestrian walk: " + ped.id());
            }
        }
    }
}

record EmergencyRequest(
        String requestId,
        String targetPhaseId,
        int priority,
        long expiresAtNanos) implements Comparable<EmergencyRequest> {

    EmergencyRequest {
        if (requestId == null || requestId.isBlank()) {
            throw new IllegalArgumentException("requestId must not be blank");
        }
        if (targetPhaseId == null || targetPhaseId.isBlank()) {
            throw new IllegalArgumentException("targetPhaseId must not be blank");
        }
        if (priority < 0) {
            throw new IllegalArgumentException("priority must be >= 0");
        }
    }

    @Override
    public int compareTo(EmergencyRequest other) {
        int byPriority = Integer.compare(this.priority, other.priority);
        if (byPriority != 0) {
            return byPriority;
        }
        int byExpiry = Long.compare(this.expiresAtNanos, other.expiresAtNanos);
        return byExpiry != 0 ? byExpiry : this.requestId.compareTo(other.requestId);
    }
}

record SensorReading(int vehicleCount, long observedAtNanos) {
    SensorReading {
        if (vehicleCount < 0) {
            throw new IllegalArgumentException("vehicleCount must be >= 0");
        }
    }
}

record IntersectionSnapshot(
        long epoch,
        String activePhaseId,
        ControllerStage stage,
        Map<SignalGroupId, Aspect> aspects,
        boolean emergencyActive,
        long updatedAtNanos) {}

interface ActuatorPort {
    void apply(Map<SignalGroupId, Aspect> aspects);
}

interface ControlScheduler {
    long nowNanos();
    void executeControl(Runnable task);
    void scheduleControl(long delayNanos, Runnable task);
}

interface TimingStrategy {
    Duration computeGreenDuration(
            PhaseSpec phase,
            Map<SignalGroupId, SensorReading> latestSensors,
            long nowNanos,
            long sensorStaleTtlNanos);
}

final class FixedTimingStrategy implements TimingStrategy {
    @Override
    public Duration computeGreenDuration(
            PhaseSpec phase,
            Map<SignalGroupId, SensorReading> latestSensors,
            long nowNanos,
            long sensorStaleTtlNanos) {
        return phase.defaultGreen();
    }
}

final class AdaptiveTimingStrategy implements TimingStrategy {
    private final int baselineVehicles;
    private final Duration extensionPerExtraVehicle;

    AdaptiveTimingStrategy(int baselineVehicles, Duration extensionPerExtraVehicle) {
        if (baselineVehicles < 0) {
            throw new IllegalArgumentException("baselineVehicles must be >= 0");
        }
        Objects.requireNonNull(extensionPerExtraVehicle, "extensionPerExtraVehicle");
        if (extensionPerExtraVehicle.isNegative()) {
            throw new IllegalArgumentException("extensionPerExtraVehicle must be >= 0");
        }
        this.baselineVehicles = baselineVehicles;
        this.extensionPerExtraVehicle = extensionPerExtraVehicle;
    }

    @Override
    public Duration computeGreenDuration(
            PhaseSpec phase,
            Map<SignalGroupId, SensorReading> latestSensors,
            long nowNanos,
            long sensorStaleTtlNanos) {
        int freshVehicles = 0;
        for (SignalGroupId group : phase.greenGroups()) {
            SensorReading reading = latestSensors.get(group);
            if (reading != null && (nowNanos - reading.observedAtNanos()) <= sensorStaleTtlNanos) {
                freshVehicles += reading.vehicleCount();
            }
        }
        int extra = Math.max(0, freshVehicles - baselineVehicles);
        long baseNanos = phase.defaultGreen().toNanos();
        long maxNanos = phase.maxGreen().toNanos();
        long bonusNanos = Math.min(maxNanos - baseNanos, extra * extensionPerExtraVehicle.toNanos());
        return Duration.ofNanos(baseNanos + bonusNanos);
    }
}

final class ConflictMonitor {
    private final Set<SignalGroupId> allGroups;
    private final Set<SignalGroupId> pedestrianGroups;
    private final Map<SignalGroupId, Set<SignalGroupId>> conflictMatrix;

    ConflictMonitor(
            Set<SignalGroupId> allGroups,
            Set<SignalGroupId> pedestrianGroups,
            Map<SignalGroupId, Set<SignalGroupId>> rawConflicts) {
        Objects.requireNonNull(allGroups, "allGroups");
        Objects.requireNonNull(pedestrianGroups, "pedestrianGroups");
        Objects.requireNonNull(rawConflicts, "rawConflicts");
        if (allGroups.isEmpty()) {
            throw new IllegalArgumentException("allGroups must not be empty");
        }
        for (SignalGroupId ped : pedestrianGroups) {
            if (!allGroups.contains(ped)) {
                throw new IllegalArgumentException("Unknown pedestrian group: " + ped.id());
            }
        }
        this.allGroups = Set.copyOf(allGroups);
        this.pedestrianGroups = Set.copyOf(pedestrianGroups);

        // Symmetrize matrix so one-sided config entries cannot slip past checks.
        Map<SignalGroupId, Set<SignalGroupId>> symmetric = new HashMap<>();
        for (var entry : rawConflicts.entrySet()) {
            SignalGroupId left = Objects.requireNonNull(entry.getKey(), "conflict key");
            if (!this.allGroups.contains(left)) {
                throw new IllegalArgumentException("Unknown group in conflict matrix: " + left.id());
            }
            for (SignalGroupId right : Objects.requireNonNull(entry.getValue(), "conflict set")) {
                if (!this.allGroups.contains(right)) {
                    throw new IllegalArgumentException("Unknown group in conflict matrix: " + right.id());
                }
                if (left.equals(right)) {
                    throw new IllegalArgumentException("Group cannot conflict with itself: " + left.id());
                }
                symmetric.computeIfAbsent(left, k -> new HashSet<>()).add(right);
                symmetric.computeIfAbsent(right, k -> new HashSet<>()).add(left);
            }
        }
        Map<SignalGroupId, Set<SignalGroupId>> frozen = new HashMap<>();
        symmetric.forEach((k, v) -> frozen.put(k, Set.copyOf(v)));
        this.conflictMatrix = Map.copyOf(frozen);
    }

    public boolean containsGroup(SignalGroupId group) {
        return allGroups.contains(group);
    }

    public void validateCyclePhases(List<PhaseSpec> phases) {
        Set<String> seenIds = new HashSet<>();
        for (PhaseSpec phase : phases) {
            if (!seenIds.add(phase.phaseId())) {
                throw new IllegalArgumentException("Duplicate phaseId: " + phase.phaseId());
            }
            List<SignalGroupId> combined = new ArrayList<>();
            for (SignalGroupId g : phase.greenGroups()) {
                if (!allGroups.contains(g)) {
                    throw new IllegalArgumentException("Unknown vehicle group in phase " + phase.phaseId() + ": " + g.id());
                }
                combined.add(g);
            }
            for (SignalGroupId p : phase.pedestrianWalkGroups()) {
                if (!allGroups.contains(p)) {
                    throw new IllegalArgumentException("Unknown pedestrian group in phase " + phase.phaseId() + ": " + p.id());
                }
                combined.add(p);
            }
            for (int i = 0; i < combined.size(); i++) {
                Set<SignalGroupId> conflicts = conflictMatrix.getOrDefault(combined.get(i), Set.of());
                for (int j = i + 1; j < combined.size(); j++) {
                    if (conflicts.contains(combined.get(j))) {
                        throw new IllegalArgumentException(
                                "Phase " + phase.phaseId() + " activates conflicting groups: "
                                        + combined.get(i).id() + " and " + combined.get(j).id());
                    }
                }
            }
        }
    }

    public boolean isSafe(Map<SignalGroupId, Aspect> proposed) {
        if (proposed == null || !proposed.keySet().equals(allGroups)) {
            return false;
        }
        List<SignalGroupId> active = new ArrayList<>();
        boolean sawFlashingRed = false;
        boolean sawNonFailSafeVehicle = false;

        for (var entry : proposed.entrySet()) {
            Aspect aspect = entry.getValue();
            if (aspect == null || aspect == Aspect.UNKNOWN) {
                return false;
            }
            if (aspect == Aspect.FLASHING_RED) {
                sawFlashingRed = true;
            } else if (!pedestrianGroups.contains(entry.getKey())) {
                sawNonFailSafeVehicle = true;
            }
            if (aspect.isActiveTraffic()) {
                active.add(entry.getKey());
            }
        }
        if (sawFlashingRed && sawNonFailSafeVehicle) {
            return false;
        }
        for (int i = 0; i < active.size(); i++) {
            Set<SignalGroupId> conflicts = conflictMatrix.getOrDefault(active.get(i), Set.of());
            for (int j = i + 1; j < active.size(); j++) {
                if (conflicts.contains(active.get(j))) {
                    return false;
                }
            }
        }
        return true;
    }

    public Map<SignalGroupId, Aspect> failSafeSnapshot() {
        Map<SignalGroupId, Aspect> safe = new HashMap<>(allGroups.size() * 2);
        for (SignalGroupId group : allGroups) {
            safe.put(group, pedestrianGroups.contains(group) ? Aspect.DONT_WALK : Aspect.FLASHING_RED);
        }
        return Map.copyOf(safe);
    }
}

interface SignalStageState {
    ControllerStage stage();
    void onTimerExpired(IntersectionController controller);
    void onEmergencyPreempt(IntersectionController controller);
    void onClearEmergency(IntersectionController controller, boolean removed);
    void onHeavyTraffic(IntersectionController controller);
}

final class GreenStageState implements SignalStageState {
    @Override
    public ControllerStage stage() {
        return ControllerStage.GREEN;
    }

    @Override
    public void onTimerExpired(IntersectionController controller) {
        controller.enterYellow();
    }

    @Override
    public void onEmergencyPreempt(IntersectionController controller) {
        controller.evaluatePreemptionInGreen();
    }

    @Override
    public void onClearEmergency(IntersectionController controller, boolean removed) {
        controller.handleClearEmergencyInGreen(removed);
    }

    @Override
    public void onHeavyTraffic(IntersectionController controller) {
        controller.extendActiveGreenIfNeeded();
    }
}

final class YellowStageState implements SignalStageState {
    @Override
    public ControllerStage stage() {
        return ControllerStage.YELLOW;
    }

    @Override
    public void onTimerExpired(IntersectionController controller) {
        controller.enterAllRed();
    }

    @Override
    public void onEmergencyPreempt(IntersectionController controller) {
        // Mandatory clearance: never skip or shorten YELLOW.
    }

    @Override
    public void onClearEmergency(IntersectionController controller, boolean removed) {
        // Queue update takes effect dynamically when ALL_RED finishes.
    }

    @Override
    public void onHeavyTraffic(IntersectionController controller) {
        // Sensor map updated in-place; YELLOW duration is fixed.
    }
}

final class AllRedStageState implements SignalStageState {
    @Override
    public ControllerStage stage() {
        return ControllerStage.ALL_RED;
    }

    @Override
    public void onTimerExpired(IntersectionController controller) {
        controller.enterGreen(controller.resolveNextPhase());
    }

    @Override
    public void onEmergencyPreempt(IntersectionController controller) {
        // Mandatory clearance: never skip or shorten ALL_RED.
    }

    @Override
    public void onClearEmergency(IntersectionController controller, boolean removed) {
        // Queue update takes effect dynamically when ALL_RED finishes.
    }

    @Override
    public void onHeavyTraffic(IntersectionController controller) {
        // Sensor map updated in-place; ALL_RED duration is fixed.
    }
}

final class FailSafeStageState implements SignalStageState {
    @Override
    public ControllerStage stage() {
        return ControllerStage.FAIL_SAFE;
    }

    @Override
    public void onTimerExpired(IntersectionController controller) {}

    @Override
    public void onEmergencyPreempt(IntersectionController controller) {}

    @Override
    public void onClearEmergency(IntersectionController controller, boolean removed) {}

    @Override
    public void onHeavyTraffic(IntersectionController controller) {}
}

final class IntersectionController {
    private static final SignalStageState GREEN_STATE = new GreenStageState();
    private static final SignalStageState YELLOW_STATE = new YellowStageState();
    private static final SignalStageState ALL_RED_STATE = new AllRedStageState();
    private static final SignalStageState FAIL_SAFE_STATE = new FailSafeStageState();

    private static final long MAX_EMERGENCY_HOLD_NANOS = Duration.ofHours(24).toNanos();

    private final List<PhaseSpec> cyclePhases;
    private final Map<String, PhaseSpec> phasesById;
    private final Map<String, Integer> phaseIndexById;
    private final ConflictMonitor conflictMonitor;
    private final ActuatorPort actuator;
    private final ControlScheduler scheduler;
    private final Executor observerExecutor;
    private final long sensorStaleTtlNanos;

    private final List<Consumer<IntersectionSnapshot>> observers = new CopyOnWriteArrayList<>();
    private final Map<SignalGroupId, SensorReading> latestSensors = new ConcurrentHashMap<>();
    private final AtomicBoolean heavyTrafficEvalPending = new AtomicBoolean(false);
    private volatile TimingStrategy timingStrategy;

    // Single-writer state (mutated ONLY on the control thread)
    private boolean started = false;
    private boolean pendingResetBoot = false;
    private long currentEpoch = 0L;
    private PhaseSpec currentPhase;
    private SignalStageState stageState = ALL_RED_STATE;
    private long stageStartNanos;
    private long currentDeadlineNanos;
    private boolean emergencyServingActive = false;
    private final PriorityQueue<EmergencyRequest> activeEmergencies = new PriorityQueue<>();

    private volatile IntersectionSnapshot currentSnapshot;

    IntersectionController(
            List<PhaseSpec> cyclePhases,
            ConflictMonitor conflictMonitor,
            ActuatorPort actuator,
            ControlScheduler scheduler,
            Executor observerExecutor,
            TimingStrategy timingStrategy,
            long sensorStaleTtlNanos) {
        Objects.requireNonNull(cyclePhases, "cyclePhases");
        if (cyclePhases.isEmpty()) {
            throw new IllegalArgumentException("At least one phase is required");
        }
        if (sensorStaleTtlNanos <= 0) {
            throw new IllegalArgumentException("sensorStaleTtlNanos must be > 0");
        }
        this.conflictMonitor = Objects.requireNonNull(conflictMonitor, "conflictMonitor");
        this.conflictMonitor.validateCyclePhases(cyclePhases);

        this.cyclePhases = List.copyOf(cyclePhases);
        Map<String, PhaseSpec> byId = new HashMap<>();
        Map<String, Integer> idxById = new HashMap<>();
        for (int i = 0; i < this.cyclePhases.size(); i++) {
            PhaseSpec p = this.cyclePhases.get(i);
            byId.put(p.phaseId(), p);
            idxById.put(p.phaseId(), i);
        }
        this.phasesById = Map.copyOf(byId);
        this.phaseIndexById = Map.copyOf(idxById);

        this.actuator = Objects.requireNonNull(actuator, "actuator");
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
        this.observerExecutor = Objects.requireNonNull(observerExecutor, "observerExecutor");
        this.timingStrategy = Objects.requireNonNull(timingStrategy, "timingStrategy");
        this.sensorStaleTtlNanos = sensorStaleTtlNanos;

        this.currentPhase = this.cyclePhases.getFirst();
        this.stageStartNanos = scheduler.nowNanos();
        this.currentSnapshot = new IntersectionSnapshot(
                0L,
                currentPhase.phaseId(),
                ControllerStage.ALL_RED,
                buildAspects(currentPhase, ControllerStage.ALL_RED),
                false,
                stageStartNanos);
    }

    public IntersectionSnapshot snapshot() {
        return currentSnapshot;
    }

    public void addObserver(Consumer<IntersectionSnapshot> observer) {
        observers.add(Objects.requireNonNull(observer, "observer"));
    }

    public void removeObserver(Consumer<IntersectionSnapshot> observer) {
        observers.remove(observer);
    }

    public void setTimingStrategy(TimingStrategy timingStrategy) {
        this.timingStrategy = Objects.requireNonNull(timingStrategy, "timingStrategy");
    }

    public void start() {
        runSafely(() -> {
            if (started || stageState == FAIL_SAFE_STATE) {
                return;
            }
            started = true;
            enterGreen(cyclePhases.getFirst());
        });
    }

    public void onVehicleSensorUpdate(SignalGroupId group, int vehicleCount) {
        Objects.requireNonNull(group, "group");
        if (!conflictMonitor.containsGroup(group)) {
            throw new IllegalArgumentException("Unknown signal group: " + group.id());
        }
        if (vehicleCount < 0) {
            throw new IllegalArgumentException("vehicleCount must be >= 0");
        }
        // Coalesce in-place so sensor bursts never flood the control queue.
        latestSensors.put(group, new SensorReading(vehicleCount, scheduler.nowNanos()));
        if (heavyTrafficEvalPending.compareAndSet(false, true)) {
            runSafely(() -> {
                heavyTrafficEvalPending.set(false);
                stageState.onHeavyTraffic(this);
            });
        }
    }

    public void requestEmergencyPreemption(
            String requestId,
            String targetPhaseId,
            int priority,
            Duration maxHold) {
        if (requestId == null || requestId.isBlank()) {
            throw new IllegalArgumentException("requestId must not be blank");
        }
        if (targetPhaseId == null || !phasesById.containsKey(targetPhaseId)) {
            throw new IllegalArgumentException("Unknown phase: " + targetPhaseId);
        }
        if (priority < 0) {
            throw new IllegalArgumentException("priority must be >= 0");
        }
        Objects.requireNonNull(maxHold, "maxHold");
        if (maxHold.isNegative() || maxHold.isZero() || maxHold.toNanos() > MAX_EMERGENCY_HOLD_NANOS) {
            throw new IllegalArgumentException("maxHold must be between 1ns and 24h");
        }

        long expiresAt = scheduler.nowNanos() + maxHold.toNanos();
        runSafely(() -> {
            if (stageState == FAIL_SAFE_STATE) {
                return;
            }
            activeEmergencies.removeIf(r -> r.requestId().equals(requestId));
            activeEmergencies.offer(new EmergencyRequest(requestId, targetPhaseId, priority, expiresAt));
            stageState.onEmergencyPreempt(this);
        });
    }

    public void clearEmergency(String requestId) {
        if (requestId == null || requestId.isBlank()) {
            throw new IllegalArgumentException("requestId must not be blank");
        }
        runSafely(() -> {
            if (stageState == FAIL_SAFE_STATE) {
                return;
            }
            boolean removed = activeEmergencies.removeIf(r -> r.requestId().equals(requestId));
            stageState.onClearEmergency(this, removed);
        });
    }

    public void triggerHardwareFault(String reason) {
        String safeReason = (reason == null || reason.isBlank()) ? "External hardware fault" : reason;
        runSafely(() -> latchFailSafe(safeReason));
    }

    public void resetFromFailSafe() {
        runSafely(() -> {
            if (stageState != FAIL_SAFE_STATE) {
                return;
            }
            started = true;
            pendingResetBoot = true;
            emergencyServingActive = false;
            activeEmergencies.clear();
            currentPhase = cyclePhases.getFirst();
            enterAllRed();
        });
    }

    // ---- Package-private hooks executed exclusively on the control thread ----

    private void runSafely(Runnable action) {
        scheduler.executeControl(() -> {
            try {
                pruneExpiredEmergencies();
                action.run();
            } catch (Throwable t) {
                latchFailSafe("Control-loop error: " + t.getMessage());
            }
        });
    }

    private void scheduleTransition(long expectedEpoch, long delayNanos) {
        long safeDelay = Math.max(0L, delayNanos);
        currentDeadlineNanos = scheduler.nowNanos() + safeDelay;
        scheduler.scheduleControl(safeDelay, () -> runSafely(() -> {
            if (stageState == FAIL_SAFE_STATE || currentEpoch != expectedEpoch) {
                return;
            }
            stageState.onTimerExpired(this);
        }));
    }

    void evaluatePreemptionInGreen() {
        EmergencyRequest top = activeEmergencies.peek();
        if (top == null) {
            return;
        }
        if (currentPhase.phaseId().equals(top.targetPhaseId())) {
            emergencyServingActive = true;
            long now = scheduler.nowNanos();
            long minEnd = stageStartNanos + currentPhase.minGreen().toNanos();
            long targetEnd = (top.expiresAtNanos() - minEnd) >= 0L ? top.expiresAtNanos() : minEnd;
            long delay = Math.max(1L, targetEnd - now);
            scheduleTransition(++currentEpoch, delay);
        } else {
            emergencyServingActive = false;
            transitionToYellowRespectingMinGreen();
        }
    }

    void handleClearEmergencyInGreen(boolean removed) {
        // Guard: ignore duplicate/unknown clears so normal GREEN is never cut short.
        if (!removed || !emergencyServingActive) {
            return;
        }
        if (activeEmergencies.isEmpty()) {
            emergencyServingActive = false;
            transitionToYellowRespectingMinGreen();
        } else {
            evaluatePreemptionInGreen();
        }
    }

    void extendActiveGreenIfNeeded() {
        if (emergencyServingActive) {
            return;
        }
        long now = scheduler.nowNanos();
        Duration target = timingStrategy.computeGreenDuration(
                currentPhase, latestSensors, now, sensorStaleTtlNanos);
        long maxDeadline = stageStartNanos + currentPhase.maxGreen().toNanos();
        long candidateDeadline = Math.min(maxDeadline, stageStartNanos + target.toNanos());
        if ((candidateDeadline - currentDeadlineNanos) > 0L) {
            scheduleTransition(++currentEpoch, Math.max(1L, candidateDeadline - now));
        }
    }

    private void transitionToYellowRespectingMinGreen() {
        long now = scheduler.nowNanos();
        long elapsed = now - stageStartNanos;
        long minGreenNanos = currentPhase.minGreen().toNanos();
        if (elapsed >= minGreenNanos) {
            enterYellow();
        } else {
            scheduleTransition(++currentEpoch, minGreenNanos - elapsed);
        }
    }

    void enterGreen(PhaseSpec phase) {
        currentPhase = phase;
        stageState = GREEN_STATE;
        stageStartNanos = scheduler.nowNanos();
        long epoch = ++currentEpoch;
        if (!commitOrFailSafe(buildAspects(phase, ControllerStage.GREEN))) {
            return;
        }

        EmergencyRequest top = activeEmergencies.peek();
        if (top != null && top.targetPhaseId().equals(phase.phaseId())) {
            emergencyServingActive = true;
            long minGreenNanos = phase.minGreen().toNanos();
            long requestedHold = Math.max(minGreenNanos, top.expiresAtNanos() - stageStartNanos);
            scheduleTransition(epoch, requestedHold);
        } else {
            emergencyServingActive = false;
            Duration greenDuration = timingStrategy.computeGreenDuration(
                    phase, latestSensors, stageStartNanos, sensorStaleTtlNanos);
            scheduleTransition(epoch, greenDuration.toNanos());
        }
    }

    void enterYellow() {
        stageState = YELLOW_STATE;
        stageStartNanos = scheduler.nowNanos();
        emergencyServingActive = false;
        long epoch = ++currentEpoch;
        if (!commitOrFailSafe(buildAspects(currentPhase, ControllerStage.YELLOW))) {
            return;
        }
        scheduleTransition(epoch, currentPhase.yellowClearance().toNanos());
    }

    void enterAllRed() {
        stageState = ALL_RED_STATE;
        stageStartNanos = scheduler.nowNanos();
        emergencyServingActive = false;
        long epoch = ++currentEpoch;
        if (!commitOrFailSafe(buildAspects(currentPhase, ControllerStage.ALL_RED))) {
            return;
        }
        // Resolve next phase dynamically AFTER ALL_RED completes.
        scheduleTransition(epoch, currentPhase.allRedClearance().toNanos());
    }

    PhaseSpec resolveNextPhase() {
        pruneExpiredEmergencies();
        boolean bootFirst = pendingResetBoot;
        pendingResetBoot = false;

        EmergencyRequest top = activeEmergencies.peek();
        if (top != null) {
            return phasesById.get(top.targetPhaseId());
        }
        if (bootFirst) {
            return cyclePhases.getFirst();
        }
        int currentIdx = phaseIndexById.get(currentPhase.phaseId());
        return cyclePhases.get((currentIdx + 1) % cyclePhases.size());
    }

    private void pruneExpiredEmergencies() {
        long now = scheduler.nowNanos();
        activeEmergencies.removeIf(r -> (now - r.expiresAtNanos()) >= 0L);
    }

    private boolean commitOrFailSafe(Map<SignalGroupId, Aspect> proposed) {
        if (!conflictMonitor.isSafe(proposed)) {
            latchFailSafe("ConflictMonitor rejected unsafe aspect combination");
            return false;
        }
        actuator.apply(proposed);
        publishSnapshot(currentPhase.phaseId(), stageState.stage(), proposed, !activeEmergencies.isEmpty());
        return true;
    }

    private void latchFailSafe(String reason) {
        stageState = FAIL_SAFE_STATE;
        emergencyServingActive = false;
        pendingResetBoot = false;
        ++currentEpoch;
        Map<SignalGroupId, Aspect> safe = conflictMonitor.failSafeSnapshot();
        // Publish FAIL_SAFE snapshot before touching potentially broken hardware.
        publishSnapshot("FAIL_SAFE", ControllerStage.FAIL_SAFE, safe, false);
        try {
            actuator.apply(safe);
        } catch (Throwable actuatorErr) {
            System.err.println("[FAIL_SAFE] Actuator error (" + reason + "): " + actuatorErr.getMessage());
        }
    }

    private void publishSnapshot(
            String phaseId,
            ControllerStage stage,
            Map<SignalGroupId, Aspect> aspects,
            boolean emergencyActive) {
        IntersectionSnapshot snap = new IntersectionSnapshot(
                currentEpoch, phaseId, stage, aspects, emergencyActive, scheduler.nowNanos());
        currentSnapshot = snap;
        for (Consumer<IntersectionSnapshot> observer : observers) {
            observerExecutor.execute(() -> {
                try {
                    observer.accept(snap);
                } catch (Throwable ignored) {
                    // Observer failures are isolated from the control loop.
                }
            });
        }
    }

    private Map<SignalGroupId, Aspect> buildAspects(PhaseSpec phase, ControllerStage stage) {
        Map<SignalGroupId, Aspect> map = new HashMap<>();
        for (PhaseSpec p : cyclePhases) {
            p.greenGroups().forEach(g -> map.putIfAbsent(g, Aspect.RED));
            p.pedestrianWalkGroups().forEach(g -> map.putIfAbsent(g, Aspect.DONT_WALK));
        }
        if (stage == ControllerStage.GREEN) {
            phase.greenGroups().forEach(g -> map.put(g, Aspect.GREEN));
            phase.pedestrianWalkGroups().forEach(g -> map.put(g, Aspect.WALK));
        } else if (stage == ControllerStage.YELLOW) {
            phase.greenGroups().forEach(g -> map.put(g, Aspect.YELLOW));
            phase.pedestrianWalkGroups().forEach(g -> map.put(g, Aspect.FLASHING_DONT_WALK));
        }
        return Map.copyOf(map);
    }
}
