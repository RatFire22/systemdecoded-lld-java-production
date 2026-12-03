package in.systemdecoded.lld.parkinglot;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

enum SpotSize {
    MOTORCYCLE("M"),
    COMPACT("C"),
    LARGE("L");

    private final String shortCode;

    SpotSize(String shortCode) {
        this.shortCode = shortCode;
    }

    public String shortCode() {
        return shortCode;
    }
}

enum VehicleType {
    MOTORCYCLE(List.of(SpotSize.MOTORCYCLE, SpotSize.COMPACT, SpotSize.LARGE)),
    CAR(List.of(SpotSize.COMPACT, SpotSize.LARGE)),
    TRUCK(List.of(SpotSize.LARGE));

    private final List<SpotSize> compatibleSizes;

    VehicleType(List<SpotSize> compatibleSizes) {
        this.compatibleSizes = compatibleSizes;
    }

    public List<SpotSize> compatibleSizesInFitOrder() {
        return compatibleSizes;
    }
}

enum SpotStatus {
    FREE,
    OCCUPIED
}

enum TicketStatus {
    ACTIVE,
    EXITED
}

record Vehicle(String licensePlate, VehicleType type) {
    Vehicle {
        if (licensePlate == null || licensePlate.isBlank()) {
            throw new IllegalArgumentException("licensePlate must not be null or blank");
        }
        licensePlate = licensePlate.trim().toUpperCase(Locale.ROOT);
        Objects.requireNonNull(type, "type must not be null");
    }
}

record ExitReceipt(
        String ticketId,
        String licensePlate,
        String spotId,
        Duration duration,
        long feeCents) {
    ExitReceipt {
        if (ticketId == null || ticketId.isBlank()) {
            throw new IllegalArgumentException("ticketId must not be null or blank");
        }
        if (licensePlate == null || licensePlate.isBlank()) {
            throw new IllegalArgumentException("licensePlate must not be null or blank");
        }
        if (spotId == null || spotId.isBlank()) {
            throw new IllegalArgumentException("spotId must not be null or blank");
        }
        Objects.requireNonNull(duration, "duration must not be null");
        if (duration.isNegative()) {
            throw new IllegalArgumentException("duration must not be negative");
        }
        if (feeCents < 0) {
            throw new IllegalArgumentException("feeCents must not be negative");
        }
    }
}

final class ParkingSpot implements Comparable<ParkingSpot> {
    private final String id;
    private final int floorNumber;
    private final int spotNumber;
    private final SpotSize size;
    private final AtomicReference<SpotStatus> status = new AtomicReference<>(SpotStatus.FREE);

    public ParkingSpot(String id, int floorNumber, int spotNumber, SpotSize size) {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("spot id must not be null or blank");
        }
        if (floorNumber < 1) {
            throw new IllegalArgumentException("floorNumber must be >= 1");
        }
        if (spotNumber < 1) {
            throw new IllegalArgumentException("spotNumber must be >= 1");
        }
        this.id = id;
        this.floorNumber = floorNumber;
        this.spotNumber = spotNumber;
        this.size = Objects.requireNonNull(size, "size must not be null");
    }

    public String id() { return id; }
    public int floorNumber() { return floorNumber; }
    public int spotNumber() { return spotNumber; }
    public SpotSize size() { return size; }
    public boolean isFree() { return status.get() == SpotStatus.FREE; }

    public boolean tryOccupy() {
        return status.compareAndSet(SpotStatus.FREE, SpotStatus.OCCUPIED);
    }

    public boolean release() {
        return status.compareAndSet(SpotStatus.OCCUPIED, SpotStatus.FREE);
    }

    @Override
    public int compareTo(ParkingSpot other) {
        int cmp = Integer.compare(this.floorNumber, other.floorNumber);
        if (cmp != 0) return cmp;
        cmp = this.size.compareTo(other.size);
        if (cmp != 0) return cmp;
        cmp = Integer.compare(this.spotNumber, other.spotNumber);
        if (cmp != 0) return cmp;
        return this.id.compareTo(other.id);
    }
}

final class ParkingFloor {
    private final int floorNumber;
    private final EnumMap<SpotSize, ConcurrentSkipListSet<ParkingSpot>> freeSpotsBySize =
            new EnumMap<>(SpotSize.class);
    private final EnumMap<SpotSize, AtomicInteger> availableCounts =
            new EnumMap<>(SpotSize.class);
    private final EnumMap<SpotSize, Integer> totalCounts =
            new EnumMap<>(SpotSize.class);

    public ParkingFloor(int floorNumber, Map<SpotSize, Integer> spotCounts) {
        if (floorNumber < 1) {
            throw new IllegalArgumentException("floorNumber must be >= 1");
        }
        Objects.requireNonNull(spotCounts, "spotCounts must not be null");
        this.floorNumber = floorNumber;

        for (SpotSize size : SpotSize.values()) {
            int count = spotCounts.getOrDefault(size, 0);
            if (count < 0) {
                throw new IllegalArgumentException("Negative spot count for " + size + ": " + count);
            }
            ConcurrentSkipListSet<ParkingSpot> freeSet = new ConcurrentSkipListSet<>();
            for (int i = 1; i <= count; i++) {
                String spotId = "F" + floorNumber + "-" + size.shortCode() + i;
                freeSet.add(new ParkingSpot(spotId, floorNumber, i, size));
            }
            freeSpotsBySize.put(size, freeSet);
            availableCounts.put(size, new AtomicInteger(count));
            totalCounts.put(size, count);
        }
    }

    public int floorNumber() {
        return floorNumber;
    }

    public Optional<ParkingSpot> tryClaimNearest(SpotSize size) {
        Objects.requireNonNull(size, "size must not be null");
        ParkingSpot spot = freeSpotsBySize.get(size).pollFirst();
        if (spot == null) {
            return Optional.empty();
        }
        if (!spot.tryOccupy()) {
            throw new IllegalStateException("Corrupted spot state for " + spot.id());
        }
        availableCounts.get(size).decrementAndGet();
        return Optional.of(spot);
    }

    public void releaseSpot(ParkingSpot spot) {
        Objects.requireNonNull(spot, "spot must not be null");
        if (spot.floorNumber() != this.floorNumber) {
            throw new IllegalArgumentException(
                    "Spot " + spot.id() + " does not belong to floor " + this.floorNumber);
        }
        if (!spot.release()) {
            throw new IllegalStateException("Spot is already free: " + spot.id());
        }
        freeSpotsBySize.get(spot.size()).add(spot);
        availableCounts.get(spot.size()).incrementAndGet();
    }

    // Clamp at 0 for transient reads if a spot is polled right before a concurrent add increments the counter.
    public int availableCount(SpotSize size) {
        Objects.requireNonNull(size, "size must not be null");
        return Math.max(0, availableCounts.get(size).get());
    }

    public int totalCount(SpotSize size) {
        Objects.requireNonNull(size, "size must not be null");
        return totalCounts.get(size);
    }
}

final class Ticket {
    private final String ticketId;
    private final Vehicle vehicle;
    private final ParkingSpot spot;
    private final String entranceGateId;
    private final Instant entryTime;
    private final AtomicReference<TicketStatus> status = new AtomicReference<>(TicketStatus.ACTIVE);
    private volatile Instant exitTime;

    public Ticket(
            String ticketId,
            Vehicle vehicle,
            ParkingSpot spot,
            String entranceGateId,
            Instant entryTime) {
        if (ticketId == null || ticketId.isBlank()) {
            throw new IllegalArgumentException("ticketId must not be null or blank");
        }
        if (entranceGateId == null || entranceGateId.isBlank()) {
            throw new IllegalArgumentException("entranceGateId must not be null or blank");
        }
        this.ticketId = ticketId;
        this.vehicle = Objects.requireNonNull(vehicle, "vehicle must not be null");
        this.spot = Objects.requireNonNull(spot, "spot must not be null");
        this.entranceGateId = entranceGateId;
        this.entryTime = Objects.requireNonNull(entryTime, "entryTime must not be null");
    }

    public String ticketId() { return ticketId; }
    public Vehicle vehicle() { return vehicle; }
    public ParkingSpot spot() { return spot; }
    public String entranceGateId() { return entranceGateId; }
    public Instant entryTime() { return entryTime; }
    public TicketStatus status() { return status.get(); }
    public Instant exitTime() { return exitTime; }

    public boolean markExited(Instant exitTime) {
        Objects.requireNonNull(exitTime, "exitTime must not be null");
        if (exitTime.isBefore(entryTime)) {
            throw new IllegalArgumentException("exitTime cannot precede entryTime");
        }
        if (!status.compareAndSet(TicketStatus.ACTIVE, TicketStatus.EXITED)) {
            return false;
        }
        this.exitTime = exitTime;
        return true;
    }
}

interface SpotAssignmentStrategy {
    Optional<ParkingSpot> allocate(
            List<ParkingFloor> floorsInPreferenceOrder,
            List<SpotSize> compatibleSizesInFitOrder);
}

final class NearestFirstStrategy implements SpotAssignmentStrategy {
    @Override
    public Optional<ParkingSpot> allocate(
            List<ParkingFloor> floorsInPreferenceOrder,
            List<SpotSize> compatibleSizesInFitOrder) {
        for (ParkingFloor floor : floorsInPreferenceOrder) {
            for (SpotSize size : compatibleSizesInFitOrder) {
                Optional<ParkingSpot> claimed = floor.tryClaimNearest(size);
                if (claimed.isPresent()) {
                    return claimed;
                }
            }
        }
        return Optional.empty();
    }
}

final class BestFitFirstStrategy implements SpotAssignmentStrategy {
    @Override
    public Optional<ParkingSpot> allocate(
            List<ParkingFloor> floorsInPreferenceOrder,
            List<SpotSize> compatibleSizesInFitOrder) {
        for (SpotSize size : compatibleSizesInFitOrder) {
            for (ParkingFloor floor : floorsInPreferenceOrder) {
                Optional<ParkingSpot> claimed = floor.tryClaimNearest(size);
                if (claimed.isPresent()) {
                    return claimed;
                }
            }
        }
        return Optional.empty();
    }
}

interface PricingStrategy {
    long calculateFeeCents(Ticket ticket, Instant exitTime);
}

final class HourlyPricingStrategy implements PricingStrategy {
    private static final long SECONDS_PER_HOUR = 3600L;
    private final EnumMap<SpotSize, Long> hourlyRatesCents;

    public HourlyPricingStrategy(Map<SpotSize, Long> hourlyRatesCents) {
        Objects.requireNonNull(hourlyRatesCents, "hourlyRatesCents must not be null");
        EnumMap<SpotSize, Long> validated = new EnumMap<>(SpotSize.class);
        for (SpotSize size : SpotSize.values()) {
            Long rate = hourlyRatesCents.get(size);
            if (rate == null || rate < 0) {
                throw new IllegalArgumentException("Missing or negative hourly rate for " + size);
            }
            validated.put(size, rate);
        }
        this.hourlyRatesCents = validated;
    }

    @Override
    public long calculateFeeCents(Ticket ticket, Instant exitTime) {
        Objects.requireNonNull(ticket, "ticket must not be null");
        Objects.requireNonNull(exitTime, "exitTime must not be null");
        if (exitTime.isBefore(ticket.entryTime())) {
            throw new IllegalArgumentException("exitTime cannot precede entryTime");
        }
        Duration duration = Duration.between(ticket.entryTime(), exitTime);
        long totalSeconds = duration.getSeconds();
        int remNanos = duration.getNano();
        long billableHours = (totalSeconds / SECONDS_PER_HOUR)
                + ((totalSeconds % SECONDS_PER_HOUR > 0 || remNanos > 0) ? 1L : 0L);
        billableHours = Math.max(1L, billableHours); // Minimum 1-hour charge
        return Math.multiplyExact(billableHours, hourlyRatesCents.get(ticket.spot().size()));
    }
}

final class FlatRatePricingStrategy implements PricingStrategy {
    private final long flatFeeCents;

    public FlatRatePricingStrategy(long flatFeeCents) {
        if (flatFeeCents < 0) {
            throw new IllegalArgumentException("flatFeeCents must not be negative");
        }
        this.flatFeeCents = flatFeeCents;
    }

    @Override
    public long calculateFeeCents(Ticket ticket, Instant exitTime) {
        Objects.requireNonNull(ticket, "ticket must not be null");
        Objects.requireNonNull(exitTime, "exitTime must not be null");
        if (exitTime.isBefore(ticket.entryTime())) {
            throw new IllegalArgumentException("exitTime cannot precede entryTime");
        }
        return flatFeeCents;
    }
}

final class ParkingLot {
    private final Map<Integer, ParkingFloor> floorsByNumber;
    private final Map<String, List<ParkingFloor>> floorsByGate;
    private final String defaultGateId;
    private final ConcurrentHashMap<String, Ticket> activeTickets = new ConcurrentHashMap<>();
    private final Set<String> activePlates = ConcurrentHashMap.newKeySet();
    private final AtomicLong ticketSequence = new AtomicLong(1000L);

    private volatile SpotAssignmentStrategy assignmentStrategy;
    private volatile PricingStrategy pricingStrategy;
    private final Clock clock;

    public ParkingLot(
            List<ParkingFloor> floors,
            Map<String, List<Integer>> gateFloorOrders,
            SpotAssignmentStrategy assignmentStrategy,
            PricingStrategy pricingStrategy,
            Clock clock) {
        Objects.requireNonNull(floors, "floors must not be null");
        if (floors.isEmpty()) {
            throw new IllegalArgumentException("ParkingLot must have at least one floor");
        }
        Objects.requireNonNull(gateFloorOrders, "gateFloorOrders must not be null");
        if (gateFloorOrders.isEmpty()) {
            throw new IllegalArgumentException("ParkingLot must have at least one entrance gate");
        }

        Map<Integer, ParkingFloor> floorMap = new HashMap<>();
        for (ParkingFloor floor : floors) {
            Objects.requireNonNull(floor, "floor must not be null");
            if (floorMap.putIfAbsent(floor.floorNumber(), floor) != null) {
                throw new IllegalArgumentException("Duplicate floor number: " + floor.floorNumber());
            }
        }
        this.floorsByNumber = Map.copyOf(floorMap);

        Map<String, List<ParkingFloor>> gateMap = new LinkedHashMap<>();
        for (Map.Entry<String, List<Integer>> entry : gateFloorOrders.entrySet()) {
            String gateId = entry.getKey();
            if (gateId == null || gateId.isBlank()) {
                throw new IllegalArgumentException("gateId must not be null or blank");
            }
            List<Integer> order = Objects.requireNonNull(entry.getValue(), "floor order must not be null");
            if (order.isEmpty()) {
                throw new IllegalArgumentException("Gate " + gateId + " must reference at least one floor");
            }
            List<ParkingFloor> resolved = new ArrayList<>(order.size());
            for (Integer floorNum : order) {
                ParkingFloor floor = floorsByNumber.get(floorNum);
                if (floor == null) {
                    throw new IllegalArgumentException("Gate " + gateId + " references unknown floor: " + floorNum);
                }
                resolved.add(floor);
            }
            gateMap.put(gateId, List.copyOf(resolved));
        }
        this.floorsByGate = Map.copyOf(gateMap);
        this.defaultGateId = gateMap.keySet().iterator().next();
        this.assignmentStrategy = Objects.requireNonNull(assignmentStrategy, "assignmentStrategy must not be null");
        this.pricingStrategy = Objects.requireNonNull(pricingStrategy, "pricingStrategy must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public Ticket parkVehicle(Vehicle vehicle) {
        return parkVehicle(defaultGateId, vehicle);
    }

    public Ticket parkVehicle(String gateId, Vehicle vehicle) {
        if (gateId == null || gateId.isBlank()) {
            throw new IllegalArgumentException("gateId must not be null or blank");
        }
        Objects.requireNonNull(vehicle, "vehicle must not be null");
        List<ParkingFloor> orderedFloors = floorsByGate.get(gateId);
        if (orderedFloors == null) {
            throw new IllegalArgumentException("Unknown entrance gate: " + gateId);
        }

        if (!activePlates.add(vehicle.licensePlate())) {
            throw new IllegalStateException("Vehicle already parked: " + vehicle.licensePlate());
        }

        ParkingSpot claimed = null;
        try {
            claimed = assignmentStrategy
                    .allocate(orderedFloors, vehicle.type().compatibleSizesInFitOrder())
                    .orElseThrow(() -> new IllegalStateException(
                            "Parking lot is full for vehicle type: " + vehicle.type()));

            String ticketId = "TKT-" + ticketSequence.incrementAndGet();
            Ticket ticket = new Ticket(ticketId, vehicle, claimed, gateId, clock.instant());
            activeTickets.put(ticketId, ticket);
            return ticket;
        } catch (Throwable t) {
            if (claimed != null) {
                floorsByNumber.get(claimed.floorNumber()).releaseSpot(claimed);
            }
            activePlates.remove(vehicle.licensePlate());
            throw t;
        }
    }

    public ExitReceipt unparkVehicle(String ticketId) {
        if (ticketId == null || ticketId.isBlank()) {
            throw new IllegalArgumentException("ticketId must not be null or blank");
        }
        Ticket ticket = activeTickets.get(ticketId);
        if (ticket == null) {
            throw new IllegalArgumentException("Unknown or inactive ticket: " + ticketId);
        }

        Instant exitTime = clock.instant();
        if (!ticket.markExited(exitTime)) {
            throw new IllegalStateException("Ticket already exited: " + ticketId);
        }

        try {
            PricingStrategy strategy = this.pricingStrategy;
            long feeCents = strategy.calculateFeeCents(ticket, exitTime);
            Duration stayed = Duration.between(ticket.entryTime(), exitTime);
            return new ExitReceipt(
                    ticket.ticketId(),
                    ticket.vehicle().licensePlate(),
                    ticket.spot().id(),
                    stayed,
                    feeCents);
        } finally {
            ParkingSpot spot = ticket.spot();
            floorsByNumber.get(spot.floorNumber()).releaseSpot(spot);
            activeTickets.remove(ticketId, ticket);
            activePlates.remove(ticket.vehicle().licensePlate());
        }
    }

    public void setAssignmentStrategy(SpotAssignmentStrategy assignmentStrategy) {
        this.assignmentStrategy = Objects.requireNonNull(assignmentStrategy, "assignmentStrategy must not be null");
    }

    public void setPricingStrategy(PricingStrategy pricingStrategy) {
        this.pricingStrategy = Objects.requireNonNull(pricingStrategy, "pricingStrategy must not be null");
    }

    public int availableSpots(SpotSize size) {
        Objects.requireNonNull(size, "size must not be null");
        int total = 0;
        for (ParkingFloor floor : floorsByNumber.values()) {
            total += floor.availableCount(size);
        }
        return total;
    }

    public int availableSpotsOnFloor(int floorNumber, SpotSize size) {
        ParkingFloor floor = floorsByNumber.get(floorNumber);
        if (floor == null) {
            throw new IllegalArgumentException("Unknown floor: " + floorNumber);
        }
        return floor.availableCount(size);
    }

    public int activeTicketCount() {
        return activeTickets.size();
    }
}
