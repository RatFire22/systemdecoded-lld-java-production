package in.systemdecoded.lld.parkinglot;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

enum SpotType { COMPACT, LARGE, HANDICAPPED }

enum VehicleType {
    MOTORCYCLE, CAR, TRUCK;

    public List<SpotType> baseFallbackOrder() {
        return switch (this) {
            case MOTORCYCLE, CAR -> List.of(SpotType.COMPACT, SpotType.LARGE);
            case TRUCK -> List.of(SpotType.LARGE);
        };
    }
}

class Vehicle {
    private final String licensePlate;
    private final VehicleType type;
    private final boolean hasAccessibilityPermit;

    public Vehicle(String licensePlate, VehicleType type, boolean hasAccessibilityPermit) {
        this.licensePlate = Objects.requireNonNull(licensePlate);
        this.type = Objects.requireNonNull(type);
        this.hasAccessibilityPermit = hasAccessibilityPermit;
    }

    public String getLicensePlate() { return licensePlate; }
    public VehicleType getType() { return type; }
    public boolean hasAccessibilityPermit() { return hasAccessibilityPermit; }
}

class VehicleFactory {
    public static Vehicle create(String licensePlate, VehicleType type, boolean hasAccessibilityPermit) {
        return new Vehicle(licensePlate, type, hasAccessibilityPermit);
    }
}

class ParkingSpot {
    private final String id;
    private final SpotType type;
    private final int levelId;

    public ParkingSpot(String id, SpotType type, int levelId) {
        this.id = id;
        this.type = type;
        this.levelId = levelId;
    }

    public String getId() { return id; }
    public SpotType getType() { return type; }
    public int getLevelId() { return levelId; }
}

// Each (level, spotType) bucket is a lock-free ConcurrentLinkedQueue paired with an
// O(1) AtomicInteger availability counter for entrance display boards.
final class Level {
    private final int id;
    private final Map<SpotType, ConcurrentLinkedQueue<ParkingSpot>> availableSpots = new EnumMap<>(SpotType.class);
    private final Map<SpotType, AtomicInteger> availableCounts = new EnumMap<>(SpotType.class);

    public Level(int id, Map<SpotType, Integer> spotCounts) {
        this.id = id;
        for (SpotType type : SpotType.values()) {
            int count = Math.max(0, spotCounts.getOrDefault(type, 0));
            ConcurrentLinkedQueue<ParkingSpot> queue = new ConcurrentLinkedQueue<>();
            for (int i = 0; i < count; i++) {
                queue.add(new ParkingSpot(id + "-" + type + "-" + i, type, id));
            }
            availableSpots.put(type, queue);
            availableCounts.put(type, new AtomicInteger(count));
        }
    }

    public int getId() { return id; }

    public Optional<ParkingSpot> tryClaim(SpotType type) {
        ParkingSpot spot = availableSpots.get(type).poll();
        if (spot != null) {
            availableCounts.get(type).decrementAndGet();
            return Optional.of(spot);
        }
        return Optional.empty();
    }

    public void release(ParkingSpot spot) {
        availableSpots.get(spot.getType()).offer(spot);
        availableCounts.get(spot.getType()).incrementAndGet();
    }

    // O(1) non-blocking read (replaces O(N) ConcurrentLinkedQueue.size())
    public int availableCount(SpotType type) {
        return Math.max(0, availableCounts.get(type).get());
    }
}

final class Ticket {
    private final String id;
    private final String licensePlate;
    private final VehicleType vehicleType;
    private final ParkingSpot spot;
    private final long entryNanos;
    private volatile long exitNanos = -1L;
    private volatile boolean closed = false;

    public Ticket(String id, String licensePlate, VehicleType vehicleType, ParkingSpot spot, long entryNanos) {
        this.id = id;
        this.licensePlate = licensePlate;
        this.vehicleType = vehicleType;
        this.spot = spot;
        this.entryNanos = entryNanos;
    }

    public String getId() { return id; }
    public String getLicensePlate() { return licensePlate; }
    public ParkingSpot getSpot() { return spot; }
    public VehicleType getVehicleType() { return vehicleType; }
    public boolean isClosed() { return closed; }

    public synchronized boolean closeIfOpen(long exitNanos) {
        if (closed) return false;
        this.exitNanos = exitNanos;
        this.closed = true;
        return true;
    }

    public long getDurationNanos(long nowNanos) {
        long end = closed ? exitNanos : nowNanos;
        return Math.max(0L, end - entryNanos); // Immune to NTP backward jumps
    }
}

class TicketFactory {
    public Ticket issue(String licensePlate, VehicleType vehicleType, ParkingSpot spot, long entryNanos) {
        return new Ticket(UUID.randomUUID().toString(), licensePlate, vehicleType, spot, entryNanos);
    }
}

// Integer-cent fee calculation (zero floating-point money bugs)
interface FeeCalculator {
    long calculateFeeCents(VehicleType type, long durationNanos);
}

final class HourlyFeeCalculator implements FeeCalculator {
    private static final long NANOS_PER_HOUR = Duration.ofHours(1).toNanos();
    private final Map<VehicleType, Long> hourlyRatesCents;

    public HourlyFeeCalculator(Map<VehicleType, Long> hourlyRatesCents) {
        // Validate all VehicleTypes upfront so unparkVehicle() can never NPE on exit
        for (VehicleType vt : VehicleType.values()) {
            Long rate = hourlyRatesCents.get(vt);
            if (rate == null || rate < 0) {
                throw new IllegalArgumentException("Missing or invalid rate for " + vt);
            }
        }
        this.hourlyRatesCents = Map.copyOf(hourlyRatesCents);
    }

    @Override
    public long calculateFeeCents(VehicleType type, long durationNanos) {
        long clampedNanos = Math.max(0L, durationNanos);
        if (clampedNanos == 0L) return 0L;
        long billableHours = (clampedNanos + NANOS_PER_HOUR - 1L) / NANOS_PER_HOUR;
        return Math.multiplyExact(billableHours, hourlyRatesCents.get(type));
    }
}

interface SpotAllocationStrategy {
    Optional<ParkingSpot> allocate(List<Level> levelsInEntranceOrder, List<SpotType> allowedTypesInFitOrder);
}

// Levels are pre-sorted per entrance gate — zero per-call list allocation or sorting
final class NearestFirstStrategy implements SpotAllocationStrategy {
    @Override
    public Optional<ParkingSpot> allocate(List<Level> levelsInEntranceOrder, List<SpotType> allowedTypesInFitOrder) {
        for (Level level : levelsInEntranceOrder) {
            for (SpotType type : allowedTypesInFitOrder) {
                Optional<ParkingSpot> claimed = level.tryClaim(type);
                if (claimed.isPresent()) return claimed;
            }
        }
        return Optional.empty();
    }
}

final class TypeFirstStrategy implements SpotAllocationStrategy {
    @Override
    public Optional<ParkingSpot> allocate(List<Level> levelsInEntranceOrder, List<SpotType> allowedTypesInFitOrder) {
        for (SpotType type : allowedTypesInFitOrder) {
            for (Level level : levelsInEntranceOrder) {
                Optional<ParkingSpot> claimed = level.tryClaim(type);
                if (claimed.isPresent()) return claimed;
            }
        }
        return Optional.empty();
    }
}

final class ParkingLot {
    private final Map<Integer, Level> levelsById;
    private final Map<String, List<Level>> levelsByEntrance; // Multi-entrance pre-sorted order
    private final Map<String, Ticket> activeTickets = new ConcurrentHashMap<>();
    private final Set<String> activePlates = ConcurrentHashMap.newKeySet();

    private final FeeCalculator feeCalculator;
    private final TicketFactory ticketFactory;
    private final SpotAllocationStrategy allocationStrategy;
    private final LongSupplier monoClockNanos;

    public ParkingLot(
            List<Level> levels,
            Map<String, List<Integer>> entranceLevelOrder,
            FeeCalculator feeCalculator,
            TicketFactory ticketFactory,
            SpotAllocationStrategy allocationStrategy,
            LongSupplier monoClockNanos) {
        this.levelsById = levels.stream()
                .collect(Collectors.toUnmodifiableMap(Level::getId, l -> l));

        Map<String, List<Level>> byEntrance = new HashMap<>();
        entranceLevelOrder.forEach((gate, order) ->
                byEntrance.put(gate, order.stream().map(levelsById::get).toList()));
        this.levelsByEntrance = Map.copyOf(byEntrance);

        this.feeCalculator = Objects.requireNonNull(feeCalculator);
        this.ticketFactory = Objects.requireNonNull(ticketFactory);
        this.allocationStrategy = Objects.requireNonNull(allocationStrategy);
        this.monoClockNanos = Objects.requireNonNull(monoClockNanos);
    }

    private List<SpotType> allowedSpotTypes(Vehicle vehicle) {
        if (vehicle.hasAccessibilityPermit()) {
            List<SpotType> withPermit = new ArrayList<>();
            withPermit.add(SpotType.HANDICAPPED);
            withPermit.addAll(vehicle.getType().baseFallbackOrder());
            return withPermit;
        }
        return vehicle.getType().baseFallbackOrder();
    }

    public String parkVehicle(String entranceId, Vehicle vehicle) {
        List<Level> orderedLevels = levelsByEntrance.get(entranceId);
        if (orderedLevels == null) {
            throw new IllegalArgumentException("Unknown entrance: " + entranceId);
        }
        // Guard against duplicate entry from bouncing gate sensors
        if (!activePlates.add(vehicle.getLicensePlate())) {
            throw new IllegalStateException("Vehicle already parked: " + vehicle.getLicensePlate());
        }

        ParkingSpot claimed = null;
        try {
            claimed = allocationStrategy.allocate(orderedLevels, allowedSpotTypes(vehicle))
                    .orElseThrow(() -> new IllegalStateException("No available spot for " + vehicle.getType()));

            Ticket ticket = ticketFactory.issue(
                    vehicle.getLicensePlate(), vehicle.getType(), claimed, monoClockNanos.getAsLong());
            activeTickets.put(ticket.getId(), ticket);
            return ticket.getId();
        } catch (Throwable t) {
            // Rollback: never leak a claimed spot or pin the license plate on failure
            if (claimed != null) {
                levelsById.get(claimed.getLevelId()).release(claimed);
            }
            activePlates.remove(vehicle.getLicensePlate());
            throw t;
        }
    }

    public long unparkVehicle(String ticketId) {
        Ticket ticket = activeTickets.get(ticketId);
        if (ticket == null) {
            throw new IllegalStateException("Invalid or already-used ticket");
        }
        long exitNanos = monoClockNanos.getAsLong();
        if (!ticket.closeIfOpen(exitNanos)) {
            throw new IllegalStateException("Invalid or already-used ticket");
        }

        // Always release physical spot & clean up active state even if fee calculation fails
        try {
            return feeCalculator.calculateFeeCents(ticket.getVehicleType(), ticket.getDurationNanos(exitNanos));
        } finally {
            ParkingSpot spot = ticket.getSpot();
            levelsById.get(spot.getLevelId()).release(spot);
            activeTickets.remove(ticketId);
            activePlates.remove(ticket.getLicensePlate());
        }
    }

    public int availableCount(SpotType type) {
        int total = 0;
        for (Level level : levelsById.values()) total += level.availableCount(type);
        return total;
    }

    public int activeTicketCount() {
        return activeTickets.size();
    }
}
