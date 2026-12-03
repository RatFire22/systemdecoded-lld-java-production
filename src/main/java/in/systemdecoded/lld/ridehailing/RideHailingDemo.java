package in.systemdecoded.lld.ridehailing;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

enum VehicleType { MINI, SEDAN, SUV, AUTO }

enum DriverStatus { AVAILABLE, EN_ROUTE, ON_TRIP, OFFLINE }

enum TripStatus {
    REQUESTED,
    DRIVER_ASSIGNED,
    IN_PROGRESS,
    COMPLETED,
    CANCELLED,
    NO_DRIVERS_AVAILABLE
}

// Latitude/longitude in degrees. Clamps Haversine's `a` to [0, 1] so
// floating-point rounding near antipodal points never yields NaN.
record Location(double lat, double lon) {
    Location {
        if (!Double.isFinite(lat) || lat < -90.0 || lat > 90.0) {
            throw new IllegalArgumentException("Latitude out of bounds [-90, 90]: " + lat);
        }
        if (!Double.isFinite(lon) || lon < -180.0 || lon > 180.0) {
            throw new IllegalArgumentException("Longitude out of bounds [-180, 180]: " + lon);
        }
    }

    static double haversineKm(double lat1, double lon1, double lat2, double lon2) {
        final double EARTH_RADIUS_KM = 6371.0;
        double dLat = Math.toRadians(lat2 - lat1);
        double dLon = Math.toRadians(lon2 - lon1);
        double sinLat = Math.sin(dLat / 2.0);
        double sinLon = Math.sin(dLon / 2.0);
        double a = sinLat * sinLat
                + Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2))
                * sinLon * sinLon;
        double clampedA = Math.min(1.0, Math.max(0.0, a));
        double c = 2.0 * Math.atan2(Math.sqrt(clampedA), Math.sqrt(1.0 - clampedA));
        return EARTH_RADIUS_KM * c;
    }

    double distanceKm(Location other) {
        Objects.requireNonNull(other, "Target location must not be null");
        return haversineKm(this.lat, this.lon, other.lat, other.lon);
    }

    @Override
    public String toString() {
        return String.format("(%.5f, %.5f)", lat, lon);
    }
}

record CellKey(int cellX, int cellY) {}

record FareContext(int pendingRequestsInArea, int availableDriversInArea) {
    FareContext {
        if (pendingRequestsInArea < 0 || availableDriversInArea < 0) {
            throw new IllegalArgumentException("FareContext counts must be non-negative");
        }
    }
}

// AtomicReference<DriverStatus> enables lock-free CAS claiming during dispatch;
// driverLock serializes same-driver GPS moves, indexing, and offline transitions.
final class Driver {
    final String id;
    final VehicleType vehicleType;
    final double rating;
    private volatile Location location;
    final AtomicReference<DriverStatus> status = new AtomicReference<>(DriverStatus.AVAILABLE);
    final ReentrantLock driverLock = new ReentrantLock();

    long lastLocationTs = -1L;      // Guarded by driverLock
    boolean removed = false;        // Guarded by driverLock
    boolean pendingOffline = false; // Guarded by driverLock (defers offline until trip ends)
    boolean indexedInGrid = false;  // Guarded by driverLock

    Driver(String id, Location initialLocation) {
        this(id, initialLocation, VehicleType.SEDAN, 5.0);
    }

    Driver(String id, Location initialLocation, VehicleType vehicleType, double rating) {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("Driver id must not be blank");
        }
        Objects.requireNonNull(initialLocation, "Initial location must not be null");
        Objects.requireNonNull(vehicleType, "VehicleType must not be null");
        if (!Double.isFinite(rating) || rating < 1.0 || rating > 5.0) {
            throw new IllegalArgumentException("Rating must be in [1.0, 5.0]: " + rating);
        }
        this.id = id;
        this.location = initialLocation;
        this.vehicleType = vehicleType;
        this.rating = rating;
    }

    Location getLocation() { return location; }
    void setLocationUnsafe(Location loc) { this.location = loc; }
    DriverStatus getStatus() { return status.get(); }
}

interface NearbyDriverIndex {
    void addDriver(Driver driver);
    boolean removeDriver(String driverId);
    boolean updateLocation(String driverId, Location newLocation, long eventTimeMillis);
    List<Driver> findNearby(Location queryLocation, double radiusKm);
}

class GridDriverIndex implements NearbyDriverIndex {
    private static final double MAX_SEARCH_RADIUS_KM = 500.0;
    private final double cellSizeDegrees;
    private final Map<CellKey, Set<String>> cells = new ConcurrentHashMap<>();
    private final Map<String, Driver> allDrivers = new ConcurrentHashMap<>();
    private final Map<String, TripTracker> activeTrackersByDriver = new ConcurrentHashMap<>();

    GridDriverIndex(double cellSizeDegrees) {
        if (!Double.isFinite(cellSizeDegrees) || cellSizeDegrees <= 0.0) {
            throw new IllegalArgumentException("cellSizeDegrees must be positive and finite");
        }
        this.cellSizeDegrees = cellSizeDegrees;
    }

    private CellKey keyFor(Location loc) {
        return new CellKey(
                (int) Math.floor(loc.lat() / cellSizeDegrees),
                (int) Math.floor(loc.lon() / cellSizeDegrees));
    }

    @Override
    public void addDriver(Driver driver) {
        Objects.requireNonNull(driver, "Driver must not be null");
        if (allDrivers.putIfAbsent(driver.id, driver) != null) {
            throw new IllegalStateException("Duplicate driver id: " + driver.id);
        }
        driver.driverLock.lock();
        try {
            if (!driver.removed && driver.status.get() == DriverStatus.AVAILABLE) {
                cells.computeIfAbsent(keyFor(driver.getLocation()), k -> ConcurrentHashMap.newKeySet())
                     .add(driver.id);
                driver.indexedInGrid = true;
            }
        } finally {
            driver.driverLock.unlock();
        }
    }

    @Override
    public boolean removeDriver(String driverId) {
        if (driverId == null || driverId.isBlank()) {
            throw new IllegalArgumentException("driverId must not be blank");
        }
        Driver d = allDrivers.get(driverId);
        if (d == null) return false;

        d.driverLock.lock();
        try {
            if (d.removed) return false;
            DriverStatus current = d.status.get();
            if (current == DriverStatus.EN_ROUTE || current == DriverStatus.ON_TRIP) {
                // Defer offline transition until active trip completes so TripTracker stays live
                d.pendingOffline = true;
                return true;
            }
            d.removed = true;
            d.status.set(DriverStatus.OFFLINE);
            if (d.indexedInGrid) {
                Set<String> cell = cells.get(keyFor(d.getLocation()));
                if (cell != null) cell.remove(driverId);
                d.indexedInGrid = false;
            }
            allDrivers.remove(driverId, d);
        } finally {
            d.driverLock.unlock();
        }
        activeTrackersByDriver.remove(driverId);
        return true;
    }

    void unindexBusyDriver(Driver d) {
        d.driverLock.lock();
        try {
            if (d.indexedInGrid) {
                Set<String> cell = cells.get(keyFor(d.getLocation()));
                if (cell != null) cell.remove(d.id);
                d.indexedInGrid = false;
            }
        } finally {
            d.driverLock.unlock();
        }
    }

    void markOnTrip(Driver d) {
        d.driverLock.lock();
        try {
            if (!d.status.compareAndSet(DriverStatus.EN_ROUTE, DriverStatus.ON_TRIP)) {
                throw new IllegalStateException(
                        "Driver " + d.id + " must be EN_ROUTE to start trip, was: " + d.status.get());
            }
        } finally {
            d.driverLock.unlock();
        }
    }

    void releaseDriverToAvailable(Driver d) {
        boolean finalizeOffline = false;
        d.driverLock.lock();
        try {
            if (d.removed || d.pendingOffline) {
                d.removed = true;
                d.pendingOffline = false;
                d.status.set(DriverStatus.OFFLINE);
                if (d.indexedInGrid) {
                    Set<String> cell = cells.get(keyFor(d.getLocation()));
                    if (cell != null) cell.remove(d.id);
                    d.indexedInGrid = false;
                }
                allDrivers.remove(d.id, d);
                finalizeOffline = true;
            } else {
                if (!d.indexedInGrid) {
                    cells.computeIfAbsent(keyFor(d.getLocation()), k -> ConcurrentHashMap.newKeySet())
                         .add(d.id);
                    d.indexedInGrid = true;
                }
                d.status.set(DriverStatus.AVAILABLE);
            }
        } finally {
            d.driverLock.unlock();
        }
        if (finalizeOffline) {
            activeTrackersByDriver.remove(d.id);
        }
    }

    @Override
    public boolean updateLocation(String driverId, Location newLocation, long eventTimeMillis) {
        if (driverId == null || driverId.isBlank()) {
            throw new IllegalArgumentException("driverId must not be blank");
        }
        Objects.requireNonNull(newLocation, "newLocation must not be null");

        Driver d = allDrivers.get(driverId);
        if (d == null) return false;

        d.driverLock.lock();
        try {
            if (d.removed || eventTimeMillis <= d.lastLocationTs) {
                return false;
            }
            CellKey oldKey = keyFor(d.getLocation());
            CellKey newKey = keyFor(newLocation);
            d.lastLocationTs = eventTimeMillis;

            if (!d.indexedInGrid || oldKey.equals(newKey)) {
                d.setLocationUnsafe(newLocation);
            } else {
                // Add to newKey before removing from oldKey to avoid permanent loss
                cells.computeIfAbsent(newKey, k -> ConcurrentHashMap.newKeySet()).add(driverId);
                d.setLocationUnsafe(newLocation);
                Set<String> oldCell = cells.get(oldKey);
                if (oldCell != null) oldCell.remove(driverId);
            }
        } finally {
            d.driverLock.unlock();
        }

        // O(1) notification outside driverLock so slow observers never stall GPS ingestion
        TripTracker tracker = activeTrackersByDriver.get(driverId);
        if (tracker != null) {
            tracker.notifyLocation(newLocation);
        }
        return true;
    }

    void attachTracker(TripTracker tracker) { activeTrackersByDriver.put(tracker.driverId, tracker); }
    void detachTracker(String driverId, TripTracker tracker) { activeTrackersByDriver.remove(driverId, tracker); }
    Driver getDriver(String driverId) { return allDrivers.get(driverId); }

    @Override
    public List<Driver> findNearby(Location queryLocation, double radiusKm) {
        Objects.requireNonNull(queryLocation, "queryLocation must not be null");
        if (!Double.isFinite(radiusKm) || radiusKm < 0.0 || radiusKm > MAX_SEARCH_RADIUS_KM) {
            throw new IllegalArgumentException("radiusKm must be in [0, " + MAX_SEARCH_RADIUS_KM + "]: " + radiusKm);
        }

        CellKey center = keyFor(queryLocation);
        int ringCount = ringCountFor(radiusKm, queryLocation.lat(), cellSizeDegrees);

        Set<String> candidateIds = new LinkedHashSet<>();
        for (int dx = -ringCount; dx <= ringCount; dx++) {
            for (int dy = -ringCount; dy <= ringCount; dy++) {
                Set<String> cell = cells.get(new CellKey(center.cellX() + dx, center.cellY() + dy));
                if (cell == null) continue;
                candidateIds.addAll(cell);
            }
        }

        // Snapshot each distance once so concurrent GPS updates cannot break TimSort transitivity
        List<DriverDistance> scored = new ArrayList<>();
        for (String id : candidateIds) {
            Driver d = allDrivers.get(id);
            if (d == null) continue;
            if (d.status.get() != DriverStatus.AVAILABLE) continue;
            double dist = d.getLocation().distanceKm(queryLocation);
            if (dist <= radiusKm) scored.add(new DriverDistance(d, dist));
        }
        scored.sort(Comparator.comparingDouble(DriverDistance::distanceKm));
        List<Driver> result = new ArrayList<>(scored.size());
        for (DriverDistance sd : scored) result.add(sd.driver());
        return result;
    }

    private record DriverDistance(Driver driver, double distanceKm) {}

    static int ringCountFor(double radiusKm, double atLatitudeDegrees, double cellSizeDegrees) {
        double kmPerDegreeLat = 111.0;
        double kmPerDegreeLon = 111.320 * Math.cos(Math.toRadians(atLatitudeDegrees));
        double kmPerCellLat = cellSizeDegrees * kmPerDegreeLat;
        double kmPerCellLon = cellSizeDegrees * Math.max(kmPerDegreeLon, 0.01);
        double minKmPerCell = Math.min(kmPerCellLat, kmPerCellLon);
        return (int) Math.ceil(radiusKm / minKmPerCell);
    }

    int cellsContaining(String driverId) {
        int count = 0;
        for (Set<String> cell : cells.values()) {
            if (cell.contains(driverId)) count++;
        }
        return count;
    }
}

// ---------- Strategy: matching ----------
interface MatchingStrategy {
    List<Driver> rankCandidates(List<Driver> candidates, Location pickup);
}

class NearestDriverMatchingStrategy implements MatchingStrategy {
    @Override
    public List<Driver> rankCandidates(List<Driver> candidates, Location pickup) {
        record Scored(Driver driver, double dist) {}
        List<Scored> scored = new ArrayList<>(candidates.size());
        for (Driver d : candidates) {
            scored.add(new Scored(d, d.getLocation().distanceKm(pickup)));
        }
        scored.sort(Comparator.comparingDouble(Scored::dist));
        List<Driver> ranked = new ArrayList<>(scored.size());
        for (Scored s : scored) ranked.add(s.driver());
        return ranked;
    }
}

class RatingWeightedMatchingStrategy implements MatchingStrategy {
    private final double ratingBonusKmPerStar;

    RatingWeightedMatchingStrategy(double ratingBonusKmPerStar) {
        if (!Double.isFinite(ratingBonusKmPerStar) || ratingBonusKmPerStar < 0.0) {
            throw new IllegalArgumentException("ratingBonusKmPerStar must be non-negative");
        }
        this.ratingBonusKmPerStar = ratingBonusKmPerStar;
    }

    @Override
    public List<Driver> rankCandidates(List<Driver> candidates, Location pickup) {
        record Scored(Driver driver, double effectiveScore) {}
        List<Scored> scored = new ArrayList<>(candidates.size());
        for (Driver d : candidates) {
            double dist = d.getLocation().distanceKm(pickup);
            double score = dist - ratingBonusKmPerStar * (d.rating - 3.0);
            scored.add(new Scored(d, score));
        }
        scored.sort(Comparator.comparingDouble(Scored::effectiveScore));
        List<Driver> ranked = new ArrayList<>(scored.size());
        for (Scored s : scored) ranked.add(s.driver());
        return ranked;
    }
}

// ---------- Strategy: routing ----------
interface RoutingStrategy {
    double estimateDistanceKm(Location from, Location to);
    double estimateDurationMinutes(Location from, Location to);
}

class HaversineRoutingStrategy implements RoutingStrategy {
    private final double assumedAverageSpeedKmh;

    HaversineRoutingStrategy(double assumedAverageSpeedKmh) {
        if (!Double.isFinite(assumedAverageSpeedKmh) || assumedAverageSpeedKmh <= 0.0) {
            throw new IllegalArgumentException("assumedAverageSpeedKmh must be positive and finite");
        }
        this.assumedAverageSpeedKmh = assumedAverageSpeedKmh;
    }

    @Override
    public double estimateDistanceKm(Location from, Location to) {
        return from.distanceKm(to);
    }

    @Override
    public double estimateDurationMinutes(Location from, Location to) {
        return (estimateDistanceKm(from, to) / assumedAverageSpeedKmh) * 60.0;
    }
}

// ---------- Strategy: pricing ----------
interface PricingStrategy {
    long computeFareCents(double distanceKm, double durationMinutes, FareContext context);
}

class StandardPricingStrategy implements PricingStrategy {
    private final long baseFareCents;
    private final long perKmCents;
    private final long perMinuteCents;
    private final long minimumFareCents;

    StandardPricingStrategy(long baseFareCents, long perKmCents, long perMinuteCents) {
        this(baseFareCents, perKmCents, perMinuteCents, baseFareCents);
    }

    StandardPricingStrategy(long baseFareCents, long perKmCents, long perMinuteCents, long minimumFareCents) {
        if (baseFareCents < 0 || perKmCents < 0 || perMinuteCents < 0 || minimumFareCents < 0) {
            throw new IllegalArgumentException("Pricing rates and minimum fare must be non-negative");
        }
        this.baseFareCents = baseFareCents;
        this.perKmCents = perKmCents;
        this.perMinuteCents = perMinuteCents;
        this.minimumFareCents = minimumFareCents;
    }

    @Override
    public long computeFareCents(double distanceKm, double durationMinutes, FareContext context) {
        if (!Double.isFinite(distanceKm) || distanceKm < 0.0
                || !Double.isFinite(durationMinutes) || durationMinutes < 0.0) {
            throw new IllegalArgumentException("Distance and duration must be non-negative and finite");
        }
        Objects.requireNonNull(context, "FareContext must not be null");
        long distCharge = Math.round(distanceKm * perKmCents);
        long timeCharge = Math.round(durationMinutes * perMinuteCents);
        long raw = Math.addExact(baseFareCents, Math.addExact(distCharge, timeCharge));
        return Math.max(minimumFareCents, raw);
    }
}

class SurgePricingStrategy implements PricingStrategy {
    private final PricingStrategy base;
    private final double maxSurgeMultiplier;

    SurgePricingStrategy(PricingStrategy base, double maxSurgeMultiplier) {
        this.base = Objects.requireNonNull(base, "Base PricingStrategy must not be null");
        if (!Double.isFinite(maxSurgeMultiplier) || maxSurgeMultiplier < 1.0) {
            throw new IllegalArgumentException("maxSurgeMultiplier must be >= 1.0");
        }
        this.maxSurgeMultiplier = maxSurgeMultiplier;
    }

    @Override
    public long computeFareCents(double distanceKm, double durationMinutes, FareContext context) {
        Objects.requireNonNull(context, "FareContext must not be null");
        long baseFare = base.computeFareCents(distanceKm, durationMinutes, context);
        double demandRatio = context.availableDriversInArea() == 0
                ? maxSurgeMultiplier
                : (double) context.pendingRequestsInArea() / context.availableDriversInArea();
        double multiplier = Math.min(Math.max(1.0, demandRatio), maxSurgeMultiplier);
        return Math.round(baseFare * multiplier);
    }
}

// ---------- Observer: scoped TripTracker ----------
interface LocationObserver {
    void onDriverLocationChanged(String tripId, Location newLocation);
}

class TripTracker {
    final String tripId;
    final String driverId;
    private final CopyOnWriteArrayList<LocationObserver> observers = new CopyOnWriteArrayList<>();

    TripTracker(String tripId, String driverId) {
        this.tripId = tripId;
        this.driverId = driverId;
    }

    void subscribe(LocationObserver observer) {
        Objects.requireNonNull(observer, "observer must not be null");
        observers.add(observer);
    }

    void unsubscribe(LocationObserver observer) { observers.remove(observer); }

    void notifyLocation(Location newLocation) {
        for (LocationObserver o : observers) o.onDriverLocationChanged(tripId, newLocation);
    }
}

// ---------- State Pattern: Trip Lifecycle ----------
interface TripState {
    TripStatus status();

    default void assignDriver(Trip trip, Driver driver, TripTracker tracker,
                              long estimatedFareCents, double estimatedDurationMinutes) {
        throw new IllegalStateException("Cannot assign driver when trip is in state " + status());
    }

    default void declineDriver(Trip trip, String driverId) {
        throw new IllegalStateException("Cannot decline driver when trip is in state " + status());
    }

    default void start(Trip trip) {
        throw new IllegalStateException("Cannot start trip when in state " + status());
    }

    default void complete(Trip trip, long finalFareCents) {
        throw new IllegalStateException("Cannot complete trip when in state " + status());
    }

    default void cancel(Trip trip) {
        throw new IllegalStateException("Cannot cancel trip when in state " + status());
    }

    default void markNoDriversAvailable(Trip trip) {
        throw new IllegalStateException("Cannot mark NO_DRIVERS_AVAILABLE when in state " + status());
    }
}

final class RequestedState implements TripState {
    static final RequestedState INSTANCE = new RequestedState();
    private RequestedState() {}

    @Override public TripStatus status() { return TripStatus.REQUESTED; }

    @Override
    public void assignDriver(Trip trip, Driver driver, TripTracker tracker,
                             long estimatedFareCents, double estimatedDurationMinutes) {
        trip.setAssignedDetailsLocked(driver.id, tracker, estimatedFareCents, estimatedDurationMinutes);
        trip.transitionToLocked(DriverAssignedState.INSTANCE);
    }

    @Override
    public void cancel(Trip trip) {
        trip.transitionToLocked(CancelledState.INSTANCE);
    }

    @Override
    public void markNoDriversAvailable(Trip trip) {
        trip.transitionToLocked(NoDriversAvailableState.INSTANCE);
    }
}

final class DriverAssignedState implements TripState {
    static final DriverAssignedState INSTANCE = new DriverAssignedState();
    private DriverAssignedState() {}

    @Override public TripStatus status() { return TripStatus.DRIVER_ASSIGNED; }

    @Override
    public void declineDriver(Trip trip, String driverId) {
        if (!driverId.equals(trip.assignedDriverId)) {
            throw new IllegalArgumentException("Driver " + driverId + " is not assigned to trip " + trip.id);
        }
        trip.recordDeclineAndClearDriverLocked(driverId);
        trip.transitionToLocked(RequestedState.INSTANCE);
    }

    @Override
    public void start(Trip trip) {
        trip.transitionToLocked(InProgressState.INSTANCE);
    }

    @Override
    public void cancel(Trip trip) {
        trip.transitionToLocked(CancelledState.INSTANCE);
    }
}

final class InProgressState implements TripState {
    static final InProgressState INSTANCE = new InProgressState();
    private InProgressState() {}

    @Override public TripStatus status() { return TripStatus.IN_PROGRESS; }

    @Override
    public void complete(Trip trip, long finalFareCents) {
        trip.setActualFareLocked(finalFareCents);
        trip.transitionToLocked(CompletedState.INSTANCE);
    }

    @Override
    public void cancel(Trip trip) {
        throw new IllegalStateException("Cannot cancel trip once IN_PROGRESS");
    }
}

final class CompletedState implements TripState {
    static final CompletedState INSTANCE = new CompletedState();
    private CompletedState() {}
    @Override public TripStatus status() { return TripStatus.COMPLETED; }
}

final class CancelledState implements TripState {
    static final CancelledState INSTANCE = new CancelledState();
    private CancelledState() {}
    @Override public TripStatus status() { return TripStatus.CANCELLED; }
}

final class NoDriversAvailableState implements TripState {
    static final NoDriversAvailableState INSTANCE = new NoDriversAvailableState();
    private NoDriversAvailableState() {}
    @Override public TripStatus status() { return TripStatus.NO_DRIVERS_AVAILABLE; }
}

final class Trip {
    final String id = UUID.randomUUID().toString();
    final String riderId;
    final VehicleType vehicleType;
    final Location pickup;
    final Location dropoff;
    final ReentrantLock tripLock = new ReentrantLock();
    final AtomicReference<TripStatus> status = new AtomicReference<>(TripStatus.REQUESTED);

    private TripState state = RequestedState.INSTANCE;      // Guarded by tripLock
    final Set<String> declinedDriverIds = new HashSet<>(); // Guarded by tripLock
    volatile String assignedDriverId;
    volatile TripTracker tracker;
    volatile Long estimatedFareCents;
    volatile Long actualFareCents;
    volatile Double estimatedDurationMinutes;

    Trip(String riderId, VehicleType vehicleType, Location pickup, Location dropoff) {
        this.riderId = riderId;
        this.vehicleType = vehicleType;
        this.pickup = pickup;
        this.dropoff = dropoff;
    }

    TripStatus getStatus() { return status.get(); }

    void transitionToLocked(TripState next) {
        assert tripLock.isHeldByCurrentThread();
        this.state = next;
        this.status.set(next.status());
    }

    void setAssignedDetailsLocked(String driverId, TripTracker tracker,
                                  long estimatedFareCents, double estimatedDurationMinutes) {
        assert tripLock.isHeldByCurrentThread();
        this.assignedDriverId = driverId;
        this.tracker = tracker;
        this.estimatedFareCents = estimatedFareCents;
        this.estimatedDurationMinutes = estimatedDurationMinutes;
    }

    void recordDeclineAndClearDriverLocked(String driverId) {
        assert tripLock.isHeldByCurrentThread();
        this.declinedDriverIds.add(driverId);
        this.assignedDriverId = null;
        this.tracker = null;
    }

    void setActualFareLocked(long finalFareCents) {
        assert tripLock.isHeldByCurrentThread();
        this.actualFareCents = finalFareCents;
    }

    void assignDriver(Driver driver, TripTracker tracker, long estimatedFareCents, double estimatedDurationMinutes) {
        state.assignDriver(this, driver, tracker, estimatedFareCents, estimatedDurationMinutes);
    }

    void declineDriver(String driverId) { state.declineDriver(this, driverId); }
    void start() { state.start(this); }
    void complete(long finalFareCents) { state.complete(this, finalFareCents); }
    void cancel() { state.cancel(this); }
    void markNoDriversAvailable() { state.markNoDriversAvailable(this); }
}

class RideMatchingService {
    private static final class IdempotencyEntry {
        final String fingerprint;
        volatile Trip trip;
        IdempotencyEntry(String fingerprint) { this.fingerprint = fingerprint; }
    }

    private final GridDriverIndex index;
    private final MatchingStrategy matchingStrategy;
    private final RoutingStrategy routingStrategy;
    private final PricingStrategy pricingStrategy;
    private final Map<String, Trip> trips = new ConcurrentHashMap<>();
    private final Map<String, IdempotencyEntry> idempotentRequests = new ConcurrentHashMap<>();
    private final Map<String, String> activeTripByRider = new ConcurrentHashMap<>();

    RideMatchingService(GridDriverIndex index, RoutingStrategy routingStrategy, PricingStrategy pricingStrategy) {
        this(index, new NearestDriverMatchingStrategy(), routingStrategy, pricingStrategy);
    }

    RideMatchingService(GridDriverIndex index, MatchingStrategy matchingStrategy,
                        RoutingStrategy routingStrategy, PricingStrategy pricingStrategy) {
        this.index = Objects.requireNonNull(index, "index must not be null");
        this.matchingStrategy = Objects.requireNonNull(matchingStrategy, "matchingStrategy must not be null");
        this.routingStrategy = Objects.requireNonNull(routingStrategy, "routingStrategy must not be null");
        this.pricingStrategy = Objects.requireNonNull(pricingStrategy, "pricingStrategy must not be null");
    }

    Trip requestRide(String idempotencyKey, String riderId, Location pickup, Location dropoff,
                     double searchRadiusKm, FareContext fareContext) {
        return requestRide(idempotencyKey, riderId, pickup, dropoff, VehicleType.SEDAN, searchRadiusKm, fareContext);
    }

    Trip requestRide(String idempotencyKey, String riderId, Location pickup, Location dropoff,
                     VehicleType vehicleType, double searchRadiusKm, FareContext fareContext) {
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            throw new IllegalArgumentException("idempotencyKey must not be blank");
        }
        if (riderId == null || riderId.isBlank()) {
            throw new IllegalArgumentException("riderId must not be blank");
        }
        Objects.requireNonNull(pickup, "pickup must not be null");
        Objects.requireNonNull(dropoff, "dropoff must not be null");
        Objects.requireNonNull(vehicleType, "vehicleType must not be null");
        Objects.requireNonNull(fareContext, "fareContext must not be null");
        if (!Double.isFinite(searchRadiusKm) || searchRadiusKm <= 0.0) {
            throw new IllegalArgumentException("searchRadiusKm must be positive and finite");
        }

        String fp = fingerprint(riderId, pickup, dropoff, vehicleType, searchRadiusKm);
        IdempotencyEntry entry = idempotentRequests.computeIfAbsent(idempotencyKey, k -> new IdempotencyEntry(fp));
        synchronized (entry) {
            if (!entry.fingerprint.equals(fp)) {
                throw new IllegalArgumentException(
                        "Idempotency key '" + idempotencyKey + "' reused with different parameters");
            }
            if (entry.trip != null) {
                return entry.trip;
            }

            Trip trip = new Trip(riderId, vehicleType, pickup, dropoff);
            if (activeTripByRider.putIfAbsent(riderId, trip.id) != null) {
                idempotentRequests.remove(idempotencyKey, entry);
                throw new IllegalStateException("Rider " + riderId + " already has an active trip");
            }

            try {
                boolean matched = tryDispatchCandidateLocked(trip, searchRadiusKm, fareContext);
                if (!matched) {
                    trip.tripLock.lock();
                    try {
                        trip.markNoDriversAvailable();
                    } finally {
                        trip.tripLock.unlock();
                    }
                    activeTripByRider.remove(riderId, trip.id);
                }
                trips.put(trip.id, trip);
                entry.trip = trip;
                return trip;
            } catch (RuntimeException ex) {
                activeTripByRider.remove(riderId, trip.id);
                idempotentRequests.remove(idempotencyKey, entry);
                throw ex;
            }
        }
    }

    private boolean tryDispatchCandidateLocked(Trip trip, double searchRadiusKm, FareContext fareContext) {
        List<Driver> nearby = index.findNearby(trip.pickup, searchRadiusKm);
        List<Driver> filtered = new ArrayList<>();
        for (Driver d : nearby) {
            if (d.vehicleType == trip.vehicleType && !trip.declinedDriverIds.contains(d.id)) {
                filtered.add(d);
            }
        }
        List<Driver> ranked = matchingStrategy.rankCandidates(filtered, trip.pickup);

        for (Driver candidate : ranked) {
            if (candidate.status.compareAndSet(DriverStatus.AVAILABLE, DriverStatus.EN_ROUTE)) {
                index.unindexBusyDriver(candidate);
                double distanceKm = routingStrategy.estimateDistanceKm(trip.pickup, trip.dropoff);
                double durationMinutes = routingStrategy.estimateDurationMinutes(trip.pickup, trip.dropoff);
                long fareCents = pricingStrategy.computeFareCents(distanceKm, durationMinutes, fareContext);
                TripTracker tracker = new TripTracker(trip.id, candidate.id);

                trip.tripLock.lock();
                try {
                    trip.assignDriver(candidate, tracker, fareCents, durationMinutes);
                } finally {
                    trip.tripLock.unlock();
                }
                index.attachTracker(tracker);
                return true;
            }
        }
        return false;
    }

    boolean declineAndRedispatch(String tripId, String driverId, double searchRadiusKm, FareContext fareContext) {
        if (driverId == null || driverId.isBlank()) {
            throw new IllegalArgumentException("driverId must not be blank");
        }
        if (!Double.isFinite(searchRadiusKm) || searchRadiusKm <= 0.0) {
            throw new IllegalArgumentException("searchRadiusKm must be positive and finite");
        }
        Objects.requireNonNull(fareContext, "fareContext must not be null");
        Trip trip = requireTrip(tripId);

        trip.tripLock.lock();
        try {
            TripTracker oldTracker = trip.tracker;
            trip.declineDriver(driverId);
            if (oldTracker != null) {
                index.detachTracker(driverId, oldTracker);
            }
            Driver decliningDriver = index.getDriver(driverId);
            if (decliningDriver != null) {
                index.releaseDriverToAvailable(decliningDriver);
            }

            boolean matched = tryDispatchCandidateLocked(trip, searchRadiusKm, fareContext);
            if (!matched) {
                trip.markNoDriversAvailable();
                activeTripByRider.remove(trip.riderId, trip.id);
            }
            return matched;
        } finally {
            trip.tripLock.unlock();
        }
    }

    void startTrip(String tripId) {
        Trip trip = requireTrip(tripId);
        trip.tripLock.lock();
        try {
            trip.start();
            Driver driver = index.getDriver(trip.assignedDriverId);
            if (driver != null) {
                index.markOnTrip(driver);
            }
        } finally {
            trip.tripLock.unlock();
        }
    }

    void completeTrip(String tripId) {
        Trip trip = requireTrip(tripId);
        trip.tripLock.lock();
        try {
            long finalFare = trip.estimatedFareCents != null ? trip.estimatedFareCents : 0L;
            completeLocked(trip, finalFare);
        } finally {
            trip.tripLock.unlock();
        }
    }

    void completeTrip(String tripId, double actualDistanceKm, double actualDurationMinutes, FareContext fareContext) {
        Objects.requireNonNull(fareContext, "fareContext must not be null");
        Trip trip = requireTrip(tripId);
        trip.tripLock.lock();
        try {
            long finalFare = pricingStrategy.computeFareCents(actualDistanceKm, actualDurationMinutes, fareContext);
            completeLocked(trip, finalFare);
        } finally {
            trip.tripLock.unlock();
        }
    }

    private void completeLocked(Trip trip, long finalFareCents) {
        assert trip.tripLock.isHeldByCurrentThread();
        trip.complete(finalFareCents);
        detachAndReleaseLocked(trip);
        activeTripByRider.remove(trip.riderId, trip.id);
    }

    void cancelTrip(String tripId) {
        Trip trip = requireTrip(tripId);
        trip.tripLock.lock();
        try {
            trip.cancel();
            detachAndReleaseLocked(trip);
            activeTripByRider.remove(trip.riderId, trip.id);
        } finally {
            trip.tripLock.unlock();
        }
    }

    private void detachAndReleaseLocked(Trip trip) {
        if (trip.assignedDriverId != null) {
            if (trip.tracker != null) {
                index.detachTracker(trip.assignedDriverId, trip.tracker);
            }
            Driver driver = index.getDriver(trip.assignedDriverId);
            if (driver != null) {
                index.releaseDriverToAvailable(driver);
            }
        }
    }

    private Trip requireTrip(String tripId) {
        if (tripId == null || tripId.isBlank()) {
            throw new IllegalArgumentException("tripId must not be blank");
        }
        Trip trip = trips.get(tripId);
        if (trip == null) {
            throw new IllegalArgumentException("Unknown tripId: " + tripId);
        }
        return trip;
    }

    private static String fingerprint(String riderId, Location pickup, Location dropoff,
                                      VehicleType vehicleType, double searchRadiusKm) {
        return riderId.length() + ":" + riderId + "|"
                + Double.doubleToLongBits(pickup.lat()) + "," + Double.doubleToLongBits(pickup.lon()) + "|"
                + Double.doubleToLongBits(dropoff.lat()) + "," + Double.doubleToLongBits(dropoff.lon()) + "|"
                + vehicleType.name() + "|" + Double.doubleToLongBits(searchRadiusKm);
    }
}

class NaiveDriverIndex implements NearbyDriverIndex {
    private final Map<String, Driver> drivers = new ConcurrentHashMap<>();

    @Override
    public void addDriver(Driver driver) {
        Objects.requireNonNull(driver, "Driver must not be null");
        if (drivers.putIfAbsent(driver.id, driver) != null) {
            throw new IllegalStateException("Duplicate driver id: " + driver.id);
        }
    }

    @Override
    public boolean removeDriver(String driverId) {
        Driver d = drivers.remove(driverId);
        if (d == null) return false;
        d.driverLock.lock();
        try {
            d.removed = true;
            d.status.set(DriverStatus.OFFLINE);
        } finally {
            d.driverLock.unlock();
        }
        return true;
    }

    @Override
    public boolean updateLocation(String driverId, Location newLocation, long eventTimeMillis) {
        Objects.requireNonNull(newLocation, "newLocation must not be null");
        Driver d = drivers.get(driverId);
        if (d == null) return false;
        d.driverLock.lock();
        try {
            if (d.removed || eventTimeMillis <= d.lastLocationTs) return false;
            d.lastLocationTs = eventTimeMillis;
            d.setLocationUnsafe(newLocation);
            return true;
        } finally {
            d.driverLock.unlock();
        }
    }

    @Override
    public List<Driver> findNearby(Location queryLocation, double radiusKm) {
        Objects.requireNonNull(queryLocation, "queryLocation must not be null");
        record Scored(Driver driver, double dist) {}
        List<Scored> scored = new ArrayList<>();
        for (Driver d : drivers.values()) {
            if (d.status.get() != DriverStatus.AVAILABLE) continue;
            double dist = d.getLocation().distanceKm(queryLocation);
            if (dist <= radiusKm) scored.add(new Scored(d, dist));
        }
        scored.sort(Comparator.comparingDouble(Scored::dist));
        List<Driver> result = new ArrayList<>(scored.size());
        for (Scored s : scored) result.add(s.driver());
        return result;
    }
}
