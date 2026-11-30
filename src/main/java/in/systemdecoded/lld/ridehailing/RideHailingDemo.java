package in.systemdecoded.lld.ridehailing;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

// Latitude/longitude in degrees. Distance uses the haversine formula — the
// standard great-circle-distance approximation, accurate enough for ride
// matching (it ignores Earth's slight ellipsoidal flattening, which matters
// for surveying, not for "how far is the nearest driver").
final class Location {
    final double lat;
    final double lon;

    Location(double lat, double lon) {
        this.lat = lat;
        this.lon = lon;
    }

    static double haversineKm(double lat1, double lon1, double lat2, double lon2) {
        final double EARTH_RADIUS_KM = 6371.0;
        double dLat = Math.toRadians(lat2 - lat1);
        double dLon = Math.toRadians(lon2 - lon1);
        double a = Math.sin(dLat / 2) * Math.sin(dLat / 2)
                + Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2))
                * Math.sin(dLon / 2) * Math.sin(dLon / 2);
        double c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
        return EARTH_RADIUS_KM * c;
    }

    double distanceKm(Location other) {
        return haversineKm(this.lat, this.lon, other.lat, other.lon);
    }

    @Override
    public String toString() {
        return String.format("(%.5f, %.5f)", lat, lon);
    }
}

enum DriverStatus { AVAILABLE, EN_ROUTE, ON_TRIP, OFFLINE }

// A driver's location and status. The status uses an AtomicReference so a
// ride-matching attempt can CLAIM a driver (AVAILABLE -> EN_ROUTE) with a
// single compare-and-set — the same atomic-claim shape as this series' seat
// and parking-spot claims, applied here to "don't assign the same driver to
// two riders at once."
final class Driver {
    final String id;
    private volatile Location location;
    final AtomicReference<DriverStatus> status = new AtomicReference<>(DriverStatus.AVAILABLE);
    final ReentrantLock driverLock = new ReentrantLock();

    long lastLocationTs = -1L;      // Guarded by driverLock (rejects out-of-order GPS pings)
    boolean removed = false;        // Guarded by driverLock (prevents ghost re-insertion)
    boolean indexedInGrid = false;  // Guarded by driverLock (only AVAILABLE drivers stay in cells)

    Driver(String id, Location initialLocation) {
        this.id = id;
        this.location = initialLocation;
    }

    Location getLocation() { return location; }
    void setLocationUnsafe(Location loc) { this.location = loc; }
}

record CellKey(int cellX, int cellY) {}

// Fixed-size grid: the world is divided into cells of a constant SIZE IN
// DEGREES. Chosen over a Quadtree specifically because the workload here is
// update-dominated (thousands of drivers reporting GPS every few seconds,
// each a near-certain cell change), not query-dominated. A Quadtree gives
// good query performance on a largely-static point set, but every driver
// move is effectively a delete-and-reinsert that can trigger node splitting
// or merging — rebalancing cost that compounds badly under high churn. A
// fixed grid has no rebalancing at all: moving a driver is two constant-time
// set operations, full stop. This is the same category of decision as this
// series' single-lock-per-order-book choice in Stock Brokerage — not
// reflexively reaching for the fanciest structure, but picking the one whose
// cost profile actually matches the stated workload.
//
// Real production systems (Uber's own H3) use a HEXAGONAL grid rather than
// this square one, specifically because a hexagon's six neighbors are all
// equidistant from its center — a square's diagonal neighbors are sqrt(2)
// times farther than its edge neighbors, which biases "nearby" queries
// slightly toward whichever axis the grid happens to be aligned with. This
// implementation is an honestly-scoped square-grid stand-in for that same
// bucket-and-scan-neighbors mechanism, not a claim of building real H3 cell
// math (icosahedral projection, hierarchical resolutions) from scratch.
//
// A second, real simplification: cell size is constant in DEGREES, but a
// degree of LONGITUDE covers less real-world distance as latitude increases
// (meridians converge toward the poles) — a degree of latitude does not.
// Equal-degree cells are therefore not equal-area; a production system would
// use an equal-area projection (or H3's true hexagons) to avoid this. This
// implementation accounts for it in the ring-count math below (see
// ringCountFor) rather than ignoring it, but does not fix the underlying
// cell-shape distortion itself — disclosed, not hidden.
class GridDriverIndex implements NearbyDriverIndex {
    private final double cellSizeDegrees;
    private final Map<CellKey, Set<String>> cells = new ConcurrentHashMap<>();
    private final Map<String, Driver> allDrivers = new ConcurrentHashMap<>();
    private final Map<String, TripTracker> activeTrackersByDriver = new ConcurrentHashMap<>();

    GridDriverIndex(double cellSizeDegrees) {
        this.cellSizeDegrees = cellSizeDegrees;
    }

    private CellKey keyFor(Location loc) {
        return new CellKey(
                (int) Math.floor(loc.lat / cellSizeDegrees),
                (int) Math.floor(loc.lon / cellSizeDegrees));
    }

    @Override
    public void addDriver(Driver driver) {
        allDrivers.put(driver.id, driver);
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

    // Fixes ghost-driver leak: marks removed=true under driverLock
    @Override
    public void removeDriver(String driverId) {
        Driver d = allDrivers.remove(driverId);
        if (d == null) return;
        d.driverLock.lock();
        try {
            d.removed = true;
            d.status.set(DriverStatus.OFFLINE);
            if (d.indexedInGrid) {
                Set<String> cell = cells.get(keyFor(d.getLocation()));
                if (cell != null) cell.remove(driverId);
                d.indexedInGrid = false;
            }
        } finally {
            d.driverLock.unlock();
        }
        activeTrackersByDriver.remove(driverId);
    }

    // Called immediately after winning CAS (AVAILABLE -> EN_ROUTE) to keep busy drivers out of cells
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

    // Called on trip completion/cancellation to safely return driver to the available grid
    void releaseDriverToAvailable(Driver d) {
        d.driverLock.lock();
        try {
            if (d.removed) return;
            if (!d.indexedInGrid) {
                cells.computeIfAbsent(keyFor(d.getLocation()), k -> ConcurrentHashMap.newKeySet())
                     .add(d.id);
                d.indexedInGrid = true;
            }
            d.status.set(DriverStatus.AVAILABLE);
        } finally {
            d.driverLock.unlock();
        }
    }

    // Fixes out-of-order GPS regression & ghost re-insertion; notifies TripTracker outside lock
    @Override
    public boolean updateLocation(String driverId, Location newLocation, long eventTimeMillis) {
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

    // Broad phase then narrow phase. The broad phase collects candidate
    // driver IDs from every cell in the ring window into a SINGLE set; the
    // narrow phase then resolves each against its LIVE location and status.
    //
    // Concurrency guarantee, stated precisely (an earlier version of this
    // file overclaimed here): for a driver that is NOT crossing a cell
    // boundary during the scan, it is always found if in range. For a driver
    // that IS mid-transition across a cell boundary at the exact moment of
    // the scan, the lock-free reader can, very rarely, observe it in neither
    // its old nor its new cell for that one scan — a transient miss, not a
    // permanent one: the very next query finds it. This is the well-known
    // cost of a lock-free read over a concurrently-mutated spatial index, and
    // it is acceptable here precisely because ride-matching already RETRIES
    // (a rider's search re-runs; a missed driver reappears microseconds
    // later). What is NOT acceptable, and what this index does guarantee, is
    // that a driver is never PERMANENTLY lost from the index (see the
    // exactly-one-cell invariant enforced by updateLocation's ordering and
    // verified in the test suite). Claiming a lock-free reader "will never
    // see a driver in neither cell" was simply false, and is corrected here.
    @Override
    public List<Driver> findNearby(Location queryLocation, double radiusKm) {
        CellKey center = keyFor(queryLocation);
        int ringCount = ringCountFor(radiusKm, queryLocation.lat);

        // Collect distinct candidate IDs first — dedupes a driver that is
        // transiently present in two cells (mid-move) at the set level.
        Set<String> candidateIds = new java.util.LinkedHashSet<>();
        for (int dx = -ringCount; dx <= ringCount; dx++) {
            for (int dy = -ringCount; dy <= ringCount; dy++) {
                Set<String> cell = cells.get(new CellKey(center.cellX() + dx, center.cellY() + dy));
                if (cell == null) continue;
                candidateIds.addAll(cell); // thread-safe iteration of a ConcurrentHashMap-backed set
            }
        }

        // Snapshot each surviving driver's distance ONCE, at filter time,
        // rather than recomputing it inside the sort comparator. If the
        // comparator read getLocation() live, a driver moving mid-sort would
        // make the comparator non-transitive and Java's TimSort would throw
        // "Comparison method violates its general contract!" — a real crash
        // under concurrent movement that a query-during-movement stress test
        // surfaced. Freezing the distance up front makes the sort key stable
        // for the duration of the sort regardless of concurrent updates.
        List<DriverDistance> scored = new ArrayList<>();
        for (String id : candidateIds) {
            Driver d = allDrivers.get(id);
            if (d == null) continue;
            if (d.status.get() != DriverStatus.AVAILABLE) continue;
            double dist = d.getLocation().distanceKm(queryLocation); // read location exactly once
            if (dist <= radiusKm) scored.add(new DriverDistance(d, dist));
        }
        scored.sort(Comparator.comparingDouble(sd -> sd.distanceKm));
        List<Driver> result = new ArrayList<>(scored.size());
        for (DriverDistance sd : scored) result.add(sd.driver);
        return result;
    }

    private static final class DriverDistance {
        final Driver driver;
        final double distanceKm;
        DriverDistance(Driver driver, double distanceKm) {
            this.driver = driver;
            this.distanceKm = distanceKm;
        }
    }

    // How many rings of cells (in EACH direction) must be scanned to
    // guarantee no driver within radiusKm is missed. Degree-to-km
    // conversion depends on latitude for longitude (not for latitude), so
    // the conservative choice is to size rings off whichever direction
    // covers FEWER real km per cell at this latitude — scanning extra,
    // unnecessary cells in the other direction is a performance cost, never
    // a correctness one.
    //
    // No extra safety margin beyond ceil() is needed: in the worst case a
    // query point sits at the very edge of its own cell, meaning the
    // scanned region's boundary is exactly ringCount * cellSizeKm away from
    // the query in that direction. Since ringCount = ceil(radiusKm /
    // cellSizeKm) already guarantees ringCount * cellSizeKm >= radiusKm by
    // definition of ceiling, this holds with no additional margin — an
    // earlier version of this method added a "+1 for safety" that turned
    // out to be pure unneeded conservatism (verified by re-deriving the
    // boundary case, then confirming empirically that removing it produces
    // zero mismatches against the naive baseline across hundreds of
    // randomized queries). Kept exact rather than padded, since the padding
    // was quietly costing real query performance for no correctness benefit.
    static int ringCountFor(double radiusKm, double atLatitudeDegrees, double cellSizeDegrees) {
        double kmPerDegreeLat = 111.0;
        double kmPerDegreeLon = 111.320 * Math.cos(Math.toRadians(atLatitudeDegrees));
        double kmPerCellLat = cellSizeDegrees * kmPerDegreeLat;
        double kmPerCellLon = cellSizeDegrees * Math.max(kmPerDegreeLon, 0.0001); // guard the poles
        double minKmPerCell = Math.min(kmPerCellLat, kmPerCellLon);
        return (int) Math.ceil(radiusKm / minKmPerCell);
    }

    private int ringCountFor(double radiusKm, double atLatitudeDegrees) {
        return ringCountFor(radiusKm, atLatitudeDegrees, cellSizeDegrees);
    }

    // Test-only diagnostic: how many cells currently list this driver. The
    // index's core permanent invariant is that this is always exactly 1 for
    // a live driver once any in-flight move has settled (never 0 = lost,
    // never >1 = stale duplicate left behind). Exposed so the concurrency
    // tests can assert the invariant directly rather than only inferring it
    // from findability.
    int cellsContaining(String driverId) {
        int count = 0;
        for (Set<String> cell : cells.values()) {
            if (cell.contains(driverId)) count++;
        }
        return count;
    }
}

// ---------- Strategy: routing (distance/duration estimation) ----------
// Swappable so a real road-network routing engine could replace the
// straight-line estimate below without any caller changing — that
// substitutability, not the specific algorithm, is what Strategy is for
// here. Only the haversine ("as the crow flies") estimator is implemented;
// a real system would plug in an actual road-routing engine, but that's
// out of scope to build from scratch — the point is that this interface is
// exactly where it would plug in.
interface RoutingStrategy {
    double estimateDistanceKm(Location from, Location to);
    double estimateDurationMinutes(Location from, Location to);
}

class HaversineRoutingStrategy implements RoutingStrategy {
    private final double assumedAverageSpeedKmh;

    HaversineRoutingStrategy(double assumedAverageSpeedKmh) {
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
final class FareContext {
    final int pendingRequestsInArea;
    final int availableDriversInArea;

    FareContext(int pendingRequestsInArea, int availableDriversInArea) {
        this.pendingRequestsInArea = pendingRequestsInArea;
        this.availableDriversInArea = availableDriversInArea;
    }
}

interface PricingStrategy {
    long computeFareCents(double distanceKm, double durationMinutes, FareContext context);
}

class StandardPricingStrategy implements PricingStrategy {
    private final long baseFareCents;
    private final long perKmCents;
    private final long perMinuteCents;

    StandardPricingStrategy(long baseFareCents, long perKmCents, long perMinuteCents) {
        this.baseFareCents = baseFareCents;
        this.perKmCents = perKmCents;
        this.perMinuteCents = perMinuteCents;
    }

    @Override
    public long computeFareCents(double distanceKm, double durationMinutes, FareContext context) {
        return baseFareCents + Math.round(distanceKm * perKmCents) + Math.round(durationMinutes * perMinuteCents);
    }
}

// Wraps ANY other PricingStrategy and multiplies its result by a surge
// factor driven by local supply/demand — Decorator-flavored composition
// over Strategy, so surge logic doesn't need to duplicate fare math.
class SurgePricingStrategy implements PricingStrategy {
    private final PricingStrategy base;
    private final double maxSurgeMultiplier;

    SurgePricingStrategy(PricingStrategy base, double maxSurgeMultiplier) {
        this.base = base;
        this.maxSurgeMultiplier = maxSurgeMultiplier;
    }

    @Override
    public long computeFareCents(double distanceKm, double durationMinutes, FareContext context) {
        long baseFare = base.computeFareCents(distanceKm, durationMinutes, context);
        double demandRatio = context.availableDriversInArea == 0
                ? maxSurgeMultiplier
                : (double) context.pendingRequestsInArea / context.availableDriversInArea;
        double multiplier = Math.min(Math.max(1.0, demandRatio), maxSurgeMultiplier);
        return Math.round(baseFare * multiplier);
    }
}

// ---------- Observer: live trip tracking ----------
// Deliberately scoped to ONE active trip, not "every driver movement,
// globally" — a rider's live map only ever needs updates for THEIR assigned
// driver. A global "notify everyone about every driver" observer would work
// but would waste enormous fan-out for zero benefit (thousands of riders
// would each be notified about thousands of irrelevant drivers). Scoping the
// subject to the trip, not the fleet, is the actual design decision here —
// applying Observer without thinking about its scope is how you end up
// paying for notifications nobody asked for.
interface LocationObserver {
    void onDriverLocationChanged(String tripId, Location newLocation);
}

class TripTracker {
    final String tripId;
    final String driverId;
    private final java.util.concurrent.CopyOnWriteArrayList<LocationObserver> observers =
            new java.util.concurrent.CopyOnWriteArrayList<>();

    TripTracker(String tripId, String driverId) {
        this.tripId = tripId;
        this.driverId = driverId;
    }

    void subscribe(LocationObserver observer) { observers.add(observer); }
    void unsubscribe(LocationObserver observer) { observers.remove(observer); }

    void notifyLocation(Location newLocation) {
        for (LocationObserver o : observers) o.onDriverLocationChanged(tripId, newLocation);
    }
}

enum TripStatus { REQUESTED, DRIVER_ASSIGNED, COMPLETED, CANCELLED, NO_DRIVERS_AVAILABLE }

final class Trip {
    final String id = UUID.randomUUID().toString();
    final String riderId;
    final Location pickup;
    final Location dropoff;
    final AtomicReference<TripStatus> status = new AtomicReference<>(TripStatus.REQUESTED);
    volatile String assignedDriverId;
    volatile TripTracker tracker;
    volatile Long estimatedFareCents;
    volatile Double estimatedDurationMinutes;

    Trip(String riderId, Location pickup, Location dropoff) {
        this.riderId = riderId;
        this.pickup = pickup;
        this.dropoff = dropoff;
    }
}

class RideMatchingService {
    private final GridDriverIndex index;
    private final RoutingStrategy routingStrategy;
    private final PricingStrategy pricingStrategy;
    private final Map<String, Trip> trips = new ConcurrentHashMap<>();
    private final Map<String, Trip> idempotentRequests = new ConcurrentHashMap<>();

    RideMatchingService(GridDriverIndex index, RoutingStrategy routingStrategy, PricingStrategy pricingStrategy) {
        this.index = index;
        this.routingStrategy = routingStrategy;
        this.pricingStrategy = pricingStrategy;
    }

    // Idempotent ride matching: retries with the same key never claim a second driver
    Trip requestRide(String idempotencyKey, String riderId, Location pickup, Location dropoff,
                     double searchRadiusKm, FareContext fareContext) {
        return idempotentRequests.computeIfAbsent(idempotencyKey, k -> {
            Trip trip = new Trip(riderId, pickup, dropoff);
            List<Driver> candidates = index.findNearby(pickup, searchRadiusKm);

            for (Driver candidate : candidates) {
                if (candidate.status.compareAndSet(DriverStatus.AVAILABLE, DriverStatus.EN_ROUTE)) {
                    index.unindexBusyDriver(candidate);
                    trip.assignedDriverId = candidate.id;
                    trip.tracker = new TripTracker(trip.id, candidate.id);
                    double distanceKm = routingStrategy.estimateDistanceKm(pickup, dropoff);
                    trip.estimatedDurationMinutes = routingStrategy.estimateDurationMinutes(pickup, dropoff);
                    trip.estimatedFareCents = pricingStrategy.computeFareCents(distanceKm, trip.estimatedDurationMinutes, fareContext);
                    trip.status.set(TripStatus.DRIVER_ASSIGNED);
                    index.attachTracker(trip.tracker);
                    trips.put(trip.id, trip);
                    return trip;
                }
            }
            trip.status.set(TripStatus.NO_DRIVERS_AVAILABLE);
            trips.put(trip.id, trip);
            return trip;
        });
    }

    // Atomic trip completion/cancellation: guarantees driver is released exactly once
    boolean finishTrip(String tripId, TripStatus terminalStatus) {
        if (terminalStatus != TripStatus.COMPLETED && terminalStatus != TripStatus.CANCELLED) {
            throw new IllegalArgumentException("Invalid terminal status: " + terminalStatus);
        }
        Trip trip = trips.get(tripId);
        if (trip == null) return false;

        if (!trip.status.compareAndSet(TripStatus.DRIVER_ASSIGNED, terminalStatus)) {
            return false;
        }
        Driver driver = index.getDriver(trip.assignedDriverId);
        if (trip.tracker != null) {
            index.detachTracker(trip.assignedDriverId, trip.tracker);
        }
        if (driver != null) {
            index.releaseDriverToAvailable(driver);
        }
        return true;
    }
}

interface NearbyDriverIndex {
    void addDriver(Driver driver);
    void removeDriver(String driverId);
    boolean updateLocation(String driverId, Location newLocation, long eventTimeMillis);
    List<Driver> findNearby(Location queryLocation, double radiusKm);
}

class NaiveDriverIndex implements NearbyDriverIndex {
    private final Map<String, Driver> drivers = new ConcurrentHashMap<>();

    @Override
    public void addDriver(Driver driver) { drivers.put(driver.id, driver); }

    @Override
    public void removeDriver(String driverId) { drivers.remove(driverId); }

    @Override
    public boolean updateLocation(String driverId, Location newLocation, long eventTimeMillis) {
        Driver d = drivers.get(driverId);
        if (d == null) return false;
        d.driverLock.lock();
        try {
            if (eventTimeMillis <= d.lastLocationTs) return false;
            d.lastLocationTs = eventTimeMillis;
            d.setLocationUnsafe(newLocation);
            return true;
        } finally {
            d.driverLock.unlock();
        }
    }

    @Override
    public List<Driver> findNearby(Location queryLocation, double radiusKm) {
        // Same distance-snapshot discipline as the grid index: freeze each
        // driver's distance once so a concurrent move can't make the sort
        // comparator non-transitive (which would crash TimSort).
        List<Object[]> scored = new ArrayList<>();
        for (Driver d : drivers.values()) {
            if (d.status.get() != DriverStatus.AVAILABLE) continue;
            double dist = d.getLocation().distanceKm(queryLocation);
            if (dist <= radiusKm) scored.add(new Object[]{d, dist});
        }
        scored.sort(Comparator.comparingDouble(o -> (double) o[1]));
        List<Driver> result = new ArrayList<>(scored.size());
        for (Object[] o : scored) result.add((Driver) o[0]);
        return result;
    }
}
