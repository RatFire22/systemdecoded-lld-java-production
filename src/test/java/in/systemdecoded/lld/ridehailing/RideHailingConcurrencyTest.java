package in.systemdecoded.lld.ridehailing;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RideHailingConcurrencyTest {

    @Test
    void concurrentRideRequestsNeverDoubleAssignADriverAndSupportIdempotentRetries() throws InterruptedException {
        GridDriverIndex index = new GridDriverIndex(0.05);
        Location pickup = new Location(12.9716, 77.5946);
        Location dropoff = new Location(12.9352, 77.6245);

        int driverCount = 10;
        for (int i = 0; i < driverCount; i++) {
            index.addDriver(new Driver("drv-" + i, new Location(12.9716 + i * 0.001, 77.5946)));
        }

        RideMatchingService service = new RideMatchingService(
                index,
                new HaversineRoutingStrategy(30.0),
                new SurgePricingStrategy(new StandardPricingStrategy(5000, 1500, 200), 2.5)
        );

        int riders = 64;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(riders);
        AtomicInteger assignedCount = new AtomicInteger();
        Set<String> assignedDrivers = java.util.Collections.synchronizedSet(new HashSet<>());

        try (ExecutorService pool = Executors.newFixedThreadPool(riders)) {
            for (int i = 0; i < riders; i++) {
                final String riderId = "rider-" + i;
                pool.submit(() -> {
                    try {
                        start.await();
                        Trip trip = service.requestRide("req-" + riderId, riderId, pickup, dropoff, 5.0, new FareContext(10, 5));
                        if (trip.status.get() == TripStatus.DRIVER_ASSIGNED) {
                            assignedCount.incrementAndGet();
                            assertTrue(assignedDrivers.add(trip.assignedDriverId), "Driver assigned twice!");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
            }
            start.countDown();
            assertTrue(done.await(10, TimeUnit.SECONDS));
        }

        assertEquals(driverCount, assignedCount.get());
        assertEquals(driverCount, assignedDrivers.size());

        // Idempotent retry returns the exact same Trip
        Trip first = service.requestRide("idemp-key-1", "r-x", pickup, dropoff, 5.0, new FareContext(1, 1));
        Trip retry = service.requestRide("idemp-key-1", "r-x", pickup, dropoff, 5.0, new FareContext(1, 1));
        assertSame(first, retry);
    }
}
