package in.systemdecoded.lld.parkinglot;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ParkingLotConcurrencyTest {

    @Test
    void concurrentParkingRespectsExactSpotCapacityUnder64Threads() throws InterruptedException {
        Level level1 = new Level(1, Map.of(
                SpotType.COMPACT, 10,
                SpotType.LARGE, 5,
                SpotType.HANDICAPPED, 2
        ));
        ParkingLot lot = new ParkingLot(
                List.of(level1),
                Map.of("NORTH", List.of(1)),
                new HourlyFeeCalculator(Map.of(
                        VehicleType.MOTORCYCLE, 200L,
                        VehicleType.CAR, 500L,
                        VehicleType.TRUCK, 1000L
                )),
                new TicketFactory(),
                new NearestFirstStrategy(),
                System::nanoTime
        );

        int threads = 64;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger parkedCount = new AtomicInteger();
        List<String> issuedTickets = java.util.Collections.synchronizedList(new ArrayList<>());

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                final String plate = "KA-01-EV-" + (1000 + i);
                pool.submit(() -> {
                    ready.countDown();
                    try {
                        start.await();
                        String ticketId = lot.parkVehicle("NORTH", VehicleFactory.create(plate, VehicleType.CAR, false));
                        issuedTickets.add(ticketId);
                        parkedCount.incrementAndGet();
                    } catch (RuntimeException ignored) {
                        // Expected once 10 COMPACT + 5 LARGE spots are full
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
            }

            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            assertTrue(done.await(10, TimeUnit.SECONDS));
        }

        // Cars can use COMPACT (10) + LARGE (5) = 15 spots; HANDICAPPED (2) reserved
        assertEquals(15, parkedCount.get());
        assertEquals(15, lot.activeTicketCount());
        assertEquals(0, lot.availableCount(SpotType.COMPACT));
        assertEquals(0, lot.availableCount(SpotType.LARGE));
        assertEquals(2, lot.availableCount(SpotType.HANDICAPPED));

        // Unparking all issued tickets restores full capacity
        for (String ticketId : issuedTickets) {
            lot.unparkVehicle(ticketId);
        }
        assertEquals(0, lot.activeTicketCount());
        assertEquals(10, lot.availableCount(SpotType.COMPACT));
        assertEquals(5, lot.availableCount(SpotType.LARGE));
    }

    @Test
    void duplicateLicensePlateRejectedUnderConcurrentEntry() throws InterruptedException {
        Level level1 = new Level(1, Map.of(SpotType.COMPACT, 10, SpotType.LARGE, 0, SpotType.HANDICAPPED, 0));
        ParkingLot lot = new ParkingLot(
                List.of(level1),
                Map.of("NORTH", List.of(1)),
                new HourlyFeeCalculator(Map.of(
                        VehicleType.MOTORCYCLE, 200L,
                        VehicleType.CAR, 500L,
                        VehicleType.TRUCK, 1000L
                )),
                new TicketFactory(),
                new NearestFirstStrategy(),
                System::nanoTime
        );

        int threads = 32;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger successes = new AtomicInteger();

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                pool.submit(() -> {
                    try {
                        start.await();
                        lot.parkVehicle("NORTH", VehicleFactory.create("MH-12-DUP-1", VehicleType.CAR, false));
                        successes.incrementAndGet();
                    } catch (RuntimeException ignored) {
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

        assertEquals(1, successes.get());
        assertEquals(1, lot.activeTicketCount());
        assertEquals(9, lot.availableCount(SpotType.COMPACT));
    }
}
