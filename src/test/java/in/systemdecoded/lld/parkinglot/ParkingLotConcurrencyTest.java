package in.systemdecoded.lld.parkinglot;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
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
        ParkingFloor floor1 = new ParkingFloor(1, Map.of(
                SpotSize.MOTORCYCLE, 2,
                SpotSize.COMPACT, 10,
                SpotSize.LARGE, 5
        ));
        ParkingLot lot = new ParkingLot(
                List.of(floor1),
                Map.of("NORTH", List.of(1)),
                new NearestFirstStrategy(),
                new HourlyPricingStrategy(Map.of(
                        SpotSize.MOTORCYCLE, 200L,
                        SpotSize.COMPACT, 400L,
                        SpotSize.LARGE, 600L
                )),
                Clock.fixed(Instant.parse("2026-12-01T10:00:00Z"), ZoneOffset.UTC)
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
                        Ticket ticket = lot.parkVehicle("NORTH", new Vehicle(plate, VehicleType.CAR));
                        issuedTickets.add(ticket.ticketId());
                        parkedCount.incrementAndGet();
                    } catch (RuntimeException ignored) {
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

        // Cars can use COMPACT (10) + LARGE (5) = 15 spots; MOTORCYCLE (2) untouched
        assertEquals(15, parkedCount.get());
        assertEquals(15, lot.activeTicketCount());
        assertEquals(0, lot.availableSpots(SpotSize.COMPACT));
        assertEquals(0, lot.availableSpots(SpotSize.LARGE));
        assertEquals(2, lot.availableSpots(SpotSize.MOTORCYCLE));

        for (String ticketId : issuedTickets) {
            lot.unparkVehicle(ticketId);
        }
        assertEquals(0, lot.activeTicketCount());
        assertEquals(10, lot.availableSpots(SpotSize.COMPACT));
        assertEquals(5, lot.availableSpots(SpotSize.LARGE));
    }
}
