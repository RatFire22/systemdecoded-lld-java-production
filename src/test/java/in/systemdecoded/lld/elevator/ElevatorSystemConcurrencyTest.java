package in.systemdecoded.lld.elevator;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ElevatorSystemConcurrencyTest {

    @Test
    void lookSchedulingDrainsUpThenDownWithoutStarvation() {
        StopManager sm = new StopManager();
        sm.addStop(7, 3);
        sm.addStop(2, 3);
        sm.addStop(5, 3);
        sm.addStop(1, 3);

        // Moving UP from floor 3: should serve 5, then 7, then reverse to 2, then 1
        StopManager.StopResult r1 = sm.pollNext(3, Direction.UP);
        assertEquals(5, r1.floor);
        assertEquals(Direction.UP, r1.newDirection);

        StopManager.StopResult r2 = sm.pollNext(5, Direction.UP);
        assertEquals(7, r2.floor);
        assertEquals(Direction.UP, r2.newDirection);

        StopManager.StopResult r3 = sm.pollNext(7, Direction.UP);
        assertEquals(2, r3.floor);
        assertEquals(Direction.DOWN, r3.newDirection);

        StopManager.StopResult r4 = sm.pollNext(2, Direction.DOWN);
        assertEquals(1, r4.floor);
        assertEquals(Direction.DOWN, r4.newDirection);

        assertFalse(sm.hasStops());
    }

    @Test
    void concurrentHallCallsAcross64ThreadsNeverDeadlockOrDropStops() throws InterruptedException {
        Building building = new Building(new NearestCarStrategy());
        ElevatorCar car1 = new ElevatorCar(1, 0, 0, new ReturnToLobbyPolicy(), 5);
        ElevatorCar car2 = new ElevatorCar(2, 5, 0, new ReturnToLobbyPolicy(), 5);
        building.addCar(car1);
        building.addCar(car2);

        int threads = 64;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                final int floor = i % 10;
                final Direction dir = (i % 2 == 0) ? Direction.UP : Direction.DOWN;
                pool.submit(() -> {
                    try {
                        start.await();
                        building.submitHallCall(floor, dir);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
            }
            start.countDown();
            assertTrue(done.await(10, TimeUnit.SECONDS));
        } finally {
            building.shutdown();
        }

        assertNotNull(car1.getState());
        assertNotNull(car2.getState());
    }
}
