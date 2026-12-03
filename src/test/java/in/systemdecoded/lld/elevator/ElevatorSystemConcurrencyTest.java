package in.systemdecoded.lld.elevator;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ElevatorSystemConcurrencyTest {

    @Test
    void lookSchedulingDrainsUpThenDownWithoutStarvation() {
        ElevatorCar e1 = new ElevatorCar("E1", 1, 8, 2, 800);
        ElevatorCar e2 = new ElevatorCar("E2", 1, 8, 7, 800);
        List<Integer> visited = new ArrayList<>();
        e1.attach(new CarObserver() {
            @Override public void onFloorChanged(String id, int floor, Direction dir) { visited.add(floor); }
        });

        ElevatorSystem sys = new ElevatorSystem(List.of(e1, e2), new NearestAlignedStrategy(), System::nanoTime);
        sys.requestMaintenance("E2");
        sys.submitHallCall(3, Direction.UP);
        sys.submitHallCall(5, Direction.UP);
        sys.submitHallCall(6, Direction.DOWN);
        sys.pressCabinButton("E1", 1);

        for (int i = 0; i < 30 && (sys.activeHallCallCount() > 0 || e1.snapshot().pendingStopCount() > 0); i++) {
            sys.stepAll();
        }
        assertEquals(0, sys.activeHallCallCount());
        assertEquals(List.of(3, 4, 5, 6, 5, 4, 3, 2, 1), visited);
    }

    @Test
    void concurrentHallCallsAcross64ThreadsNeverDeadlockOrDropStops() throws InterruptedException {
        ElevatorCar e1 = new ElevatorCar("E1", 1, 10, 1, 1000);
        ElevatorCar e2 = new ElevatorCar("E2", 1, 10, 10, 1000);
        ElevatorSystem sys = new ElevatorSystem(List.of(e1, e2), new NearestAlignedStrategy(), System::nanoTime);

        int threads = 64;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                final int floor = (i % 8) + 2;
                final Direction dir = (i % 2 == 0) ? Direction.UP : Direction.DOWN;
                pool.submit(() -> {
                    try {
                        start.await();
                        sys.submitHallCall(floor, dir);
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

        for (int i = 0; i < 60 && sys.activeHallCallCount() > 0; i++) {
            sys.stepAll();
        }
        assertEquals(0, sys.activeHallCallCount());
        assertNotNull(e1.snapshot().state());
        assertNotNull(e2.snapshot().state());
    }
}
