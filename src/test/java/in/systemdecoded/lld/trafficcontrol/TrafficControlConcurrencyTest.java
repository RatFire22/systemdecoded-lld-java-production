package in.systemdecoded.lld.trafficcontrol;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TrafficControlConcurrencyTest {

    @Test
    void nsAndEwAreNeverSimultaneouslyGreenUnderConcurrentSensorEvents() throws InterruptedException {
        IntersectionController controller = new IntersectionController();
        EmergencyVehicleSensor emergencySensor = new EmergencyVehicleSensor();
        TrafficDensitySensor densitySensor = new TrafficDensitySensor();
        emergencySensor.attach(controller);
        densitySensor.attach(controller);

        controller.start();
        // Wait until initial phase is published
        for (int i = 0; i < 50 && controller.getCurrentPhase() == null; i++) {
            Thread.sleep(5);
        }
        assertNotNull(controller.getCurrentPhase());

        int threads = 32;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                pool.submit(() -> {
                    try {
                        start.await();
                        for (int k = 0; k < 20; k++) {
                            if ((idx + k) % 2 == 0) {
                                emergencySensor.detect(Direction.NORTH);
                            } else {
                                densitySensor.detectHeavyTraffic(SignalGroup.EW);
                            }
                            Phase phase = controller.getCurrentPhase();
                            if (phase != null) {
                                // Mutual exclusion safety invariant
                                assertFalse(
                                        phase.isGreenFor(SignalGroup.NS) && phase.isGreenFor(SignalGroup.EW),
                                        "NS and EW must never be green simultaneously"
                                );
                            }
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
        } finally {
            controller.shutdown();
        }
    }
}
