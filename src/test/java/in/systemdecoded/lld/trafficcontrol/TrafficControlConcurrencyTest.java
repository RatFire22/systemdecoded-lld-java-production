package in.systemdecoded.lld.trafficcontrol;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TrafficControlConcurrencyTest {

    @Test
    void nsAndEwAreNeverSimultaneouslyGreenUnderConcurrentSensorEvents() throws InterruptedException {
        SignalGroupId NS = new SignalGroupId("NS");
        SignalGroupId EW = new SignalGroupId("EW");
        SignalGroupId PED_NS = new SignalGroupId("PED_NS");
        SignalGroupId PED_EW = new SignalGroupId("PED_EW");

        ConflictMonitor monitor = new ConflictMonitor(
                Set.of(NS, EW, PED_NS, PED_EW),
                Set.of(PED_NS, PED_EW),
                Map.of(NS, Set.of(EW, PED_EW), EW, Set.of(NS, PED_NS)));

        List<PhaseSpec> phases = List.of(
                new PhaseSpec("NS_PHASE", Set.of(NS), Set.of(PED_NS),
                        Duration.ofMillis(20), Duration.ofMillis(40), Duration.ofMillis(80),
                        Duration.ofMillis(15), Duration.ofMillis(10)),
                new PhaseSpec("EW_PHASE", Set.of(EW), Set.of(PED_EW),
                        Duration.ofMillis(20), Duration.ofMillis(40), Duration.ofMillis(80),
                        Duration.ofMillis(15), Duration.ofMillis(10)));

        AtomicInteger unsafeCount = new AtomicInteger();
        ScheduledExecutorService controlExec = Executors.newSingleThreadScheduledExecutor();
        ControlScheduler scheduler = new ControlScheduler() {
            @Override public long nowNanos() { return System.nanoTime(); }
            @Override public void executeControl(Runnable task) { controlExec.execute(task); }
            @Override public void scheduleControl(long delayNanos, Runnable task) {
                controlExec.schedule(task, Math.max(0L, delayNanos), TimeUnit.NANOSECONDS);
            }
        };

        IntersectionController controller = new IntersectionController(
                phases, monitor,
                aspects -> {
                    if (!monitor.isSafe(aspects)) unsafeCount.incrementAndGet();
                },
                scheduler,
                Runnable::run,
                new AdaptiveTimingStrategy(2, Duration.ofMillis(15)),
                Duration.ofSeconds(5).toNanos());

        controller.start();
        int threads = 16;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                pool.submit(() -> {
                    try {
                        start.await();
                        for (int k = 0; k < 25; k++) {
                            if ((idx + k) % 3 == 0) {
                                controller.requestEmergencyPreemption("EMG-" + idx, "EW_PHASE", 1, Duration.ofMillis(60));
                            } else if ((idx + k) % 3 == 1) {
                                controller.clearEmergency("EMG-" + idx);
                            } else {
                                controller.onVehicleSensorUpdate(NS, 4);
                            }
                            IntersectionSnapshot snap = controller.snapshot();
                            assertFalse(snap.aspects().get(NS) == Aspect.GREEN && snap.aspects().get(EW) == Aspect.GREEN);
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
            controlExec.shutdownNow();
            controlExec.awaitTermination(2, TimeUnit.SECONDS);
        }
        assertEquals(0, unsafeCount.get());
    }
}
