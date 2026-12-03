package in.systemdecoded.lld.taskscheduler;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TaskSchedulerConcurrencyTest {

    @Test
    void concurrentSubmissionsExecuteEveryNonCancelledTaskExactlyOnce() throws InterruptedException {
        TaskScheduler scheduler = new TaskScheduler(4);
        int threads = 32;
        int tasksPerThread = 5;
        int totalRun = threads * tasksPerThread;

        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch submitDone = new CountDownLatch(threads);
        CountDownLatch executed = new CountDownLatch(totalRun);
        AtomicInteger executionCount = new AtomicInteger();

        // Schedule a far-future task and cancel it to verify cancellation + preemption
        String cancelledId = scheduler.scheduleOneShot(executionCount::incrementAndGet, Duration.ofSeconds(30)).getTaskId();
        assertTrue(scheduler.cancel(cancelledId));

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int t = 0; t < threads; t++) {
                pool.submit(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < tasksPerThread; i++) {
                            scheduler.scheduleOneShot(() -> {
                                executionCount.incrementAndGet();
                                executed.countDown();
                            }, Duration.ofMillis(5));
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        submitDone.countDown();
                    }
                });
            }
            start.countDown();
            assertTrue(submitDone.await(10, TimeUnit.SECONDS));
            assertTrue(executed.await(10, TimeUnit.SECONDS));
        } finally {
            scheduler.shutdown();
        }

        assertEquals(totalRun, executionCount.get());
    }
}
