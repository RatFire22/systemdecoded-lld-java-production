package in.systemdecoded.lld.logger;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LoggerConcurrencyTest {

    @Test
    void asyncLogManagerHandles64ConcurrentProducersAndDuplicateSuppression() throws InterruptedException {
        InMemoryFileAppender sink = new InMemoryFileAppender();
        AsyncAppenderWrapper wrapper =
                new AsyncAppenderWrapper("test-file", sink, LogLevel.DEBUG, 2048, 20_000);
        DuplicateSuppressionProcessor dup = new DuplicateSuppressionProcessor(5_000);

        LogManager mgr = LogManager.forTesting(
                List.of(new ThreadContextProcessor(), dup, new FormatterProcessor()),
                List.of(wrapper)
        );
        Logger logger = mgr.getLogger("concurrency-suite");

        int threads = 64;
        int perThread = 50;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int t = 0; t < threads; t++) {
                final int tid = t;
                pool.submit(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < perThread; i++) {
                            logger.info("event-" + tid + "-" + i);
                        }
                        logger.error("duplicate-burst");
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

        mgr.shutdownAll();
        // 64 * 50 unique INFO logs + 1 non-suppressed ERROR log (63 duplicates suppressed)
        assertEquals(64 * 50 + 1, wrapper.getDelivered());
        assertEquals(63, dup.getSuppressedCount());
        assertEquals(0, wrapper.getDropped());
    }
}
