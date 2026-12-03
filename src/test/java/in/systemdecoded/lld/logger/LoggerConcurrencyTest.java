package in.systemdecoded.lld.logger;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LoggerConcurrencyTest {

    @Test
    void asyncLogManagerHandles64ConcurrentProducersAndDuplicateSuppression() throws InterruptedException {
        List<String> written = Collections.synchronizedList(new ArrayList<>());
        LogAppender sink = new LogAppender() {
            @Override public String name() { return "mem"; }
            @Override public void writeBatch(List<LogEvent> events) {
                for (LogEvent e : events) written.add(e.rawMessage());
            }
        };
        DuplicateSuppressionProcessor dup = new DuplicateSuppressionProcessor(Duration.ofSeconds(5), 5_000);
        SinkWorker worker = new SinkWorker(
                sink, LogLevel.INFO, 4096, 4096, 64, BackpressurePolicy.BLOCK);
        LoggerConfig cfg = new LoggerConfig(LogLevel.INFO, Map.of(), List.of(worker));

        LogManager mgr = new LogManager(cfg, List.of(dup));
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
                        logger.warn("duplicate-burst");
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

        assertTrue(mgr.shutdown(Duration.ofSeconds(5)));
        assertEquals(64 * 50 + 1, written.size());
        assertEquals(63L, dup.suppressedCount());
    }
}
