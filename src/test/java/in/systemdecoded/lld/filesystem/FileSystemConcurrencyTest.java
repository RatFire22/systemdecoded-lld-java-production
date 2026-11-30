package in.systemdecoded.lld.filesystem;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FileSystemConcurrencyTest {

    @Test
    void concurrentWritesEnforceQuotaAndMvPreservesData() throws InterruptedException {
        long maxBytes = 1_000L;
        InMemoryFileSystem fs = new InMemoryFileSystem(maxBytes);
        fs.mkdir("/app/logs");

        int threads = 64;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger succeeded = new AtomicInteger();
        String payload = "0123456789".repeat(10); // 100 bytes each -> max 10 files fit

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                pool.submit(() -> {
                    try {
                        start.await();
                        fs.writeFile("/app/logs/f-" + idx + ".txt", payload, false);
                        succeeded.incrementAndGet();
                    } catch (FsException ignored) {
                        // ENOSPC expected once 1,000 byte quota is exhausted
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

        assertEquals(10, succeeded.get());
        assertEquals(1_000L, fs.totalUsedBytes());

        fs.mkdir("/archive");
        fs.mv("/app/logs", "/archive/logs");
        assertEquals(1_000L, fs.du("/archive/logs"));
        assertTrue(fs.rm("/archive"));
        assertEquals(0L, fs.totalUsedBytes());
    }
}
