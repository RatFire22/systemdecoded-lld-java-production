package in.systemdecoded.lld.ratelimiter;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RateLimiterConcurrencyTest {

    @Test
    void tokenBucketEnforcesExactCapacityUnder64ConcurrentThreads() throws InterruptedException {
        AtomicLong clockMillis = new AtomicLong(1_000L);
        RateLimiterService service = new RateLimiterService(clockMillis::get);
        service.registerRoute("checkout", RateLimitRule.tokenBucket(20, 5));

        int threads = 64;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger allowed = new AtomicInteger();
        AtomicInteger rejected = new AtomicInteger();

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                pool.submit(() -> {
                    try {
                        start.await();
                        RateLimitDecision decision = service.allowRequest("checkout", "client-42");
                        if (decision.allowed()) {
                            allowed.incrementAndGet();
                        } else {
                            rejected.incrementAndGet();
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
        }

        assertEquals(20, allowed.get());
        assertEquals(44, rejected.get());

        // Advance clock by 2 seconds -> refills 10 tokens
        clockMillis.addAndGet(2_000L);
        assertTrue(service.allowRequest("checkout", "client-42", 10).allowed());
    }

    @Test
    void slidingWindowCounterEnforcesExactLimitUnderConcurrency() throws InterruptedException {
        AtomicLong clockMillis = new AtomicLong(60_000L);
        RateLimiterService service = new RateLimiterService(clockMillis::get);
        service.registerRoute("login", RateLimitRule.slidingWindowCounter(15, Duration.ofMinutes(1)));

        int threads = 48;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger allowed = new AtomicInteger();

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                pool.submit(() -> {
                    try {
                        start.await();
                        if (service.allowRequest("login", "ip-1").allowed()) {
                            allowed.incrementAndGet();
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
        }

        assertEquals(15, allowed.get());
    }
}
