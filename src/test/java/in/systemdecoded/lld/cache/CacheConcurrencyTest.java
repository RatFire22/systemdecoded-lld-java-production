package in.systemdecoded.lld.cache;

import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CacheConcurrencyTest {

    @Test
    void lruAndLfuEvictionPoliciesAndStripedCacheConcurrencyWorkCorrectly() throws InterruptedException {
        LruEvictionPolicy<String, Integer> lru = new LruEvictionPolicy<>(2);
        lru.put("a", 1);
        lru.put("b", 2);
        assertEquals(Optional.of(1), lru.get("a")); // "a" becomes MRU, "b" is LRU
        lru.put("c", 3); // evicts "b"
        assertTrue(lru.get("b").isEmpty());
        assertEquals(Optional.of(1), lru.get("a"));

        LfuEvictionPolicy<String, Integer> lfu = new LfuEvictionPolicy<>(2);
        lfu.put("x", 10);
        lfu.put("y", 20);
        lfu.get("x"); // freq(x)=2, freq(y)=1
        lfu.put("z", 30); // evicts "y"
        assertTrue(lfu.get("y").isEmpty());
        assertEquals(Optional.of(10), lfu.get("x"));

        StripedCache<Integer, String> striped = new StripedCache<>(16, 8, EvictionPolicyType.LRU);
        int threads = 64;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int t = 0; t < threads; t++) {
                final int base = t * 50;
                pool.submit(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < 100; i++) {
                            int k = base + (i % 30);
                            striped.put(k, "v-" + k);
                            striped.get(k);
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

        assertTrue(striped.totalSize() <= 16 * 8);
    }
}
