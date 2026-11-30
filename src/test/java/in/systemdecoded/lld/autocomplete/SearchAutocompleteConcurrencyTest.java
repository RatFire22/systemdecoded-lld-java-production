package in.systemdecoded.lld.autocomplete;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SearchAutocompleteConcurrencyTest {

    @Test
    void concurrentReadsAndWritesMaintainTopKOrderingWithoutExceptions() throws InterruptedException {
        SearchAutocomplete ac = new SearchAutocomplete(3, new FrequencyLexicalRanking());
        ac.recordQuery("system design", 10);
        ac.recordQuery("system decoded", 25);
        ac.recordQuery("sysadmin", 5);
        ac.recordQuery("system architecture", 15);

        List<Suggestion> top3 = ac.suggest("sys");
        assertEquals(3, top3.size());
        assertEquals("system decoded", top3.get(0).term());
        assertEquals("system architecture", top3.get(1).term());
        assertEquals("system design", top3.get(2).term());

        int threads = 64;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                pool.submit(() -> {
                    try {
                        start.await();
                        if (idx % 2 == 0) {
                            ac.recordQuery("system-" + (idx % 5), 1);
                        } else {
                            List<Suggestion> res = ac.suggest("sys");
                            assertFalse(res.isEmpty());
                            assertTrue(res.size() <= 3);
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
    }
}
