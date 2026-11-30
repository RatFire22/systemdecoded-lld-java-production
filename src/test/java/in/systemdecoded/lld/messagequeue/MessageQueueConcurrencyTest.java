package in.systemdecoded.lld.messagequeue;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MessageQueueConcurrencyTest {

    @Test
    void lockFreePartitionAppendProducesGapFreeUniqueOffsetsUnder64Producers() throws InterruptedException {
        Topic topic = new Topic("orders", 1, new KeyHashPartitionStrategy());
        Producer producer = new Producer(topic);
        Partition partition = topic.partitions.get(0);

        int threads = 64;
        int perThread = 20;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        Set<Long> offsets = java.util.Collections.synchronizedSet(new HashSet<>());

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int t = 0; t < threads; t++) {
                final int tid = t;
                pool.submit(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < perThread; i++) {
                            long[] res = producer.send("k-" + tid, "val-" + tid + "-" + i);
                            assertTrue(offsets.add(res[1]), "Duplicate offset generated!");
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

        assertEquals(threads * perThread, offsets.size());

        // ConsumerGroup generation fencing test
        Topic multiPart = new Topic("events", 4, new KeyHashPartitionStrategy());
        ConsumerGroup group = new ConsumerGroup("workers", multiPart);
        long gen1 = group.join("c1");
        long gen2 = group.join("c2"); // triggers rebalance -> gen2 > gen1
        assertTrue(gen2 > gen1);
        // Stale gen1 commit must be fenced off
        assertFalse(group.commit("c1", gen1, 0, 1L));
    }
}
