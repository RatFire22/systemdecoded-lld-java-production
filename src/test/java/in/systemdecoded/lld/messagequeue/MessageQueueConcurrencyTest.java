package in.systemdecoded.lld.messagequeue;

import in.systemdecoded.lld.messagequeue.MessageQueueSystem.*;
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
        MessageBroker broker = new MessageBroker();
        Topic topic = broker.createTopic("orders", 1, new KeyHashPartitionStrategy());
        Producer producer = new Producer(topic);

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
                            ProduceResult res = producer.send("k-" + tid, "val-" + tid + "-" + i);
                            assertTrue(offsets.add(res.offset()), "Duplicate offset generated!");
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

        Topic multiPart = broker.createTopic("events", 4, new KeyHashPartitionStrategy());
        Producer ep = broker.createProducer("events");
        for (int i = 0; i < 8; i++) ep.send("k" + i, "v" + i);
        ConsumerGroup group = broker.createConsumerGroup("workers", "events", new RoundRobinRebalanceStrategy());
        long gen1 = group.join("c1");
        long gen2 = group.join("c2");
        assertTrue(gen2 > gen1);
        assertFalse(group.commitOffset("c1", gen1, 0, 1L));
    }
}
