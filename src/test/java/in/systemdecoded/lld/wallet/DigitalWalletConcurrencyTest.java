package in.systemdecoded.lld.wallet;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Currency;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DigitalWalletConcurrencyTest {

    @Test
    void bidirectionalTransfersAcross64ThreadsNeverDeadlockAndConserveMoney() throws InterruptedException {
        Currency inr = Currency.getInstance("INR");
        IdempotencyStore idempotencyStore = new IdempotencyStore(
                Duration.ofSeconds(5),
                Duration.ofMinutes(5),
                System::nanoTime
        );
        WalletService service = new WalletService(idempotencyStore);

        int walletCount = 8;
        long initialEach = 100_000L;
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < walletCount; i++) {
            String id = "w-" + i;
            service.createWallet(id, inr, initialEach);
            ids.add(id);
        }

        int threads = 64;
        int opsPerThread = 25;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int t = 0; t < threads; t++) {
                final int threadIdx = t;
                pool.submit(() -> {
                    try {
                        start.await();
                        ThreadLocalRandom rnd = ThreadLocalRandom.current();
                        for (int op = 0; op < opsPerThread; op++) {
                            int a = rnd.nextInt(walletCount);
                            int b = (a + 1 + rnd.nextInt(walletCount - 1)) % walletCount;
                            long amount = 10L + rnd.nextInt(500);
                            service.executeBatchTransfer(
                                    List.of(new TransferLeg(ids.get(a), ids.get(b), amount, inr)),
                                    "tx-" + threadIdx + "-" + op
                            );
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
            }

            start.countDown();
            assertTrue(done.await(15, TimeUnit.SECONDS), "Ordered locking must complete without deadlock");
        }

        assertEquals(walletCount * initialEach, service.totalSystemBalanceCents(inr));
    }

    @Test
    void concurrentDuplicateIdempotencyKeyDebitsSenderOnlyOnce() throws InterruptedException {
        Currency inr = Currency.getInstance("INR");
        IdempotencyStore store = new IdempotencyStore(
                Duration.ofSeconds(5),
                Duration.ofMinutes(5),
                System::nanoTime
        );
        WalletService service = new WalletService(store);
        service.createWallet("alice", inr, 10_000L);
        service.createWallet("bob", inr, 0L);

        int threads = 32;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger successResponses = new AtomicInteger();

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                pool.submit(() -> {
                    try {
                        start.await();
                        TransferResult res = service.executeBatchTransfer(
                                List.of(new TransferLeg("alice", "bob", 2_500L, inr)),
                                "same-payment-key"
                        );
                        if (res.status() == TransferResult.Status.SUCCESS) {
                            successResponses.incrementAndGet();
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

        assertTrue(successResponses.get() >= 1);
        assertEquals(7_500L, service.getWallet("alice").getBalanceCents());
        assertEquals(2_500L, service.getWallet("bob").getBalanceCents());
    }
}
