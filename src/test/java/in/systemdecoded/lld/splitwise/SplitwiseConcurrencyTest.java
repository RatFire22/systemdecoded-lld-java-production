package in.systemdecoded.lld.splitwise;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SplitwiseConcurrencyTest {

    @Test
    void concurrentExpensesAndIdempotentSettlementsPreserveZeroSumInvariant() throws InterruptedException {
        User alice = new User("u1", "Alice");
        User bob = new User("u2", "Bob");
        User carol = new User("u3", "Carol");
        List<User> members = List.of(alice, bob, carol);
        Group group = new Group("g1", "Trip");
        members.forEach(u -> group.add(new Individual(u)));
        EqualSplitStrategy equalSplit = new EqualSplitStrategy();
        Ledger ledger = new Ledger();

        int threads = 64;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                pool.submit(() -> {
                    try {
                        start.await();
                        User payer = members.get(idx % members.size());
                        Expense expense = new Expense("exp-" + idx, "Dinner", 300L, payer, group, equalSplit);
                        ledger.recordExpense(expense);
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

        Map<User, Long> net = ledger.netBalances();
        long sum = net.values().stream().mapToLong(Long::longValue).sum();
        assertEquals(0L, sum, "Net balances across all users must always sum to zero");

        // Idempotent settlement: 32 concurrent retries with same key must apply exactly once
        List<Settlement> plan = new DebtSimplifier().simplify(net);
        if (!plan.isEmpty()) {
            Settlement first = plan.get(0);
            AtomicInteger applied = new AtomicInteger();
            CountDownLatch sStart = new CountDownLatch(1);
            CountDownLatch sDone = new CountDownLatch(32);
            try (ExecutorService pool = Executors.newFixedThreadPool(32)) {
                for (int i = 0; i < 32; i++) {
                    pool.submit(() -> {
                        try {
                            sStart.await();
                            if (ledger.recordSettlement("settle-key-1", first)) {
                                applied.incrementAndGet();
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        } finally {
                            sDone.countDown();
                        }
                    });
                }
                sStart.countDown();
                assertTrue(sDone.await(10, TimeUnit.SECONDS));
            }
            assertEquals(1, applied.get());
            long postSum = ledger.netBalances().values().stream().mapToLong(Long::longValue).sum();
            assertEquals(0L, postSum);
        }
    }
}
