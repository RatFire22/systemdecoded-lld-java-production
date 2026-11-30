package in.systemdecoded.lld.stockbrokerage;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StockBrokerageConcurrencyTest {

    @Test
    void concurrentBuysAndSellsNeverDeadlockAndConserveCashAndShares() throws InterruptedException {
        Exchange exchange = new Exchange();
        Account buyer = exchange.createAccount("buyer-1", 10_000_000L);
        Account seller = exchange.createAccount("seller-1", 0L);

        seller.getLock().lock();
        try {
            seller.addShares("INFY", 100L);
        } finally {
            seller.getLock().unlock();
        }

        int threads = 64;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                final boolean isBuy = (i % 2 == 0);
                pool.submit(() -> {
                    try {
                        start.await();
                        Order order = isBuy
                                ? Order.limit("INFY", OrderSide.BUY, 1500_00L, 1L, "buyer-1")
                                : Order.limit("INFY", OrderSide.SELL, 1500_00L, 1L, "seller-1");
                        new PlaceOrderCommand(exchange, order).execute();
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

        // Total cash across both accounts and total INFY shares must remain strictly conserved
        assertEquals(10_000_000L, buyer.getCashCents() + seller.getCashCents());
        assertEquals(100L, buyer.getShares("INFY") + seller.getShares("INFY"));
        assertEquals(32L, buyer.getShares("INFY"));
    }
}
