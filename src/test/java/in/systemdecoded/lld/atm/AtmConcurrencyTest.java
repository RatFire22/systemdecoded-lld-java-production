package in.systemdecoded.lld.atm;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AtmConcurrencyTest {

    @Test
    void twoPhaseWithdrawalCommitsExactFundsAndConcurrentHoldsNeverOverdraw() throws InterruptedException {
        InMemoryBankService bank = new InMemoryBankService();
        bank.registerCard("CARD-1", "1234", "ACC-1", 10_000L, 50_000L);

        CashDispenser dispenser = new CashDispenser(
                Map.of(NoteType.FIVE_HUNDRED, 10, NoteType.HUNDRED, 10),
                breakdown -> new DispenseOutcome.Success(breakdown)
        );
        ATM atm = new ATM(dispenser, bank, new CardReader() {
            @Override public void ejectCard(String cardId) {}
            @Override public void retainCard(String cardId) {}
        }, new InMemorySettlementOutbox());

        atm.insertCard("CARD-1");
        atm.enterPin("1234");
        atm.requestWithdrawal(1_200L);
        assertEquals(8_800L, bank.getBalances("ACC-1").ledgerBalance());
        assertEquals(8, dispenser.getStockOf(NoteType.FIVE_HUNDRED));
        assertEquals(8, dispenser.getStockOf(NoteType.HUNDRED));

        // Stress test InMemoryBankService.holdFunds across 64 threads on ACC-2 with 5,000 balance
        bank.registerCard("CARD-2", "9999", "ACC-2", 5_000L, 50_000L);
        int threads = 64;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger holdsSucceeded = new AtomicInteger();

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                final String txId = "tx-" + i;
                pool.submit(() -> {
                    try {
                        start.await();
                        bank.holdFunds(txId, "ACC-2", 1_000L);
                        holdsSucceeded.incrementAndGet();
                    } catch (IllegalStateException ignored) {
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

        assertEquals(5, holdsSucceeded.get());
        assertEquals(0L, bank.getBalances("ACC-2").availableBalance());
    }
}
