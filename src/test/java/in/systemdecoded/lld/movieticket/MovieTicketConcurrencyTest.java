package in.systemdecoded.lld.movieticket;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Currency;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MovieTicketConcurrencyTest {

    @Test
    void exactlyOneUserWinsSameSeatHoldUnder64ConcurrentRequests() throws InterruptedException {
        Currency inr = Currency.getInstance("INR");
        Seat s1 = new Seat("A1", "A", 1, SeatCategory.VIP);
        Seat s2 = new Seat("A2", "A", 2, SeatCategory.REGULAR);
        Screen screen = new Screen("SCR-1", "IMAX", List.of(s1, s2));
        Theater theater = new Theater("TH-1", "PVR", "Bengaluru", List.of(screen));
        Movie movie = new Movie("M-1", "Interstellar", Duration.ofMinutes(169));
        Show show = new Show("SH-1", movie, theater, screen, Instant.parse("2026-12-01T14:00:00Z"));

        Clock wallClock = Clock.fixed(Instant.parse("2026-12-01T10:00:00Z"), ZoneOffset.UTC);
        MonotonicClock monoClock = () -> 1_000_000_000L;
        CatalogService catalog = new CatalogService();
        SeatInventoryManager inventory = new SeatInventoryManager(monoClock);
        catalog.registerShow(show);
        inventory.registerShow(show);

        AtomicInteger charges = new AtomicInteger();
        BookingOrchestrator orchestrator = new BookingOrchestrator(
                catalog,
                inventory,
                new TieredPricingStrategy(Map.of(
                        SeatCategory.VIP, new Money(500_00L, inr),
                        SeatCategory.REGULAR, new Money(250_00L, inr))),
                new PaymentGateway() {
                    @Override public PaymentResult charge(String userId, String idempotencyKey, Money amount) {
                        charges.incrementAndGet();
                        return new PaymentResult.Succeeded("PG-" + idempotencyKey);
                    }
                    @Override public PaymentResult queryTransactionStatus(String idempotencyKey) {
                        return new PaymentResult.Declined("not found");
                    }
                    @Override public PaymentResult refund(String refundKey, Money amount) {
                        return new PaymentResult.Succeeded("REF-" + refundKey);
                    }
                },
                new ReconciliationQueue(),
                new RefundOutbox(),
                wallClock,
                monoClock,
                Duration.ofMinutes(5),
                Duration.ofSeconds(30),
                Duration.ofHours(1),
                6
        );

        int threads = 64;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger holdWins = new AtomicInteger();
        SeatHold[] winningHold = new SeatHold[1];

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                final String user = "user-" + i;
                pool.submit(() -> {
                    try {
                        start.await();
                        SeatHold hold = orchestrator.holdSeats(user, "SH-1", List.of("A1"));
                        winningHold[0] = hold;
                        holdWins.incrementAndGet();
                    } catch (RuntimeException ignored) {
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

        assertEquals(1, holdWins.get());
        Booking booking = orchestrator.confirmBooking(winningHold[0].userId(), winningHold[0].holdId(), "idem-1");
        assertEquals(BookingStatus.CONFIRMED, booking.status());
        assertEquals(1, charges.get());
        assertEquals(1, inventory.availableSeats("SH-1").size());
    }
}
