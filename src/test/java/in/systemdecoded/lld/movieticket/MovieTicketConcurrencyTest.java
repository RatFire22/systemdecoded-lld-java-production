package in.systemdecoded.lld.movieticket;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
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
        Seat s1 = new Seat("A1", "A", 1, SeatCategory.VIP);
        Seat s2 = new Seat("A2", "A", 2, SeatCategory.REGULAR);
        Screen screen = new Screen("SCR-1", "IMAX", List.of(s1, s2));
        Theater theater = new Theater("TH-1", "PVR", "Bengaluru", List.of(screen));
        Movie movie = new Movie("M-1", "Interstellar", Duration.ofMinutes(169));
        Show show = new Show("SH-1", movie, theater, screen, Instant.parse("2026-12-01T14:00:00Z"));

        AtomicInteger charges = new AtomicInteger();
        BookingService service = new BookingService(
                new StandardPricingStrategy(Map.of(SeatCategory.VIP, 500_00L, SeatCategory.REGULAR, 250_00L)),
                new PaymentGateway() {
                    @Override public boolean charge(String userId, String referenceId, long amountCents) {
                        charges.incrementAndGet();
                        return true;
                    }
                    @Override public void refund(String userId, String referenceId, long amountCents) {}
                },
                Clock.fixed(Instant.parse("2026-12-01T10:00:00Z"), ZoneOffset.UTC),
                Duration.ofMinutes(5)
        );
        service.registerShow(show);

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
                        SeatHold hold = service.holdSeats("SH-1", user, List.of("A1"));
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
        Booking booking = service.confirmBooking(winningHold[0].holdId);
        assertEquals(BookingStatus.CONFIRMED, booking.getStatus());
        assertEquals(1, charges.get());
        assertEquals(1, service.getAvailableSeats("SH-1").size());
    }
}
