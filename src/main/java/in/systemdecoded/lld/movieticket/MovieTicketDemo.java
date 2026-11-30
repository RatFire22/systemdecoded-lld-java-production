package in.systemdecoded.lld.movieticket;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

enum SeatCategory {
    REGULAR,
    PREMIUM,
    VIP
}

enum BookingStatus {
    CONFIRMED,
    CANCELLED
}

final class Movie {
    final String id;
    final String title;
    final Duration duration;

    Movie(String id, String title, Duration duration) {
        this.id = Objects.requireNonNull(id);
        this.title = Objects.requireNonNull(title);
        this.duration = Objects.requireNonNull(duration);
    }
}

final class Seat {
    final String id;        // e.g. "A1"
    final String row;
    final int number;
    final SeatCategory category;

    Seat(String id, String row, int number, SeatCategory category) {
        this.id = Objects.requireNonNull(id);
        this.row = Objects.requireNonNull(row);
        this.number = number;
        this.category = Objects.requireNonNull(category);
    }
}

final class Screen {
    final String id;
    final String name;
    final Map<String, Seat> seats;

    Screen(String id, String name, List<Seat> seatList) {
        this.id = Objects.requireNonNull(id);
        this.name = Objects.requireNonNull(name);
        Map<String, Seat> map = new ConcurrentHashMap<>();
        for (Seat s : seatList) {
            map.put(s.id, s);
        }
        this.seats = Collections.unmodifiableMap(map);
    }
}

final class Theater {
    final String id;
    final String name;
    final String city;
    final List<Screen> screens;

    Theater(String id, String name, String city, List<Screen> screens) {
        this.id = Objects.requireNonNull(id);
        this.name = Objects.requireNonNull(name);
        this.city = Objects.requireNonNull(city);
        this.screens = List.copyOf(screens);
    }
}

// Immutable state objects swapped atomically via AtomicReference.compareAndSet
// on each ShowSeat — the same lock-free single-resource discipline used in this
// series' Parking Lot entry, extended here with TTL-based lazy expiration.
sealed interface SeatState permits AvailableState, HeldState, BookedState {}

final class AvailableState implements SeatState {
    static final AvailableState INSTANCE = new AvailableState();
    private AvailableState() {}
}

final class HeldState implements SeatState {
    final String holdId;
    final String userId;
    final long expiresAtMillis;

    HeldState(String holdId, String userId, long expiresAtMillis) {
        this.holdId = holdId;
        this.userId = userId;
        this.expiresAtMillis = expiresAtMillis;
    }

    boolean isExpired(long nowMillis) {
        return nowMillis > expiresAtMillis;
    }
}

final class BookedState implements SeatState {
    final String bookingId;
    final String userId;

    BookedState(String bookingId, String userId) {
        this.bookingId = bookingId;
        this.userId = userId;
    }
}

// Per-show instance of a physical Seat. Separating ShowSeat from Seat ensures
// two concurrent shows on the same Screen never share availability state.
final class ShowSeat {
    final Seat seat;
    final AtomicReference<SeatState> state = new AtomicReference<>(AvailableState.INSTANCE);

    ShowSeat(Seat seat) {
        this.seat = seat;
    }

    // Atomically claim if Available OR currently holding an expired HeldState.
    // A CAS loop handles concurrent expiry reclaims without any global lock or
    // background sweeper thread racing against confirmations.
    boolean tryHold(HeldState nextHold, long nowMillis) {
        while (true) {
            SeatState current = state.get();
            if (current instanceof BookedState) {
                return false;
            }
            if (current instanceof HeldState existing && !existing.isExpired(nowMillis)) {
                return false;
            }
            if (state.compareAndSet(current, nextHold)) {
                return true;
            }
        }
    }

    // Compare-and-set against the exact HeldState object reference: if this hold
    // already expired and another user reclaimed the seat, releaseHold is a no-op
    // and never clobbers the new user's hold.
    boolean releaseHold(HeldState expectedHold) {
        return state.compareAndSet(expectedHold, AvailableState.INSTANCE);
    }

    boolean confirmHold(HeldState expectedHold, BookedState nextBooked, long nowMillis) {
        if (expectedHold.isExpired(nowMillis)) {
            return false;
        }
        return state.compareAndSet(expectedHold, nextBooked);
    }

    boolean releaseBooking(BookedState expectedBooked) {
        return state.compareAndSet(expectedBooked, AvailableState.INSTANCE);
    }

    boolean isAvailableAt(long nowMillis) {
        SeatState current = state.get();
        return current instanceof AvailableState
                || (current instanceof HeldState h && h.isExpired(nowMillis));
    }
}

final class Show {
    final String id;
    final Movie movie;
    final Theater theater;
    final Screen screen;
    final Instant startTime;
    final Map<String, ShowSeat> showSeats;

    Show(String id, Movie movie, Theater theater, Screen screen, Instant startTime) {
        this.id = Objects.requireNonNull(id);
        this.movie = Objects.requireNonNull(movie);
        this.theater = Objects.requireNonNull(theater);
        this.screen = Objects.requireNonNull(screen);
        this.startTime = Objects.requireNonNull(startTime);

        Map<String, ShowSeat> seatsMap = new ConcurrentHashMap<>();
        for (Seat s : screen.seats.values()) {
            seatsMap.put(s.id, new ShowSeat(s));
        }
        this.showSeats = Collections.unmodifiableMap(seatsMap);
    }

    List<Seat> availableSeats(long nowMillis) {
        List<Seat> result = new ArrayList<>();
        for (ShowSeat ss : showSeats.values()) {
            if (ss.isAvailableAt(nowMillis)) {
                result.add(ss.seat);
            }
        }
        result.sort(Comparator.comparing(s -> s.id));
        return result;
    }
}

// Integer cents throughout — never double for money, same discipline as this
// series' Splitwise and Digital Wallet entries.
interface PricingStrategy {
    long priceCents(Show show, Seat seat);
}

final class StandardPricingStrategy implements PricingStrategy {
    private final Map<SeatCategory, Long> basePricesCents;

    StandardPricingStrategy(Map<SeatCategory, Long> basePricesCents) {
        this.basePricesCents = Map.copyOf(basePricesCents);
    }

    @Override
    public long priceCents(Show show, Seat seat) {
        Long price = basePricesCents.get(seat.category);
        if (price == null) {
            throw new IllegalArgumentException("No price configured for category: " + seat.category);
        }
        return price;
    }
}

final class EveningSurgePricingStrategy implements PricingStrategy {
    private final PricingStrategy delegate;
    private final int surgeStartHourUtc;
    private final long surgeMultiplierPct; // e.g., 120 for +20%

    EveningSurgePricingStrategy(PricingStrategy delegate, int surgeStartHourUtc, long surgeMultiplierPct) {
        this.delegate = delegate;
        this.surgeStartHourUtc = surgeStartHourUtc;
        this.surgeMultiplierPct = surgeMultiplierPct;
    }

    @Override
    public long priceCents(Show show, Seat seat) {
        long base = delegate.priceCents(show, seat);
        int hour = show.startTime.atOffset(ZoneOffset.UTC).getHour();
        if (hour >= surgeStartHourUtc) {
            return (base * surgeMultiplierPct) / 100;
        }
        return base;
    }
}

interface PaymentGateway {
    boolean charge(String userId, String referenceId, long amountCents);
    void refund(String userId, String referenceId, long amountCents);
}

final class SeatHold {
    final String holdId;
    final String showId;
    final String userId;
    final List<String> seatIds;
    final long totalCents;
    final long expiresAtMillis;
    final HeldState seatStateToken;

    SeatHold(String holdId, String showId, String userId, List<String> seatIds,
             long totalCents, long expiresAtMillis, HeldState seatStateToken) {
        this.holdId = holdId;
        this.showId = showId;
        this.userId = userId;
        this.seatIds = List.copyOf(seatIds);
        this.totalCents = totalCents;
        this.expiresAtMillis = expiresAtMillis;
        this.seatStateToken = seatStateToken;
    }
}

final class Booking {
    final String bookingId;
    final String showId;
    final String userId;
    final List<String> seatIds;
    final long totalCents;
    final BookedState seatStateToken;
    private final AtomicReference<BookingStatus> status = new AtomicReference<>(BookingStatus.CONFIRMED);

    Booking(String bookingId, String showId, String userId, List<String> seatIds,
            long totalCents, BookedState seatStateToken) {
        this.bookingId = bookingId;
        this.showId = showId;
        this.userId = userId;
        this.seatIds = List.copyOf(seatIds);
        this.totalCents = totalCents;
        this.seatStateToken = seatStateToken;
    }

    BookingStatus getStatus() {
        return status.get();
    }

    boolean markCancelled() {
        return status.compareAndSet(BookingStatus.CONFIRMED, BookingStatus.CANCELLED);
    }
}

// Deliberately NOT a classic GoF Singleton — same reasoning applied throughout
// this series. Each deployment or test harness owns its own BookingService.
final class BookingService {
    private final Map<String, Show> shows = new ConcurrentHashMap<>();
    private final Map<String, SeatHold> activeHolds = new ConcurrentHashMap<>();
    private final Map<String, Booking> bookings = new ConcurrentHashMap<>();
    private final PricingStrategy pricingStrategy;
    private final PaymentGateway paymentGateway;
    private final Clock clock;
    private final Duration holdTtl;

    BookingService(PricingStrategy pricingStrategy, PaymentGateway paymentGateway,
                   Clock clock, Duration holdTtl) {
        this.pricingStrategy = Objects.requireNonNull(pricingStrategy);
        this.paymentGateway = Objects.requireNonNull(paymentGateway);
        this.clock = Objects.requireNonNull(clock);
        this.holdTtl = Objects.requireNonNull(holdTtl);
    }

    void registerShow(Show show) {
        shows.put(show.id, show);
    }

    List<Show> searchShows(String city, String movieTitleQuery) {
        String q = movieTitleQuery.toLowerCase();
        List<Show> matches = new ArrayList<>();
        for (Show show : shows.values()) {
            if (show.theater.city.equalsIgnoreCase(city)
                    && show.movie.title.toLowerCase().contains(q)) {
                matches.add(show);
            }
        }
        matches.sort(Comparator.comparing(s -> s.startTime));
        return matches;
    }

    List<Seat> getAvailableSeats(String showId) {
        return requireShow(showId).availableSeats(clock.millis());
    }

    // All-or-nothing multi-seat hold.
    // Sorting seat IDs deterministically before claiming prevents mutual partial-hold
    // livelock when two users concurrently request [A2, A1] and [A1, A2].
    SeatHold holdSeats(String showId, String userId, List<String> requestedSeatIds) {
        if (requestedSeatIds == null || requestedSeatIds.isEmpty()) {
            throw new IllegalArgumentException("At least one seat must be requested");
        }
        Show show = requireShow(showId);

        Set<String> uniqueSorted = new LinkedHashSet<>(requestedSeatIds);
        List<String> sortedSeatIds = new ArrayList<>(uniqueSorted);
        Collections.sort(sortedSeatIds);

        for (String id : sortedSeatIds) {
            if (!show.showSeats.containsKey(id)) {
                throw new IllegalArgumentException("Unknown seat ID for show: " + id);
            }
        }

        long now = clock.millis();
        long expiresAt = now + holdTtl.toMillis();
        String holdId = "HOLD-" + UUID.randomUUID();
        HeldState token = new HeldState(holdId, userId, expiresAt);

        List<ShowSeat> claimed = new ArrayList<>(sortedSeatIds.size());
        long totalCents = 0;

        for (String seatId : sortedSeatIds) {
            ShowSeat ss = show.showSeats.get(seatId);
            if (!ss.tryHold(token, now)) {
                // Roll back every seat claimed so far in this call.
                for (ShowSeat heldSeat : claimed) {
                    heldSeat.releaseHold(token);
                }
                throw new IllegalStateException("Seat unavailable: " + seatId);
            }
            claimed.add(ss);
            totalCents += pricingStrategy.priceCents(show, ss.seat);
        }

        SeatHold hold = new SeatHold(holdId, showId, userId, sortedSeatIds, totalCents, expiresAt, token);
        activeHolds.put(holdId, hold);
        return hold;
    }

    void releaseHold(String holdId) {
        SeatHold hold = activeHolds.remove(holdId);
        if (hold == null) return;
        Show show = requireShow(hold.showId);
        for (String seatId : hold.seatIds) {
            show.showSeats.get(seatId).releaseHold(hold.seatStateToken);
        }
    }

    int purgeExpiredHolds() {
        long now = clock.millis();
        int removed = 0;
        for (Map.Entry<String, SeatHold> entry : activeHolds.entrySet()) {
            if (entry.getValue().seatStateToken.isExpired(now)) {
                if (activeHolds.remove(entry.getKey(), entry.getValue())) {
                    removed++;
                }
            }
        }
        return removed;
    }

    // Flip HeldState -> BookedState BEFORE charging payment, rolling back on
    // decline. Charging first while holding a soon-to-expire hold would let the
    // hold expire mid-payment call and leave the customer charged with no seats.
    Booking confirmBooking(String holdId) {
        SeatHold hold = activeHolds.remove(holdId);
        if (hold == null) {
            throw new IllegalStateException("Hold not found or already processed: " + holdId);
        }
        Show show = requireShow(hold.showId);
        long now = clock.millis();

        String bookingId = "BKG-" + UUID.randomUUID();
        BookedState bookedToken = new BookedState(bookingId, hold.userId);
        List<ShowSeat> confirmedSeats = new ArrayList<>(hold.seatIds.size());

        for (String seatId : hold.seatIds) {
            ShowSeat ss = show.showSeats.get(seatId);
            if (!ss.confirmHold(hold.seatStateToken, bookedToken, now)) {
                for (ShowSeat s : confirmedSeats) {
                    s.releaseBooking(bookedToken);
                }
                for (String remainingId : hold.seatIds) {
                    show.showSeats.get(remainingId).releaseHold(hold.seatStateToken);
                }
                throw new IllegalStateException("Hold expired or superseded before confirmation: " + holdId);
            }
            confirmedSeats.add(ss);
        }

        boolean paid;
        try {
            paid = paymentGateway.charge(hold.userId, bookingId, hold.totalCents);
        } catch (Throwable t) {
            paid = false;
        }
        if (!paid) {
            for (ShowSeat s : confirmedSeats) {
                s.releaseBooking(bookedToken);
            }
            throw new IllegalStateException("Payment declined or failed for hold: " + holdId);
        }

        Booking booking = new Booking(bookingId, hold.showId, hold.userId, hold.seatIds, hold.totalCents, bookedToken);
        bookings.put(bookingId, booking);
        return booking;
    }

    void cancelBooking(String bookingId) {
        Booking booking = bookings.get(bookingId);
        if (booking == null) {
            throw new IllegalArgumentException("Unknown booking: " + bookingId);
        }
        // Atomic CAS on status prevents concurrent double-cancel from issuing two refunds.
        if (!booking.markCancelled()) {
            throw new IllegalStateException("Booking already cancelled: " + bookingId);
        }
        Show show = requireShow(booking.showId);
        for (String seatId : booking.seatIds) {
            show.showSeats.get(seatId).releaseBooking(booking.seatStateToken);
        }
        paymentGateway.refund(booking.userId, booking.bookingId, booking.totalCents);
    }

    private Show requireShow(String showId) {
        Show show = shows.get(showId);
        if (show == null) {
            throw new IllegalArgumentException("Unknown show: " + showId);
        }
        return show;
    }
}
