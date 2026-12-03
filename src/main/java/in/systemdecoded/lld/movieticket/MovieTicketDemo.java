package in.systemdecoded.lld.movieticket;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

final class Validation {
    private Validation() {}

    static String requireNonBlank(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
        return value;
    }
}

enum SeatCategory {
    REGULAR,
    PREMIUM,
    VIP
}

enum HoldStatus {
    ACTIVE,
    CONFIRMING,
    CONFIRMED,
    RELEASED,
    EXPIRED
}

enum BookingStatus {
    PAYMENT_PENDING,
    CONFIRMED,
    PAYMENT_FAILED,
    CANCELLED_REFUND_PENDING,
    CANCELLED_REFUNDED
}

record Money(long minorUnits, Currency currency) {
    Money {
        if (minorUnits < 0) {
            throw new IllegalArgumentException("Money minorUnits must not be negative");
        }
        Objects.requireNonNull(currency, "currency");
    }

    Money add(Money other) {
        Objects.requireNonNull(other, "other");
        if (!currency.equals(other.currency)) {
            throw new IllegalArgumentException("Currency mismatch: " + currency + " vs " + other.currency);
        }
        return new Money(Math.addExact(minorUnits, other.minorUnits), currency);
    }

    Money scalePercent(long percent) {
        if (percent < 0) {
            throw new IllegalArgumentException("Percent must not be negative");
        }
        return new Money(Math.multiplyExact(minorUnits, percent) / 100L, currency);
    }
}

record Movie(String id, String title, Duration duration) {
    Movie {
        Validation.requireNonBlank(id, "movieId");
        Validation.requireNonBlank(title, "movieTitle");
        Objects.requireNonNull(duration, "duration");
        if (duration.isZero() || duration.isNegative()) {
            throw new IllegalArgumentException("Movie duration must be positive");
        }
    }
}

record Seat(String id, String row, int number, SeatCategory category) {
    Seat {
        Validation.requireNonBlank(id, "seatId");
        Validation.requireNonBlank(row, "row");
        if (number <= 0) {
            throw new IllegalArgumentException("Seat number must be positive");
        }
        Objects.requireNonNull(category, "category");
    }
}

final class Screen {
    private final String id;
    private final String name;
    private final Map<String, Seat> seats;

    Screen(String id, String name, List<Seat> seatList) {
        this.id = Validation.requireNonBlank(id, "screenId");
        this.name = Validation.requireNonBlank(name, "screenName");
        if (seatList == null || seatList.isEmpty()) {
            throw new IllegalArgumentException("Screen must contain at least one seat");
        }
        Map<String, Seat> map = new LinkedHashMap<>();
        for (Seat s : seatList) {
            Objects.requireNonNull(s, "seat");
            if (map.putIfAbsent(s.id(), s) != null) {
                throw new IllegalArgumentException("Duplicate seat id in screen: " + s.id());
            }
        }
        this.seats = Collections.unmodifiableMap(map);
    }

    String id() { return id; }
    String name() { return name; }
    Map<String, Seat> seats() { return seats; }
}

final class Theater {
    private final String id;
    private final String name;
    private final String city;
    private final Map<String, Screen> screens;

    Theater(String id, String name, String city, List<Screen> screenList) {
        this.id = Validation.requireNonBlank(id, "theaterId");
        this.name = Validation.requireNonBlank(name, "theaterName");
        this.city = Validation.requireNonBlank(city, "city");
        if (screenList == null || screenList.isEmpty()) {
            throw new IllegalArgumentException("Theater must contain at least one screen");
        }
        Map<String, Screen> map = new LinkedHashMap<>();
        for (Screen sc : screenList) {
            Objects.requireNonNull(sc, "screen");
            if (map.putIfAbsent(sc.id(), sc) != null) {
                throw new IllegalArgumentException("Duplicate screen id in theater: " + sc.id());
            }
        }
        this.screens = Collections.unmodifiableMap(map);
    }

    String id() { return id; }
    String name() { return name; }
    String city() { return city; }
    List<Screen> screens() { return List.copyOf(screens.values()); }
    boolean containsScreen(Screen screen) { return screens.get(screen.id()) == screen; }
}

final class Show {
    private final String id;
    private final Movie movie;
    private final Theater theater;
    private final Screen screen;
    private final Instant startTime;

    Show(String id, Movie movie, Theater theater, Screen screen, Instant startTime) {
        this.id = Validation.requireNonBlank(id, "showId");
        this.movie = Objects.requireNonNull(movie, "movie");
        this.theater = Objects.requireNonNull(theater, "theater");
        this.screen = Objects.requireNonNull(screen, "screen");
        this.startTime = Objects.requireNonNull(startTime, "startTime");
        if (!theater.containsScreen(screen)) {
            throw new IllegalArgumentException(
                    "Screen " + screen.id() + " does not belong to theater " + theater.id());
        }
    }

    String id() { return id; }
    Movie movie() { return movie; }
    Theater theater() { return theater; }
    Screen screen() { return screen; }
    Instant startTime() { return startTime; }
}

@FunctionalInterface
interface MonotonicClock {
    long nowNanos();

    static MonotonicClock system() {
        return System::nanoTime;
    }

    static boolean isExpired(long nowNanos, long deadlineNanos) {
        return (nowNanos - deadlineNanos) >= 0L;
    }
}

sealed interface SeatState permits SeatState.Available, SeatState.Held, SeatState.Confirming, SeatState.Booked {
    record Available() implements SeatState {
        static final Available INSTANCE = new Available();
    }

    record Held(String holdId, String userId, long expiresAtNanos) implements SeatState {
        boolean isExpired(long nowNanos) {
            return MonotonicClock.isExpired(nowNanos, expiresAtNanos);
        }
    }

    record Confirming(String bookingId, String userId, String idempotencyKey, long leaseUntilNanos)
            implements SeatState {
        boolean isLeaseExpired(long nowNanos) {
            return MonotonicClock.isExpired(nowNanos, leaseUntilNanos);
        }
    }

    record Booked(String bookingId, String userId) implements SeatState {}
}

final class ShowSeat {
    private final Seat seat;
    private SeatState state = SeatState.Available.INSTANCE;

    ShowSeat(Seat seat) {
        this.seat = Objects.requireNonNull(seat, "seat");
    }

    Seat seat() { return seat; }
    SeatState state() { return state; }

    void transitionTo(SeatState next) {
        this.state = Objects.requireNonNull(next, "nextState");
    }

    boolean isAvailableAt(long nowNanos) {
        return state instanceof SeatState.Available
                || (state instanceof SeatState.Held h && h.isExpired(nowNanos));
    }
}

interface PricingStrategy {
    Money priceFor(Show show, Seat seat);
}

final class TieredPricingStrategy implements PricingStrategy {
    private final Map<SeatCategory, Money> basePrices;

    TieredPricingStrategy(Map<SeatCategory, Money> basePrices) {
        if (basePrices == null || basePrices.isEmpty()) {
            throw new IllegalArgumentException("basePrices must not be empty");
        }
        Map<SeatCategory, Money> copy = new EnumMap<>(SeatCategory.class);
        for (Map.Entry<SeatCategory, Money> e : basePrices.entrySet()) {
            copy.put(Objects.requireNonNull(e.getKey()), Objects.requireNonNull(e.getValue()));
        }
        this.basePrices = Collections.unmodifiableMap(copy);
    }

    @Override
    public Money priceFor(Show show, Seat seat) {
        Objects.requireNonNull(show, "show");
        Objects.requireNonNull(seat, "seat");
        Money price = basePrices.get(seat.category());
        if (price == null) {
            throw new IllegalArgumentException("No price configured for category: " + seat.category());
        }
        return price;
    }
}

final class EveningSurgePricingStrategy implements PricingStrategy {
    private final PricingStrategy delegate;
    private final int surgeStartHourUtc;
    private final long surgeMultiplierPct;

    EveningSurgePricingStrategy(PricingStrategy delegate, int surgeStartHourUtc, long surgeMultiplierPct) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        if (surgeStartHourUtc < 0 || surgeStartHourUtc > 23) {
            throw new IllegalArgumentException("surgeStartHourUtc must be in [0, 23]");
        }
        if (surgeMultiplierPct < 100) {
            throw new IllegalArgumentException("surgeMultiplierPct must be >= 100");
        }
        this.surgeStartHourUtc = surgeStartHourUtc;
        this.surgeMultiplierPct = surgeMultiplierPct;
    }

    @Override
    public Money priceFor(Show show, Seat seat) {
        Money base = delegate.priceFor(show, seat);
        int hour = show.startTime().atOffset(ZoneOffset.UTC).getHour();
        if (hour >= surgeStartHourUtc) {
            return base.scalePercent(surgeMultiplierPct);
        }
        return base;
    }
}

sealed interface PaymentResult permits PaymentResult.Succeeded, PaymentResult.Declined, PaymentResult.Indeterminate {
    record Succeeded(String providerTxId) implements PaymentResult {}
    record Declined(String reason) implements PaymentResult {}
    record Indeterminate(String reason) implements PaymentResult {}
}

interface PaymentGateway {
    PaymentResult charge(String userId, String idempotencyKey, Money amount);
    PaymentResult queryTransactionStatus(String idempotencyKey);
    PaymentResult refund(String refundIdempotencyKey, Money amount);
}

final class CatalogService {
    private final ConcurrentHashMap<String, Show> shows = new ConcurrentHashMap<>();

    void registerShow(Show show) {
        Objects.requireNonNull(show, "show");
        if (shows.putIfAbsent(show.id(), show) != null) {
            throw new IllegalArgumentException("Duplicate show id: " + show.id());
        }
    }

    Show requireShow(String showId) {
        Validation.requireNonBlank(showId, "showId");
        Show show = shows.get(showId);
        if (show == null) {
            throw new IllegalArgumentException("Unknown show: " + showId);
        }
        return show;
    }

    List<Show> searchShows(String city, String movieTitleQuery) {
        Validation.requireNonBlank(city, "city");
        String query = movieTitleQuery == null ? "" : movieTitleQuery.toLowerCase(Locale.ROOT);
        List<Show> matches = new ArrayList<>();
        for (Show show : shows.values()) {
            if (show.theater().city().equalsIgnoreCase(city)
                    && show.movie().title().toLowerCase(Locale.ROOT).contains(query)) {
                matches.add(show);
            }
        }
        matches.sort(Comparator.comparing(Show::startTime).thenComparing(Show::id));
        return matches;
    }
}

final class ShowInventory {
    private final String showId;
    private final ReentrantLock showLock = new ReentrantLock();
    private final Map<String, ShowSeat> showSeats;
    private final MonotonicClock monoClock;

    ShowInventory(Show show, MonotonicClock monoClock) {
        Objects.requireNonNull(show, "show");
        this.showId = show.id();
        this.monoClock = Objects.requireNonNull(monoClock, "monoClock");
        Map<String, ShowSeat> map = new LinkedHashMap<>();
        for (Seat s : show.screen().seats().values()) {
            map.put(s.id(), new ShowSeat(s));
        }
        this.showSeats = Collections.unmodifiableMap(map);
    }

    String showId() { return showId; }

    List<Seat> availableSeats() {
        showLock.lock();
        try {
            long now = monoClock.nowNanos();
            List<Seat> available = new ArrayList<>();
            for (ShowSeat ss : showSeats.values()) {
                if (ss.isAvailableAt(now)) {
                    available.add(ss.seat());
                }
            }
            available.sort(Comparator.comparing(Seat::id));
            return available;
        } finally {
            showLock.unlock();
        }
    }

    SeatState seatState(String seatId) {
        Validation.requireNonBlank(seatId, "seatId");
        showLock.lock();
        try {
            ShowSeat ss = showSeats.get(seatId);
            if (ss == null) {
                throw new IllegalArgumentException("Unknown seat for show " + showId + ": " + seatId);
            }
            return ss.state();
        } finally {
            showLock.unlock();
        }
    }

    List<String> tryHoldAll(
            String holdId,
            String userId,
            List<String> requestedSeatIds,
            long ttlNanos,
            int maxActiveHeldSeatsPerUser) {
        Validation.requireNonBlank(holdId, "holdId");
        Validation.requireNonBlank(userId, "userId");
        if (ttlNanos <= 0) {
            throw new IllegalArgumentException("Hold TTL must be positive");
        }
        if (maxActiveHeldSeatsPerUser <= 0) {
            throw new IllegalArgumentException("maxActiveHeldSeatsPerUser must be positive");
        }
        if (requestedSeatIds == null || requestedSeatIds.isEmpty()) {
            throw new IllegalArgumentException("At least one seat must be requested");
        }

        Set<String> deduped = new HashSet<>();
        for (String id : requestedSeatIds) {
            deduped.add(Validation.requireNonBlank(id, "seatId"));
        }
        List<String> sortedSeatIds = new ArrayList<>(deduped);
        Collections.sort(sortedSeatIds);

        showLock.lock();
        try {
            long now = monoClock.nowNanos();

            int activeHeldByUser = 0;
            for (ShowSeat ss : showSeats.values()) {
                if (ss.state() instanceof SeatState.Held h && !h.isExpired(now) && h.userId().equals(userId)) {
                    activeHeldByUser++;
                }
            }
            if (activeHeldByUser + sortedSeatIds.size() > maxActiveHeldSeatsPerUser) {
                throw new IllegalStateException(
                        "Per-user active hold quota exceeded (limit=" + maxActiveHeldSeatsPerUser + ")");
            }

            // Phase 1: Pure validation across sorted seats — zero partial holds on failure
            for (String seatId : sortedSeatIds) {
                ShowSeat ss = showSeats.get(seatId);
                if (ss == null) {
                    throw new IllegalArgumentException("Unknown seat for show " + showId + ": " + seatId);
                }
                if (!ss.isAvailableAt(now)) {
                    throw new IllegalStateException("Seat unavailable: " + seatId);
                }
            }

            // Phase 2: Atomic commit across all requested seats
            SeatState.Held nextHold = new SeatState.Held(holdId, userId, now + ttlNanos);
            for (String seatId : sortedSeatIds) {
                showSeats.get(seatId).transitionTo(nextHold);
            }
            return List.copyOf(sortedSeatIds);
        } finally {
            showLock.unlock();
        }
    }

    boolean promoteHoldToConfirming(
            String holdId,
            String userId,
            List<String> seatIds,
            String bookingId,
            String idempotencyKey,
            long confirmLeaseNanos) {
        showLock.lock();
        try {
            long now = monoClock.nowNanos();
            for (String seatId : seatIds) {
                ShowSeat ss = showSeats.get(seatId);
                if (ss == null
                        || !(ss.state() instanceof SeatState.Held h)
                        || !h.holdId().equals(holdId)
                        || !h.userId().equals(userId)
                        || h.isExpired(now)) {
                    return false;
                }
            }

            SeatState.Confirming confirming =
                    new SeatState.Confirming(bookingId, userId, idempotencyKey, now + confirmLeaseNanos);
            for (String seatId : seatIds) {
                showSeats.get(seatId).transitionTo(confirming);
            }
            return true;
        } finally {
            showLock.unlock();
        }
    }

    void finalizeConfirming(String bookingId, String userId, List<String> seatIds, boolean succeeded) {
        showLock.lock();
        try {
            for (String seatId : seatIds) {
                ShowSeat ss = showSeats.get(seatId);
                if (ss != null
                        && ss.state() instanceof SeatState.Confirming c
                        && c.bookingId().equals(bookingId)) {
                    ss.transitionTo(succeeded
                            ? new SeatState.Booked(bookingId, userId)
                            : SeatState.Available.INSTANCE);
                }
            }
        } finally {
            showLock.unlock();
        }
    }

    void releaseHold(String holdId, String userId, List<String> seatIds) {
        showLock.lock();
        try {
            for (String seatId : seatIds) {
                ShowSeat ss = showSeats.get(seatId);
                if (ss != null
                        && ss.state() instanceof SeatState.Held h
                        && h.holdId().equals(holdId)
                        && h.userId().equals(userId)) {
                    ss.transitionTo(SeatState.Available.INSTANCE);
                }
            }
        } finally {
            showLock.unlock();
        }
    }

    void releaseBooked(String bookingId, List<String> seatIds) {
        showLock.lock();
        try {
            for (String seatId : seatIds) {
                ShowSeat ss = showSeats.get(seatId);
                if (ss != null
                        && ss.state() instanceof SeatState.Booked b
                        && b.bookingId().equals(bookingId)) {
                    ss.transitionTo(SeatState.Available.INSTANCE);
                }
            }
        } finally {
            showLock.unlock();
        }
    }
}

final class SeatInventoryManager {
    private final ConcurrentHashMap<String, ShowInventory> inventories = new ConcurrentHashMap<>();
    private final MonotonicClock monoClock;

    SeatInventoryManager(MonotonicClock monoClock) {
        this.monoClock = Objects.requireNonNull(monoClock, "monoClock");
    }

    void registerShow(Show show) {
        Objects.requireNonNull(show, "show");
        ShowInventory created = new ShowInventory(show, monoClock);
        if (inventories.putIfAbsent(show.id(), created) != null) {
            throw new IllegalArgumentException("Inventory already registered for show: " + show.id());
        }
    }

    List<Seat> availableSeats(String showId) {
        return requireInventory(showId).availableSeats();
    }

    SeatState seatState(String showId, String seatId) {
        return requireInventory(showId).seatState(seatId);
    }

    List<String> tryHoldAll(
            String showId,
            String holdId,
            String userId,
            List<String> requestedSeatIds,
            long ttlNanos,
            int maxActiveHeldSeatsPerUser) {
        return requireInventory(showId)
                .tryHoldAll(holdId, userId, requestedSeatIds, ttlNanos, maxActiveHeldSeatsPerUser);
    }

    boolean promoteHoldToConfirming(
            String showId,
            String holdId,
            String userId,
            List<String> seatIds,
            String bookingId,
            String idempotencyKey,
            long confirmLeaseNanos) {
        return requireInventory(showId)
                .promoteHoldToConfirming(holdId, userId, seatIds, bookingId, idempotencyKey, confirmLeaseNanos);
    }

    void finalizeConfirming(String showId, String bookingId, String userId, List<String> seatIds, boolean succeeded) {
        requireInventory(showId).finalizeConfirming(bookingId, userId, seatIds, succeeded);
    }

    void releaseHold(String showId, String holdId, String userId, List<String> seatIds) {
        requireInventory(showId).releaseHold(holdId, userId, seatIds);
    }

    void releaseBooked(String showId, String bookingId, List<String> seatIds) {
        requireInventory(showId).releaseBooked(bookingId, seatIds);
    }

    private ShowInventory requireInventory(String showId) {
        Validation.requireNonBlank(showId, "showId");
        ShowInventory inv = inventories.get(showId);
        if (inv == null) {
            throw new IllegalArgumentException("No inventory for show: " + showId);
        }
        return inv;
    }
}

final class SeatHold {
    private final String holdId;
    private final String showId;
    private final String userId;
    private final List<String> seatIds;
    private final Money quotedTotal;
    private final long expiresAtNanos;
    private final AtomicReference<HoldStatus> status = new AtomicReference<>(HoldStatus.ACTIVE);

    SeatHold(String holdId, String showId, String userId, List<String> seatIds,
             Money quotedTotal, long expiresAtNanos) {
        this.holdId = Validation.requireNonBlank(holdId, "holdId");
        this.showId = Validation.requireNonBlank(showId, "showId");
        this.userId = Validation.requireNonBlank(userId, "userId");
        this.seatIds = List.copyOf(seatIds);
        this.quotedTotal = Objects.requireNonNull(quotedTotal, "quotedTotal");
        this.expiresAtNanos = expiresAtNanos;
    }

    String holdId() { return holdId; }
    String showId() { return showId; }
    String userId() { return userId; }
    List<String> seatIds() { return seatIds; }
    Money quotedTotal() { return quotedTotal; }
    long expiresAtNanos() { return expiresAtNanos; }
    HoldStatus status() { return status.get(); }

    boolean tryTransition(HoldStatus expected, HoldStatus next) {
        return status.compareAndSet(expected, next);
    }

    boolean isExpired(long nowNanos) {
        return MonotonicClock.isExpired(nowNanos, expiresAtNanos);
    }
}

final class Booking {
    private final String bookingId;
    private final String holdId;
    private final String showId;
    private final String userId;
    private final List<String> seatIds;
    private final Money amountPaid;
    private final AtomicReference<BookingStatus> status = new AtomicReference<>(BookingStatus.PAYMENT_PENDING);

    Booking(String bookingId, String holdId, String showId, String userId,
            List<String> seatIds, Money amountPaid) {
        this.bookingId = Validation.requireNonBlank(bookingId, "bookingId");
        this.holdId = Validation.requireNonBlank(holdId, "holdId");
        this.showId = Validation.requireNonBlank(showId, "showId");
        this.userId = Validation.requireNonBlank(userId, "userId");
        this.seatIds = List.copyOf(seatIds);
        this.amountPaid = Objects.requireNonNull(amountPaid, "amountPaid");
    }

    String bookingId() { return bookingId; }
    String holdId() { return holdId; }
    String showId() { return showId; }
    String userId() { return userId; }
    List<String> seatIds() { return seatIds; }
    Money amountPaid() { return amountPaid; }
    BookingStatus status() { return status.get(); }

    boolean transitionStatus(BookingStatus expected, BookingStatus next) {
        return status.compareAndSet(expected, next);
    }
}

record ReconciliationTask(String bookingId, String idempotencyKey, long leaseUntilNanos) {}

final class ReconciliationQueue {
    private final Deque<ReconciliationTask> pending = new ConcurrentLinkedDeque<>();
    private final List<ReconciliationTask> deadLetters = new CopyOnWriteArrayList<>();

    void enqueue(ReconciliationTask task) {
        pending.addLast(Objects.requireNonNull(task, "task"));
    }

    ReconciliationTask poll() {
        return pending.pollFirst();
    }

    void moveToDeadLetter(ReconciliationTask task) {
        deadLetters.add(Objects.requireNonNull(task, "task"));
    }

    int pendingCount() { return pending.size(); }
    List<ReconciliationTask> deadLetters() { return List.copyOf(deadLetters); }
}

record RefundTask(String refundIdempotencyKey, String bookingId, String userId, Money amount, int attempts) {
    RefundTask nextAttempt() {
        return new RefundTask(refundIdempotencyKey, bookingId, userId, amount, attempts + 1);
    }
}

final class RefundOutbox {
    private final Deque<RefundTask> pending = new ConcurrentLinkedDeque<>();
    private final Set<String> completedKeys = ConcurrentHashMap.newKeySet();
    private final List<RefundTask> deadLetters = new CopyOnWriteArrayList<>();

    void enqueue(RefundTask task) {
        pending.addLast(Objects.requireNonNull(task, "task"));
    }

    RefundTask poll() {
        return pending.pollFirst();
    }

    void markCompleted(String refundIdempotencyKey) {
        completedKeys.add(refundIdempotencyKey);
    }

    void moveToDeadLetter(RefundTask task) {
        deadLetters.add(Objects.requireNonNull(task, "task"));
    }

    int pendingCount() { return pending.size(); }
    boolean isCompleted(String key) { return completedKeys.contains(key); }
    List<RefundTask> deadLetters() { return List.copyOf(deadLetters); }
}

final class BookingOrchestrator {
    private final CatalogService catalogService;
    private final SeatInventoryManager inventoryManager;
    private final PricingStrategy pricingStrategy;
    private final PaymentGateway paymentGateway;
    private final ReconciliationQueue reconciliationQueue;
    private final RefundOutbox refundOutbox;
    private final Clock wallClock;
    private final MonotonicClock monoClock;
    private final Duration holdTtl;
    private final Duration confirmLease;
    private final Duration cancellationCutoff;
    private final int maxHeldSeatsPerUserPerShow;

    private record IdempotencySlot(String holdId, String bookingId, CompletableFuture<Booking> future) {}

    private final ConcurrentHashMap<String, SeatHold> activeHolds = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Booking> bookings = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, IdempotencySlot> idempotencySlots = new ConcurrentHashMap<>();

    BookingOrchestrator(
            CatalogService catalogService,
            SeatInventoryManager inventoryManager,
            PricingStrategy pricingStrategy,
            PaymentGateway paymentGateway,
            ReconciliationQueue reconciliationQueue,
            RefundOutbox refundOutbox,
            Clock wallClock,
            MonotonicClock monoClock,
            Duration holdTtl,
            Duration confirmLease,
            Duration cancellationCutoff,
            int maxHeldSeatsPerUserPerShow) {
        this.catalogService = Objects.requireNonNull(catalogService, "catalogService");
        this.inventoryManager = Objects.requireNonNull(inventoryManager, "inventoryManager");
        this.pricingStrategy = Objects.requireNonNull(pricingStrategy, "pricingStrategy");
        this.paymentGateway = Objects.requireNonNull(paymentGateway, "paymentGateway");
        this.reconciliationQueue = Objects.requireNonNull(reconciliationQueue, "reconciliationQueue");
        this.refundOutbox = Objects.requireNonNull(refundOutbox, "refundOutbox");
        this.wallClock = Objects.requireNonNull(wallClock, "wallClock");
        this.monoClock = Objects.requireNonNull(monoClock, "monoClock");
        this.holdTtl = Objects.requireNonNull(holdTtl, "holdTtl");
        this.confirmLease = Objects.requireNonNull(confirmLease, "confirmLease");
        this.cancellationCutoff = Objects.requireNonNull(cancellationCutoff, "cancellationCutoff");
        if (holdTtl.isZero() || holdTtl.isNegative()) {
            throw new IllegalArgumentException("holdTtl must be positive");
        }
        if (confirmLease.isZero() || confirmLease.isNegative()) {
            throw new IllegalArgumentException("confirmLease must be positive");
        }
        if (cancellationCutoff.isNegative()) {
            throw new IllegalArgumentException("cancellationCutoff must not be negative");
        }
        if (maxHeldSeatsPerUserPerShow <= 0) {
            throw new IllegalArgumentException("maxHeldSeatsPerUserPerShow must be positive");
        }
        this.maxHeldSeatsPerUserPerShow = maxHeldSeatsPerUserPerShow;
    }

    SeatHold holdSeats(String callerUserId, String showId, List<String> requestedSeatIds) {
        Validation.requireNonBlank(callerUserId, "callerUserId");
        Show show = catalogService.requireShow(showId);
        if (!wallClock.instant().isBefore(show.startTime())) {
            throw new IllegalStateException("Cannot hold seats after show has started: " + showId);
        }

        String holdId = "HOLD-" + UUID.randomUUID();
        long now = monoClock.nowNanos();
        long ttlNanos = holdTtl.toNanos();
        List<String> sortedSeatIds = inventoryManager.tryHoldAll(
                showId, holdId, callerUserId, requestedSeatIds, ttlNanos, maxHeldSeatsPerUserPerShow);

        Money quotedTotal = null;
        try {
            for (String seatId : sortedSeatIds) {
                Money seatPrice = pricingStrategy.priceFor(show, show.screen().seats().get(seatId));
                quotedTotal = (quotedTotal == null) ? seatPrice : quotedTotal.add(seatPrice);
            }
        } catch (Throwable t) {
            inventoryManager.releaseHold(showId, holdId, callerUserId, sortedSeatIds);
            throw t;
        }

        SeatHold hold = new SeatHold(holdId, showId, callerUserId, sortedSeatIds, quotedTotal, now + ttlNanos);
        activeHolds.put(holdId, hold);
        return hold;
    }

    void releaseHold(String callerUserId, String holdId) {
        Validation.requireNonBlank(callerUserId, "callerUserId");
        Validation.requireNonBlank(holdId, "holdId");
        SeatHold hold = activeHolds.get(holdId);
        if (hold == null) {
            return;
        }
        if (!hold.userId().equals(callerUserId)) {
            throw new SecurityException("Caller does not own hold: " + holdId);
        }
        if (hold.tryTransition(HoldStatus.ACTIVE, HoldStatus.RELEASED)) {
            activeHolds.remove(holdId, hold);
            inventoryManager.releaseHold(hold.showId(), holdId, callerUserId, hold.seatIds());
        }
    }

    int purgeExpiredHolds() {
        long now = monoClock.nowNanos();
        int purged = 0;
        for (Map.Entry<String, SeatHold> entry : activeHolds.entrySet()) {
            SeatHold hold = entry.getValue();
            if (hold.isExpired(now) && hold.tryTransition(HoldStatus.ACTIVE, HoldStatus.EXPIRED)) {
                if (activeHolds.remove(entry.getKey(), hold)) {
                    purged++;
                }
            }
        }
        return purged;
    }

    Booking confirmBooking(String callerUserId, String holdId, String idempotencyKey) {
        Validation.requireNonBlank(callerUserId, "callerUserId");
        Validation.requireNonBlank(holdId, "holdId");
        Validation.requireNonBlank(idempotencyKey, "idempotencyKey");

        String scopedKey = callerUserId + ":" + idempotencyKey;
        String candidateBookingId = "BKG-" + UUID.randomUUID();
        IdempotencySlot mine = new IdempotencySlot(holdId, candidateBookingId, new CompletableFuture<>());
        IdempotencySlot existing = idempotencySlots.putIfAbsent(scopedKey, mine);
        if (existing != null) {
            if (!existing.holdId().equals(holdId)) {
                throw new IllegalStateException("Idempotency key already used for a different hold");
            }
            return awaitSlot(existing.future());
        }

        boolean promoted = false;
        try {
            SeatHold hold = activeHolds.get(holdId);
            if (hold == null) {
                throw new IllegalArgumentException("Hold not found or already consumed: " + holdId);
            }
            if (!hold.userId().equals(callerUserId)) {
                throw new SecurityException("Caller does not own hold: " + holdId);
            }
            if (!hold.tryTransition(HoldStatus.ACTIVE, HoldStatus.CONFIRMING)) {
                throw new IllegalStateException("Hold is no longer active: " + holdId);
            }

            long leaseNanos = confirmLease.toNanos();
            long leaseUntilNanos = monoClock.nowNanos() + leaseNanos;
            promoted = inventoryManager.promoteHoldToConfirming(
                    hold.showId(), holdId, callerUserId, hold.seatIds(),
                    candidateBookingId, idempotencyKey, leaseNanos);
            if (!promoted) {
                hold.tryTransition(HoldStatus.CONFIRMING, HoldStatus.EXPIRED);
                activeHolds.remove(holdId, hold);
                throw new IllegalStateException("Hold expired before confirmation: " + holdId);
            }

            Booking booking = new Booking(
                    candidateBookingId, holdId, hold.showId(), callerUserId,
                    hold.seatIds(), hold.quotedTotal());
            bookings.put(candidateBookingId, booking);
            activeHolds.remove(holdId, hold);

            // External gateway I/O runs OUTSIDE the per-show inventory lock.
            PaymentResult result;
            try {
                result = paymentGateway.charge(callerUserId, idempotencyKey, hold.quotedTotal());
            } catch (Throwable unexpected) {
                result = new PaymentResult.Indeterminate("Gateway threw: " + unexpected.getMessage());
            }

            switch (result) {
                case PaymentResult.Succeeded s -> {
                    inventoryManager.finalizeConfirming(
                            hold.showId(), candidateBookingId, callerUserId, hold.seatIds(), true);
                    booking.transitionStatus(BookingStatus.PAYMENT_PENDING, BookingStatus.CONFIRMED);
                    hold.tryTransition(HoldStatus.CONFIRMING, HoldStatus.CONFIRMED);
                }
                case PaymentResult.Declined d -> {
                    inventoryManager.finalizeConfirming(
                            hold.showId(), candidateBookingId, callerUserId, hold.seatIds(), false);
                    booking.transitionStatus(BookingStatus.PAYMENT_PENDING, BookingStatus.PAYMENT_FAILED);
                    hold.tryTransition(HoldStatus.CONFIRMING, HoldStatus.RELEASED);
                }
                case PaymentResult.Indeterminate i -> {
                    reconciliationQueue.enqueue(
                            new ReconciliationTask(candidateBookingId, idempotencyKey, leaseUntilNanos));
                }
            }

            mine.future().complete(booking);
            return booking;
        } catch (Throwable t) {
            if (!promoted) {
                idempotencySlots.remove(scopedKey, mine);
            }
            mine.future().completeExceptionally(t);
            throw t;
        }
    }

    void cancelBooking(String callerUserId, String bookingId) {
        Validation.requireNonBlank(callerUserId, "callerUserId");
        Validation.requireNonBlank(bookingId, "bookingId");

        Booking booking = bookings.get(bookingId);
        if (booking == null) {
            throw new IllegalArgumentException("Unknown booking: " + bookingId);
        }
        if (!booking.userId().equals(callerUserId)) {
            throw new SecurityException("Caller does not own booking: " + bookingId);
        }

        Show show = catalogService.requireShow(booking.showId());
        Instant cutoffInstant = show.startTime().minus(cancellationCutoff);
        if (!wallClock.instant().isBefore(cutoffInstant)) {
            throw new IllegalStateException("Cancellation window closed for show: " + show.id());
        }

        if (!booking.transitionStatus(BookingStatus.CONFIRMED, BookingStatus.CANCELLED_REFUND_PENDING)) {
            BookingStatus current = booking.status();
            if (current == BookingStatus.CANCELLED_REFUND_PENDING
                    || current == BookingStatus.CANCELLED_REFUNDED) {
                return; // Idempotent retry
            }
            throw new IllegalStateException("Booking cannot be cancelled in state: " + current);
        }

        inventoryManager.releaseBooked(booking.showId(), bookingId, booking.seatIds());
        refundOutbox.enqueue(new RefundTask(
                "refund:" + bookingId, bookingId, booking.userId(), booking.amountPaid(), 0));
    }

    Booking getBooking(String bookingId) {
        return bookings.get(bookingId);
    }

    int activeHoldCount() {
        return activeHolds.size();
    }

    private static Booking awaitSlot(CompletableFuture<Booking> future) {
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted waiting for idempotent confirmation", e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException re) {
                throw re;
            }
            throw new IllegalStateException("Idempotent confirmation failed", e.getCause());
        }
    }
}

final class PaymentReconciliationWorker {
    private final BookingOrchestrator orchestrator;
    private final SeatInventoryManager inventoryManager;
    private final PaymentGateway paymentGateway;
    private final ReconciliationQueue queue;
    private final MonotonicClock monoClock;

    PaymentReconciliationWorker(
            BookingOrchestrator orchestrator,
            SeatInventoryManager inventoryManager,
            PaymentGateway paymentGateway,
            ReconciliationQueue queue,
            MonotonicClock monoClock) {
        this.orchestrator = Objects.requireNonNull(orchestrator);
        this.inventoryManager = Objects.requireNonNull(inventoryManager);
        this.paymentGateway = Objects.requireNonNull(paymentGateway);
        this.queue = Objects.requireNonNull(queue);
        this.monoClock = Objects.requireNonNull(monoClock);
    }

    int processPending() {
        int processed = 0;
        int batchLimit = queue.pendingCount();
        for (int i = 0; i < batchLimit; i++) {
            ReconciliationTask task = queue.poll();
            if (task == null) {
                break;
            }
            processed++;
            Booking booking = orchestrator.getBooking(task.bookingId());
            if (booking == null || booking.status() != BookingStatus.PAYMENT_PENDING) {
                continue;
            }

            PaymentResult truth;
            try {
                truth = paymentGateway.queryTransactionStatus(task.idempotencyKey());
            } catch (Throwable t) {
                truth = new PaymentResult.Indeterminate(t.getMessage());
            }

            switch (truth) {
                case PaymentResult.Succeeded s -> {
                    inventoryManager.finalizeConfirming(
                            booking.showId(), booking.bookingId(), booking.userId(), booking.seatIds(), true);
                    booking.transitionStatus(BookingStatus.PAYMENT_PENDING, BookingStatus.CONFIRMED);
                }
                case PaymentResult.Declined d -> {
                    inventoryManager.finalizeConfirming(
                            booking.showId(), booking.bookingId(), booking.userId(), booking.seatIds(), false);
                    booking.transitionStatus(BookingStatus.PAYMENT_PENDING, BookingStatus.PAYMENT_FAILED);
                }
                case PaymentResult.Indeterminate ind -> {
                    if (MonotonicClock.isExpired(monoClock.nowNanos(), task.leaseUntilNanos())) {
                        queue.moveToDeadLetter(task);
                    } else {
                        queue.enqueue(task);
                    }
                }
            }
        }
        return processed;
    }
}

final class RefundOutboxWorker {
    private final BookingOrchestrator orchestrator;
    private final PaymentGateway paymentGateway;
    private final RefundOutbox outbox;
    private final int maxAttempts;

    RefundOutboxWorker(
            BookingOrchestrator orchestrator,
            PaymentGateway paymentGateway,
            RefundOutbox outbox,
            int maxAttempts) {
        this.orchestrator = Objects.requireNonNull(orchestrator);
        this.paymentGateway = Objects.requireNonNull(paymentGateway);
        this.outbox = Objects.requireNonNull(outbox);
        if (maxAttempts <= 0) {
            throw new IllegalArgumentException("maxAttempts must be positive");
        }
        this.maxAttempts = maxAttempts;
    }

    int processPending() {
        int processed = 0;
        int batchLimit = outbox.pendingCount();
        for (int i = 0; i < batchLimit; i++) {
            RefundTask task = outbox.poll();
            if (task == null) {
                break;
            }
            processed++;
            if (outbox.isCompleted(task.refundIdempotencyKey())) {
                continue;
            }

            PaymentResult result;
            try {
                result = paymentGateway.refund(task.refundIdempotencyKey(), task.amount());
            } catch (Throwable t) {
                result = new PaymentResult.Indeterminate(t.getMessage());
            }

            if (result instanceof PaymentResult.Succeeded) {
                Booking booking = orchestrator.getBooking(task.bookingId());
                if (booking != null) {
                    booking.transitionStatus(
                            BookingStatus.CANCELLED_REFUND_PENDING, BookingStatus.CANCELLED_REFUNDED);
                }
                outbox.markCompleted(task.refundIdempotencyKey());
            } else {
                RefundTask next = task.nextAttempt();
                if (next.attempts() >= maxAttempts) {
                    outbox.moveToDeadLetter(next);
                } else {
                    outbox.enqueue(next);
                }
            }
        }
        return processed;
    }
}
