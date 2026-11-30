package in.systemdecoded.lld.stockbrokerage;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

enum OrderSide { BUY, SELL }
enum OrderType { LIMIT, MARKET, STOP_LOSS }
enum OrderStatus { OPEN, PARTIALLY_FILLED, FILLED, CANCELLED }

final class Order {
    private static final AtomicLong SEQUENCE = new AtomicLong(0);

    final String id; // Acts as client idempotency key
    final String symbol;
    final OrderSide side;
    final OrderType type;
    final Long limitPriceCents;
    final Long stopTriggerCents;
    final long originalQuantity;
    final String accountId;
    final long sequenceNumber = SEQUENCE.incrementAndGet();

    long remainingQuantity;
    OrderStatus status = OrderStatus.OPEN;
    boolean reserved = false; // Explicitly tracks whether cash/shares were reserved upfront

    Order(String id, String symbol, OrderSide side, OrderType type,
          Long limitPriceCents, Long stopTriggerCents, long quantity, String accountId) {
        if (quantity <= 0) throw new IllegalArgumentException("quantity must be > 0");
        if (type == OrderType.LIMIT && (limitPriceCents == null || limitPriceCents <= 0)) {
            throw new IllegalArgumentException("limitPriceCents must be > 0");
        }
        if (type == OrderType.STOP_LOSS && (stopTriggerCents == null || stopTriggerCents <= 0)) {
            throw new IllegalArgumentException("stopTriggerCents must be > 0");
        }
        this.id = Objects.requireNonNull(id);
        this.symbol = Objects.requireNonNull(symbol);
        this.side = Objects.requireNonNull(side);
        this.type = Objects.requireNonNull(type);
        this.limitPriceCents = limitPriceCents;
        this.stopTriggerCents = stopTriggerCents;
        this.originalQuantity = quantity;
        this.remainingQuantity = quantity;
        this.accountId = Objects.requireNonNull(accountId);
    }

    static Order limit(String symbol, OrderSide side, long priceCents, long qty, String accountId) {
        return new Order(UUID.randomUUID().toString(), symbol, side, OrderType.LIMIT, priceCents, null, qty, accountId);
    }

    static Order market(String symbol, OrderSide side, long qty, String accountId) {
        return new Order(UUID.randomUUID().toString(), symbol, side, OrderType.MARKET, null, null, qty, accountId);
    }

    static Order stopLoss(String symbol, OrderSide side, long triggerCents, long qty, String accountId) {
        return new Order(UUID.randomUUID().toString(), symbol, side, OrderType.STOP_LOSS, null, triggerCents, qty, accountId);
    }
}

record Trade(
    String id,
    String symbol,
    String buyOrderId,
    String sellOrderId,
    String buyAccountId,
    String sellAccountId,
    long priceCents,
    long quantity,
    boolean buyReserved,
    boolean sellReserved,
    Long buyOrderLimitPriceCents
) {}

record MatchResult(List<Trade> trades, List<Order> unfilledMarketOrders) {}

interface TickerObserver {
    void onTrade(Trade trade);
}

final class OrderBook {
    final String symbol;
    private final TreeMap<Long, LinkedHashSet<Order>> bids = new TreeMap<>(Comparator.reverseOrder());
    private final TreeMap<Long, LinkedHashSet<Order>> asks = new TreeMap<>();
    private final Map<String, Order> activeOrders = new HashMap<>();
    private final LinkedHashSet<Order> pendingStopOrders = new LinkedHashSet<>();
    private final CopyOnWriteArrayList<TickerObserver> observers = new CopyOnWriteArrayList<>();
    final ReentrantLock lock = new ReentrantLock();
    private volatile long lastTradePriceCents = -1;

    OrderBook(String symbol) { this.symbol = symbol; }

    void attach(TickerObserver o) { observers.add(Objects.requireNonNull(o)); }
    void detach(TickerObserver o) { observers.remove(o); }
    long getLastTradePrice() { return lastTradePriceCents; }

    void notifyObservers(List<Trade> trades) {
        for (Trade t : trades) {
            for (TickerObserver o : observers) {
                o.onTrade(t);
            }
        }
    }

    MatchResult submit(Order incoming) {
        lock.lock();
        try {
            if (incoming.type == OrderType.STOP_LOSS) {
                pendingStopOrders.add(incoming);
                activeOrders.put(incoming.id, incoming);
                return new MatchResult(List.of(), List.of());
            }
            List<Trade> trades = new ArrayList<>();
            List<Order> unfilledMarketOrders = new ArrayList<>();
            match(incoming, trades, unfilledMarketOrders);
            finalizeAfterMatching(incoming, trades, unfilledMarketOrders);
            return new MatchResult(trades, unfilledMarketOrders);
        } finally {
            lock.unlock();
        }
    }

    private void match(Order incoming, List<Trade> trades, List<Order> unfilledMarketOrders) {
        TreeMap<Long, LinkedHashSet<Order>> opposite = (incoming.side == OrderSide.BUY) ? asks : bids;

        while (incoming.remainingQuantity > 0) {
            Map.Entry<Long, LinkedHashSet<Order>> bestLevel = bestTradeableLevel(opposite, incoming);
            if (bestLevel == null) break;

            long tradePrice = bestLevel.getKey();
            LinkedHashSet<Order> queue = bestLevel.getValue();
            Order restingMatch = findFirstNonSelfOrder(queue, incoming.accountId);

            long qty = Math.min(incoming.remainingQuantity, restingMatch.remainingQuantity);
            Order buyRef = (incoming.side == OrderSide.BUY) ? incoming : restingMatch;
            Order sellRef = (incoming.side == OrderSide.BUY) ? restingMatch : incoming;

            trades.add(new Trade(
                UUID.randomUUID().toString(), symbol,
                buyRef.id, sellRef.id, buyRef.accountId, sellRef.accountId,
                tradePrice, qty, buyRef.reserved, sellRef.reserved,
                (buyRef.type == OrderType.LIMIT) ? buyRef.limitPriceCents : null
            ));

            incoming.remainingQuantity -= qty;
            restingMatch.remainingQuantity -= qty;

            if (restingMatch.remainingQuantity == 0) {
                restingMatch.status = OrderStatus.FILLED;
                queue.remove(restingMatch);
                activeOrders.remove(restingMatch.id);
            } else {
                restingMatch.status = OrderStatus.PARTIALLY_FILLED;
            }
            if (queue.isEmpty()) {
                opposite.remove(tradePrice);
            }

            lastTradePriceCents = tradePrice;
            checkStopOrders(trades, unfilledMarketOrders);
        }
    }

    private Map.Entry<Long, LinkedHashSet<Order>> bestTradeableLevel(
            TreeMap<Long, LinkedHashSet<Order>> opposite, Order incoming) {
        for (Map.Entry<Long, LinkedHashSet<Order>> level : opposite.entrySet()) {
            long levelPrice = level.getKey();
            if (incoming.type == OrderType.LIMIT) {
                boolean acceptable = (incoming.side == OrderSide.BUY)
                        ? levelPrice <= incoming.limitPriceCents
                        : levelPrice >= incoming.limitPriceCents;
                if (!acceptable) return null;
            }
            if (findFirstNonSelfOrder(level.getValue(), incoming.accountId) != null) {
                return level;
            }
        }
        return null;
    }

    private Order findFirstNonSelfOrder(LinkedHashSet<Order> queue, String accountId) {
        for (Order o : queue) {
            if (!o.accountId.equals(accountId)) return o;
        }
        return null;
    }

    private void finalizeAfterMatching(Order incoming, List<Trade> trades, List<Order> unfilledMarketOrders) {
        if (incoming.remainingQuantity == 0) {
            incoming.status = OrderStatus.FILLED;
            return;
        }
        if (incoming.type == OrderType.MARKET) {
            incoming.status = trades.isEmpty() ? OrderStatus.CANCELLED : OrderStatus.PARTIALLY_FILLED;
            unfilledMarketOrders.add(incoming);
            return;
        }
        incoming.status = trades.isEmpty() ? OrderStatus.OPEN : OrderStatus.PARTIALLY_FILLED;
        TreeMap<Long, LinkedHashSet<Order>> ownSide = (incoming.side == OrderSide.BUY) ? bids : asks;
        ownSide.computeIfAbsent(incoming.limitPriceCents, k -> new LinkedHashSet<>()).add(incoming);
        activeOrders.put(incoming.id, incoming);
    }

    private void checkStopOrders(List<Trade> trades, List<Order> unfilledMarketOrders) {
        List<Order> triggered = new ArrayList<>();
        Iterator<Order> it = pendingStopOrders.iterator();
        while (it.hasNext()) {
            Order stop = it.next();
            boolean shouldTrigger = (stop.side == OrderSide.SELL)
                    ? lastTradePriceCents <= stop.stopTriggerCents
                    : lastTradePriceCents >= stop.stopTriggerCents;
            if (shouldTrigger) {
                it.remove();
                activeOrders.remove(stop.id);
                triggered.add(stop);
            }
        }
        for (Order stop : triggered) {
            Order marketOrder = Order.market(stop.symbol, stop.side, stop.remainingQuantity, stop.accountId);
            marketOrder.reserved = stop.reserved;
            match(marketOrder, trades, unfilledMarketOrders);
            finalizeAfterMatching(marketOrder, trades, unfilledMarketOrders);
        }
    }

    Order cancel(String orderId) {
        lock.lock();
        try {
            Order o = activeOrders.remove(orderId);
            if (o == null) return null;

            o.status = OrderStatus.CANCELLED;
            if (o.type == OrderType.STOP_LOSS) {
                pendingStopOrders.remove(o);
                return o;
            }
            TreeMap<Long, LinkedHashSet<Order>> side = (o.side == OrderSide.BUY) ? bids : asks;
            LinkedHashSet<Order> level = side.get(o.limitPriceCents);
            if (level != null) {
                level.remove(o);
                if (level.isEmpty()) side.remove(o.limitPriceCents);
            }
            return o;
        } finally {
            lock.unlock();
        }
    }
}

final class Account {
    final String id;
    private long cashCents;
    private long reservedCashCents;
    private final Map<String, Long> shares = new HashMap<>();
    private final Map<String, Long> reservedShares = new HashMap<>();
    private final ReentrantLock lock = new ReentrantLock();

    Account(String id, long initialCashCents) {
        if (initialCashCents < 0) throw new IllegalArgumentException("initialCashCents < 0");
        this.id = Objects.requireNonNull(id);
        this.cashCents = initialCashCents;
    }

    ReentrantLock getLock() { return lock; }

    long getCashCents() {
        lock.lock();
        try { return cashCents; } finally { lock.unlock(); }
    }

    long availableCash() {
        lock.lock();
        try { return cashCents - reservedCashCents; } finally { lock.unlock(); }
    }

    long getShares(String symbol) {
        lock.lock();
        try { return shares.getOrDefault(symbol, 0L); } finally { lock.unlock(); }
    }

    long availableShares(String symbol) {
        lock.lock();
        try { return shares.getOrDefault(symbol, 0L) - reservedShares.getOrDefault(symbol, 0L); }
        finally { lock.unlock(); }
    }

    void debitCash(long amount) { requireLockHeld(); cashCents -= amount; }
    void creditCash(long amount) { requireLockHeld(); cashCents = Math.addExact(cashCents, amount); }
    void addShares(String symbol, long qty) { requireLockHeld(); shares.merge(symbol, qty, Math::addExact); }
    void removeShares(String symbol, long qty) { requireLockHeld(); shares.merge(symbol, -qty, Long::sum); }
    void reserveCash(long amount) { requireLockHeld(); reservedCashCents = Math.addExact(reservedCashCents, amount); }
    void releaseCash(long amount) { requireLockHeld(); reservedCashCents -= amount; }
    void reserveShares(String symbol, long qty) { requireLockHeld(); reservedShares.merge(symbol, qty, Math::addExact); }
    void releaseShares(String symbol, long qty) { requireLockHeld(); reservedShares.merge(symbol, -qty, Long::sum); }

    private void requireLockHeld() {
        if (!lock.isHeldByCurrentThread()) {
            throw new IllegalStateException("Account " + id + " mutated without holding its lock");
        }
    }
}

final class AccountLockOrder {
    private AccountLockOrder() {}
    static void withBothLocked(Account a, Account b, Runnable action) {
        Account first = a.id.compareTo(b.id) <= 0 ? a : b;
        Account second = (first == a) ? b : a;
        first.getLock().lock();
        try {
            second.getLock().lock();
            try { action.run(); } finally { second.getLock().unlock(); }
        } finally { first.getLock().unlock(); }
    }
}

final class Exchange {
    private final Map<String, OrderBook> books = new ConcurrentHashMap<>();
    private final Map<String, Account> accounts = new ConcurrentHashMap<>();
    private final Set<String> seenOrderIds = ConcurrentHashMap.newKeySet();

    OrderBook getOrCreateBook(String symbol) { return books.computeIfAbsent(symbol, OrderBook::new); }

    Account createAccount(String id, long initialCashCents) {
        Account a = new Account(id, initialCashCents);
        if (accounts.putIfAbsent(id, a) != null) throw new IllegalArgumentException("Duplicate account: " + id);
        return a;
    }

    List<Trade> submit(Order order) {
        Account account = accounts.get(order.accountId);
        if (account == null) throw new IllegalArgumentException("Unknown account: " + order.accountId);
        if (!seenOrderIds.add(order.id)) {
            throw new IllegalStateException("Duplicate order submission: " + order.id);
        }

        reserveUpfront(order, account);
        OrderBook book = getOrCreateBook(order.symbol);
        MatchResult result;
        try {
            result = book.submit(order);
        } catch (RuntimeException ex) {
            releaseOrderReservation(order, account);
            throw ex;
        }

        for (Trade t : result.trades()) {
            settle(t);
        }
        for (Order unfilled : result.unfilledMarketOrders()) {
            if (unfilled.reserved && unfilled.remainingQuantity > 0) {
                releaseOrderReservation(unfilled, accounts.get(unfilled.accountId));
            }
        }
        book.notifyObservers(result.trades());
        return result.trades();
    }

    private void reserveUpfront(Order order, Account account) {
        account.getLock().lock();
        try {
            if (order.side == OrderSide.SELL) {
                if (account.availableShares(order.symbol) < order.remainingQuantity) {
                    throw new IllegalStateException("Insufficient available shares for " + order.symbol);
                }
                account.reserveShares(order.symbol, order.remainingQuantity);
                order.reserved = true;
            } else if (order.type == OrderType.LIMIT) {
                long cost = Math.multiplyExact(order.limitPriceCents, order.remainingQuantity);
                if (account.availableCash() < cost) {
                    throw new IllegalStateException("Insufficient available cash");
                }
                account.reserveCash(cost);
                order.reserved = true;
            }
        } finally {
            account.getLock().unlock();
        }
    }

    private void settle(Trade t) {
        Account buyer = accounts.get(t.buyAccountId());
        Account seller = accounts.get(t.sellAccountId());
        long tradeTotal = Math.multiplyExact(t.priceCents(), t.quantity());

        AccountLockOrder.withBothLocked(buyer, seller, () -> {
            if (t.buyReserved()) {
                buyer.releaseCash(Math.multiplyExact(t.buyOrderLimitPriceCents(), t.quantity()));
            }
            buyer.debitCash(tradeTotal);
            buyer.addShares(t.symbol(), t.quantity());

            if (t.sellReserved()) {
                seller.releaseShares(t.symbol(), t.quantity());
            }
            seller.creditCash(tradeTotal);
            seller.removeShares(t.symbol(), t.quantity());
        });
    }

    void cancel(String symbol, String orderId) {
        Order cancelled = getOrCreateBook(symbol).cancel(orderId);
        if (cancelled == null || !cancelled.reserved || cancelled.remainingQuantity == 0) return;
        releaseOrderReservation(cancelled, accounts.get(cancelled.accountId));
    }

    private void releaseOrderReservation(Order order, Account account) {
        if (!order.reserved || order.remainingQuantity <= 0) return;
        account.getLock().lock();
        try {
            if (order.side == OrderSide.SELL) {
                account.releaseShares(order.symbol, order.remainingQuantity);
            } else if (order.limitPriceCents != null) {
                account.releaseCash(Math.multiplyExact(order.limitPriceCents, order.remainingQuantity));
            }
        } finally {
            account.getLock().unlock();
        }
    }
}

interface OrderCommand {
    List<Trade> execute();
}

class PlaceOrderCommand implements OrderCommand {
    private final Exchange exchange;
    private final Order order;
    PlaceOrderCommand(Exchange exchange, Order order) { this.exchange = exchange; this.order = order; }
    @Override public List<Trade> execute() { return exchange.submit(order); }
    String orderId() { return order.id; }
}

class CancelOrderCommand implements OrderCommand {
    private final Exchange exchange;
    private final String symbol;
    private final String orderId;
    CancelOrderCommand(Exchange exchange, String symbol, String orderId) {
        this.exchange = exchange; this.symbol = symbol; this.orderId = orderId;
    }
    @Override public List<Trade> execute() { exchange.cancel(symbol, orderId); return List.of(); }
}
