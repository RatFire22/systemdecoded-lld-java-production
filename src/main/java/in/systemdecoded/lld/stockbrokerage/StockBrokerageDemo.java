package in.systemdecoded.lld.stockbrokerage;

import java.math.BigInteger;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

enum OrderSide { BUY, SELL }
enum OrderType { LIMIT, MARKET }
enum OrderStatus { OPEN, PARTIALLY_FILLED, FILLED, CANCELLED }

@FunctionalInterface
interface SelfTradePrevention {
    boolean shouldSkip(Order incoming, Order resting);

    SelfTradePrevention SKIP_SAME_ACCOUNT = (incoming, resting) ->
            incoming.accountId.equals(resting.accountId);
}

final class Order {
    final String id;
    final String symbol;
    final OrderSide side;
    final OrderType type;
    final Long limitPriceCents;
    final long originalQuantity;
    final String accountId;

    private long sequenceNumber;
    private long remainingQuantity;
    private OrderStatus status = OrderStatus.OPEN;
    private boolean reserved = false;

    Order(String id, String symbol, OrderSide side, OrderType type,
          Long limitPriceCents, long quantity, String accountId) {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("orderId must be non-blank");
        if (symbol == null || symbol.isBlank()) throw new IllegalArgumentException("symbol must be non-blank");
        if (accountId == null || accountId.isBlank()) throw new IllegalArgumentException("accountId must be non-blank");
        if (quantity <= 0) throw new IllegalArgumentException("quantity must be > 0");
        Objects.requireNonNull(side, "side must not be null");
        Objects.requireNonNull(type, "type must not be null");
        if (type == OrderType.LIMIT && (limitPriceCents == null || limitPriceCents <= 0)) {
            throw new IllegalArgumentException("limitPriceCents must be > 0 for LIMIT orders");
        }
        if (type == OrderType.MARKET && limitPriceCents != null) {
            throw new IllegalArgumentException("limitPriceCents must be null for MARKET orders");
        }
        this.id = id;
        this.symbol = symbol;
        this.side = side;
        this.type = type;
        this.limitPriceCents = limitPriceCents;
        this.originalQuantity = quantity;
        this.remainingQuantity = quantity;
        this.accountId = accountId;
    }

    static Order limit(String symbol, OrderSide side, long priceCents, long qty, String accountId) {
        return new Order(UUID.randomUUID().toString(), symbol, side, OrderType.LIMIT, priceCents, qty, accountId);
    }

    static Order limit(String id, String symbol, OrderSide side, long priceCents, long qty, String accountId) {
        return new Order(id, symbol, side, OrderType.LIMIT, priceCents, qty, accountId);
    }

    static Order market(String symbol, OrderSide side, long qty, String accountId) {
        return new Order(UUID.randomUUID().toString(), symbol, side, OrderType.MARKET, null, qty, accountId);
    }

    static Order market(String id, String symbol, OrderSide side, long qty, String accountId) {
        return new Order(id, symbol, side, OrderType.MARKET, null, qty, accountId);
    }

    long getSequenceNumber() { return sequenceNumber; }
    long getRemainingQuantity() { return remainingQuantity; }
    long getFilledQuantity() { return originalQuantity - remainingQuantity; }
    OrderStatus getStatus() { return status; }
    boolean isReserved() { return reserved; }

    void assignSequenceNumber(long seq) { this.sequenceNumber = seq; }
    void decrementRemainingQuantity(long qty) { this.remainingQuantity -= qty; }
    void setStatus(OrderStatus status) { this.status = status; }
    void markReserved() { this.reserved = true; }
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
    long timestampNanos
) {}

record FillSettlement(
    Trade trade,
    boolean buyReserved,
    boolean sellReserved,
    long buyReleasePerShareCents
) {}

record MatchResult(
    List<Trade> trades,
    List<FillSettlement> settlements,
    long unusedBuyBudgetCents,
    long cancelledRemainderQty
) {}

record CancelOutcome(
    Order order,
    long cancelledRemainingQty
) {}

interface TickerObserver {
    void onTrade(Trade trade);
}

final class OrderBook {
    final String symbol;
    private final TreeMap<Long, LinkedHashSet<Order>> bids = new TreeMap<>(Comparator.reverseOrder());
    private final TreeMap<Long, LinkedHashSet<Order>> asks = new TreeMap<>();
    private final Map<String, Order> activeOrders = new HashMap<>();
    private final CopyOnWriteArrayList<TickerObserver> observers = new CopyOnWriteArrayList<>();
    private final SelfTradePrevention stpPolicy;
    private final AtomicLong sequenceGenerator = new AtomicLong(0);
    private final ReentrantLock lock = new ReentrantLock();
    private volatile long lastTradePriceCents = -1L;

    OrderBook(String symbol) {
        this(symbol, SelfTradePrevention.SKIP_SAME_ACCOUNT);
    }

    OrderBook(String symbol, SelfTradePrevention stpPolicy) {
        if (symbol == null || symbol.isBlank()) throw new IllegalArgumentException("symbol must be non-blank");
        this.symbol = symbol;
        this.stpPolicy = Objects.requireNonNull(stpPolicy);
    }

    void attach(TickerObserver o) { observers.add(Objects.requireNonNull(o)); }
    void detach(TickerObserver o) { observers.remove(o); }
    long getLastTradePriceCents() { return lastTradePriceCents; }

    long getBestBidPriceCents() {
        lock.lock();
        try { return bids.isEmpty() ? -1L : bids.firstKey(); }
        finally { lock.unlock(); }
    }

    long getBestAskPriceCents() {
        lock.lock();
        try { return asks.isEmpty() ? -1L : asks.firstKey(); }
        finally { lock.unlock(); }
    }

    int getActiveOrderCount() {
        lock.lock();
        try { return activeOrders.size(); }
        finally { lock.unlock(); }
    }

    int getBidLevelCount() {
        lock.lock();
        try { return bids.size(); }
        finally { lock.unlock(); }
    }

    int getAskLevelCount() {
        lock.lock();
        try { return asks.size(); }
        finally { lock.unlock(); }
    }

    void notifyObservers(List<Trade> trades) {
        for (Trade t : trades) {
            for (TickerObserver o : observers) {
                o.onTrade(t);
            }
        }
    }

    MatchResult submit(Order incoming) {
        return submit(incoming, Long.MAX_VALUE);
    }

    MatchResult submit(Order incoming, long buyCashBudgetCents) {
        Objects.requireNonNull(incoming, "order must not be null");
        if (!symbol.equals(incoming.symbol)) {
            throw new IllegalArgumentException("Order symbol " + incoming.symbol + " does not match book " + symbol);
        }
        if (buyCashBudgetCents < 0) {
            throw new IllegalArgumentException("buyCashBudgetCents must be >= 0");
        }
        lock.lock();
        try {
            incoming.assignSequenceNumber(sequenceGenerator.incrementAndGet());
            List<Trade> trades = new ArrayList<>();
            List<FillSettlement> settlements = new ArrayList<>();
            long remainingBudget = match(incoming, buyCashBudgetCents, trades, settlements);
            long cancelledRemainder = finalizeAfterMatching(incoming, trades);
            return new MatchResult(trades, settlements, remainingBudget, cancelledRemainder);
        } finally {
            lock.unlock();
        }
    }

    private long match(Order incoming, long buyCashBudgetCents,
                       List<Trade> trades, List<FillSettlement> settlements) {
        TreeMap<Long, LinkedHashSet<Order>> opposite = (incoming.side == OrderSide.BUY) ? asks : bids;
        long remainingBudget = buyCashBudgetCents;

        while (incoming.getRemainingQuantity() > 0) {
            Map.Entry<Long, LinkedHashSet<Order>> bestLevel = bestTradeableLevel(opposite, incoming);
            if (bestLevel == null) break;

            long tradePrice = bestLevel.getKey();
            LinkedHashSet<Order> queue = bestLevel.getValue();
            Order restingMatch = findFirstTradeableOrder(queue, incoming);

            long fillQty = Math.min(incoming.getRemainingQuantity(), restingMatch.getRemainingQuantity());
            if (incoming.side == OrderSide.BUY && incoming.type == OrderType.MARKET) {
                long affordable = remainingBudget / tradePrice;
                if (affordable <= 0) break;
                fillQty = Math.min(fillQty, affordable);
                remainingBudget -= Math.multiplyExact(tradePrice, fillQty);
            }

            Order buyRef = (incoming.side == OrderSide.BUY) ? incoming : restingMatch;
            Order sellRef = (incoming.side == OrderSide.BUY) ? restingMatch : incoming;

            Trade trade = new Trade(
                UUID.randomUUID().toString(), symbol,
                buyRef.id, sellRef.id, buyRef.accountId, sellRef.accountId,
                tradePrice, fillQty, System.nanoTime()
            );
            trades.add(trade);

            long buyReleasePerShare = (buyRef.type == OrderType.LIMIT) ? buyRef.limitPriceCents : tradePrice;
            settlements.add(new FillSettlement(trade, buyRef.isReserved(), sellRef.isReserved(), buyReleasePerShare));

            incoming.decrementRemainingQuantity(fillQty);
            restingMatch.decrementRemainingQuantity(fillQty);

            if (restingMatch.getRemainingQuantity() == 0) {
                restingMatch.setStatus(OrderStatus.FILLED);
                queue.remove(restingMatch);
                activeOrders.remove(restingMatch.id);
            } else {
                restingMatch.setStatus(OrderStatus.PARTIALLY_FILLED);
            }
            if (queue.isEmpty()) {
                opposite.remove(tradePrice);
            }

            lastTradePriceCents = tradePrice;
        }
        return remainingBudget;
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
            if (findFirstTradeableOrder(level.getValue(), incoming) != null) {
                return level;
            }
        }
        return null;
    }

    private Order findFirstTradeableOrder(LinkedHashSet<Order> queue, Order incoming) {
        for (Order o : queue) {
            if (!stpPolicy.shouldSkip(incoming, o)) return o;
        }
        return null;
    }

    private long finalizeAfterMatching(Order incoming, List<Trade> trades) {
        if (incoming.getRemainingQuantity() == 0) {
            incoming.setStatus(OrderStatus.FILLED);
            return 0L;
        }
        if (incoming.type == OrderType.MARKET) {
            incoming.setStatus(OrderStatus.CANCELLED);
            return incoming.getRemainingQuantity();
        }
        incoming.setStatus(trades.isEmpty() ? OrderStatus.OPEN : OrderStatus.PARTIALLY_FILLED);
        TreeMap<Long, LinkedHashSet<Order>> ownSide = (incoming.side == OrderSide.BUY) ? bids : asks;
        ownSide.computeIfAbsent(incoming.limitPriceCents, k -> new LinkedHashSet<>()).add(incoming);
        activeOrders.put(incoming.id, incoming);
        return 0L;
    }

    CancelOutcome cancel(String orderId) {
        if (orderId == null || orderId.isBlank()) return null;
        lock.lock();
        try {
            Order o = activeOrders.remove(orderId);
            if (o == null) return null;

            long remaining = o.getRemainingQuantity();
            o.setStatus(OrderStatus.CANCELLED);
            TreeMap<Long, LinkedHashSet<Order>> side = (o.side == OrderSide.BUY) ? bids : asks;
            LinkedHashSet<Order> level = side.get(o.limitPriceCents);
            if (level != null) {
                level.remove(o);
                if (level.isEmpty()) side.remove(o.limitPriceCents);
            }
            return new CancelOutcome(o, remaining);
        } finally {
            lock.unlock();
        }
    }
}

record PositionSnapshot(
    String symbol,
    long totalQuantity,
    long reservedQuantity,
    long availableQuantity,
    long averageCostCents,
    long totalCostBasisCents,
    long realizedPnlCents
) {}

final class Position {
    final String symbol;
    private long totalQuantity;
    private long reservedQuantity;
    private long totalCostBasisCents;
    private long realizedPnlCents;

    Position(String symbol) {
        this.symbol = symbol;
    }

    long totalQuantity() { return totalQuantity; }
    long reservedQuantity() { return reservedQuantity; }
    long availableQuantity() { return totalQuantity - reservedQuantity; }
    long realizedPnlCents() { return realizedPnlCents; }

    long averageCostCents() {
        if (totalQuantity == 0) return 0L;
        return (totalCostBasisCents + totalQuantity / 2) / totalQuantity;
    }

    void reserve(long qty) {
        if (qty <= 0 || availableQuantity() < qty) {
            throw new IllegalStateException("Insufficient available shares for " + symbol);
        }
        reservedQuantity = Math.addExact(reservedQuantity, qty);
    }

    void release(long qty) {
        if (qty <= 0 || reservedQuantity < qty) {
            throw new IllegalStateException("Cannot release more reserved shares than held for " + symbol);
        }
        reservedQuantity -= qty;
    }

    void applyBuy(long qty, long executionPriceCents) {
        if (qty <= 0 || executionPriceCents < 0) throw new IllegalArgumentException("Invalid buy fill");
        long cost = Math.multiplyExact(executionPriceCents, qty);
        totalQuantity = Math.addExact(totalQuantity, qty);
        totalCostBasisCents = Math.addExact(totalCostBasisCents, cost);
    }

    void applySell(long qty, long executionPriceCents) {
        if (qty <= 0 || executionPriceCents < 0) throw new IllegalArgumentException("Invalid sell fill");
        if (availableQuantity() < qty) {
            throw new IllegalStateException("Insufficient unreserved shares to sell for " + symbol);
        }
        long costRemoved = BigInteger.valueOf(totalCostBasisCents)
                .multiply(BigInteger.valueOf(qty))
                .divide(BigInteger.valueOf(totalQuantity))
                .longValueExact();
        long proceeds = Math.multiplyExact(executionPriceCents, qty);
        long pnl = Math.subtractExact(proceeds, costRemoved);
        totalCostBasisCents -= costRemoved;
        totalQuantity -= qty;
        realizedPnlCents = Math.addExact(realizedPnlCents, pnl);
    }

    PositionSnapshot snapshot() {
        return new PositionSnapshot(
            symbol, totalQuantity, reservedQuantity, availableQuantity(),
            averageCostCents(), totalCostBasisCents, realizedPnlCents
        );
    }
}

final class Portfolio {
    private final Map<String, Position> positions = new HashMap<>();

    Position getOrCreate(String symbol) {
        return positions.computeIfAbsent(symbol, Position::new);
    }

    Position get(String symbol) {
        return positions.get(symbol);
    }

    Map<String, PositionSnapshot> snapshotAll() {
        Map<String, PositionSnapshot> out = new LinkedHashMap<>();
        for (Map.Entry<String, Position> e : positions.entrySet()) {
            out.put(e.getKey(), e.getValue().snapshot());
        }
        return out;
    }
}

final class Account {
    final String id;
    private long cashCents;
    private long reservedCashCents;
    private final Portfolio portfolio = new Portfolio();
    private final ReentrantLock lock = new ReentrantLock();

    Account(String id, long initialCashCents) {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("accountId must be non-blank");
        if (initialCashCents < 0) throw new IllegalArgumentException("initialCashCents must be >= 0");
        this.id = id;
        this.cashCents = initialCashCents;
    }

    ReentrantLock getLock() { return lock; }

    long getCashCents() {
        lock.lock();
        try { return cashCents; } finally { lock.unlock(); }
    }

    long getReservedCashCents() {
        lock.lock();
        try { return reservedCashCents; } finally { lock.unlock(); }
    }

    long availableCash() {
        lock.lock();
        try { return cashCents - reservedCashCents; } finally { lock.unlock(); }
    }

    long getShares(String symbol) {
        lock.lock();
        try {
            Position p = portfolio.get(symbol);
            return p == null ? 0L : p.totalQuantity();
        } finally { lock.unlock(); }
    }

    long getReservedShares(String symbol) {
        lock.lock();
        try {
            Position p = portfolio.get(symbol);
            return p == null ? 0L : p.reservedQuantity();
        } finally { lock.unlock(); }
    }

    long availableShares(String symbol) {
        lock.lock();
        try {
            Position p = portfolio.get(symbol);
            return p == null ? 0L : p.availableQuantity();
        } finally { lock.unlock(); }
    }

    PositionSnapshot getPositionSnapshot(String symbol) {
        lock.lock();
        try {
            Position p = portfolio.get(symbol);
            return p == null ? new PositionSnapshot(symbol, 0L, 0L, 0L, 0L, 0L, 0L) : p.snapshot();
        } finally { lock.unlock(); }
    }

    void depositShares(String symbol, long qty, long costBasisPerShareCents) {
        if (symbol == null || symbol.isBlank()) throw new IllegalArgumentException("symbol must be non-blank");
        if (qty <= 0) throw new IllegalArgumentException("qty must be > 0");
        if (costBasisPerShareCents < 0) throw new IllegalArgumentException("costBasisPerShareCents must be >= 0");
        lock.lock();
        try {
            portfolio.getOrCreate(symbol).applyBuy(qty, costBasisPerShareCents);
        } finally { lock.unlock(); }
    }

    void debitCash(long amount) {
        requireLockHeld();
        if (amount < 0 || cashCents - reservedCashCents < amount) {
            throw new IllegalStateException("Insufficient unreserved cash in account " + id);
        }
        cashCents -= amount;
    }

    void creditCash(long amount) {
        requireLockHeld();
        if (amount < 0) throw new IllegalArgumentException("credit amount < 0");
        cashCents = Math.addExact(cashCents, amount);
    }

    void reserveCash(long amount) {
        requireLockHeld();
        if (amount <= 0 || cashCents - reservedCashCents < amount) {
            throw new IllegalStateException("Insufficient available cash in account " + id);
        }
        reservedCashCents = Math.addExact(reservedCashCents, amount);
    }

    void releaseCash(long amount) {
        requireLockHeld();
        if (amount < 0 || reservedCashCents < amount) {
            throw new IllegalStateException("Cannot release more reserved cash than locked in account " + id);
        }
        reservedCashCents -= amount;
    }

    void reserveShares(String symbol, long qty) {
        requireLockHeld();
        portfolio.getOrCreate(symbol).reserve(qty);
    }

    void releaseShares(String symbol, long qty) {
        requireLockHeld();
        portfolio.getOrCreate(symbol).release(qty);
    }

    void applyBuyFill(String symbol, long qty, long priceCents) {
        requireLockHeld();
        portfolio.getOrCreate(symbol).applyBuy(qty, priceCents);
    }

    void applySellFill(String symbol, long qty, long priceCents) {
        requireLockHeld();
        portfolio.getOrCreate(symbol).applySell(qty, priceCents);
    }

    private void requireLockHeld() {
        if (!lock.isHeldByCurrentThread()) {
            throw new IllegalStateException("Account " + id + " mutated without holding its lock");
        }
    }
}

final class AccountLockOrder {
    private AccountLockOrder() {}
    static void withBothLocked(Account a, Account b, Runnable action) {
        if (a == b) {
            a.getLock().lock();
            try { action.run(); } finally { a.getLock().unlock(); }
            return;
        }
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

    OrderBook getOrCreateBook(String symbol) {
        if (symbol == null || symbol.isBlank()) throw new IllegalArgumentException("symbol must be non-blank");
        return books.computeIfAbsent(symbol, OrderBook::new);
    }

    Optional<OrderBook> getBook(String symbol) {
        if (symbol == null || symbol.isBlank()) return Optional.empty();
        return Optional.ofNullable(books.get(symbol));
    }

    Account createAccount(String id, long initialCashCents) {
        Account a = new Account(id, initialCashCents);
        if (accounts.putIfAbsent(id, a) != null) {
            throw new IllegalArgumentException("Duplicate account: " + id);
        }
        return a;
    }

    Account getAccount(String id) {
        Account a = accounts.get(id);
        if (a == null) throw new IllegalArgumentException("Unknown account: " + id);
        return a;
    }

    List<Trade> submit(Order order) {
        Objects.requireNonNull(order, "order must not be null");
        Account account = getAccount(order.accountId);
        if (!seenOrderIds.add(order.id)) {
            throw new IllegalStateException("Duplicate order submission: " + order.id);
        }

        long reservedBuyBudget = reserveUpfront(order, account);
        OrderBook book = getOrCreateBook(order.symbol);
        MatchResult result;
        try {
            result = book.submit(order, reservedBuyBudget);
        } catch (RuntimeException ex) {
            releaseAfterFailure(order, account, reservedBuyBudget);
            throw ex;
        }

        for (FillSettlement s : result.settlements()) {
            settle(s);
        }
        if (order.type == OrderType.MARKET) {
            if (order.side == OrderSide.SELL && order.isReserved() && result.cancelledRemainderQty() > 0) {
                releaseShares(account, order.symbol, result.cancelledRemainderQty());
            } else if (order.side == OrderSide.BUY && order.isReserved() && result.unusedBuyBudgetCents() > 0) {
                releaseCash(account, result.unusedBuyBudgetCents());
            }
        }
        book.notifyObservers(result.trades());
        return result.trades();
    }

    private long reserveUpfront(Order order, Account account) {
        account.getLock().lock();
        try {
            if (order.side == OrderSide.SELL) {
                if (account.availableShares(order.symbol) < order.getRemainingQuantity()) {
                    throw new IllegalStateException("Insufficient available shares for " + order.symbol);
                }
                account.reserveShares(order.symbol, order.getRemainingQuantity());
                order.markReserved();
                return 0L;
            }
            if (order.type == OrderType.LIMIT) {
                long cost = Math.multiplyExact(order.limitPriceCents, order.getRemainingQuantity());
                if (account.availableCash() < cost) {
                    throw new IllegalStateException("Insufficient available cash");
                }
                account.reserveCash(cost);
                order.markReserved();
                return cost;
            }
            // MARKET BUY: reserve current available buying power as an upper cap for this synchronous IOC call
            long avail = account.availableCash();
            if (avail <= 0) {
                throw new IllegalStateException("Insufficient available cash for MARKET BUY");
            }
            account.reserveCash(avail);
            order.markReserved();
            return avail;
        } finally {
            account.getLock().unlock();
        }
    }

    private void settle(FillSettlement s) {
        Trade t = s.trade();
        Account buyer = getAccount(t.buyAccountId());
        Account seller = getAccount(t.sellAccountId());
        long tradeTotal = Math.multiplyExact(t.priceCents(), t.quantity());

        AccountLockOrder.withBothLocked(buyer, seller, () -> {
            if (s.buyReserved()) {
                buyer.releaseCash(Math.multiplyExact(s.buyReleasePerShareCents(), t.quantity()));
            }
            buyer.debitCash(tradeTotal);
            buyer.applyBuyFill(t.symbol(), t.quantity(), t.priceCents());

            if (s.sellReserved()) {
                seller.releaseShares(t.symbol(), t.quantity());
            }
            seller.creditCash(tradeTotal);
            seller.applySellFill(t.symbol(), t.quantity(), t.priceCents());
        });
    }

    boolean cancel(String symbol, String orderId) {
        if (symbol == null || symbol.isBlank() || orderId == null || orderId.isBlank()) {
            return false;
        }
        OrderBook book = books.get(symbol);
        if (book == null) return false;

        CancelOutcome outcome = book.cancel(orderId);
        if (outcome == null) return false;

        Order cancelled = outcome.order();
        long qty = outcome.cancelledRemainingQty();
        if (!cancelled.isReserved() || qty <= 0) return true;

        Account account = getAccount(cancelled.accountId);
        if (cancelled.side == OrderSide.SELL) {
            releaseShares(account, cancelled.symbol, qty);
        } else if (cancelled.limitPriceCents != null) {
            releaseCash(account, Math.multiplyExact(cancelled.limitPriceCents, qty));
        }
        return true;
    }

    private void releaseAfterFailure(Order order, Account account, long reservedBuyBudget) {
        if (!order.isReserved()) return;
        if (order.side == OrderSide.SELL) {
            releaseShares(account, order.symbol, order.getRemainingQuantity());
        } else if (reservedBuyBudget > 0) {
            releaseCash(account, reservedBuyBudget);
        }
    }

    private void releaseCash(Account account, long amount) {
        account.getLock().lock();
        try { account.releaseCash(amount); } finally { account.getLock().unlock(); }
    }

    private void releaseShares(Account account, String symbol, long qty) {
        account.getLock().lock();
        try { account.releaseShares(symbol, qty); } finally { account.getLock().unlock(); }
    }
}

interface OrderCommand {
    List<Trade> execute();
}

final class PlaceOrderCommand implements OrderCommand {
    private final Exchange exchange;
    private final Order order;
    PlaceOrderCommand(Exchange exchange, Order order) {
        this.exchange = Objects.requireNonNull(exchange);
        this.order = Objects.requireNonNull(order);
    }
    @Override public List<Trade> execute() { return exchange.submit(order); }
    String orderId() { return order.id; }
}

final class CancelOrderCommand implements OrderCommand {
    private final Exchange exchange;
    private final String symbol;
    private final String orderId;
    CancelOrderCommand(Exchange exchange, String symbol, String orderId) {
        this.exchange = Objects.requireNonNull(exchange);
        this.symbol = Objects.requireNonNull(symbol);
        this.orderId = Objects.requireNonNull(orderId);
    }
    @Override public List<Trade> execute() { exchange.cancel(symbol, orderId); return List.of(); }
}
