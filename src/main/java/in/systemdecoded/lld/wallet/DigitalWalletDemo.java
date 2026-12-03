package in.systemdecoded.lld.wallet;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.stream.IntStream;

enum EntryType { DEBIT, CREDIT }

record LedgerEntry(
        String transactionId,
        EntryType type,
        long amountCents,
        Currency currency,
        String counterpartyWalletId,
        String compensatingForTxId,
        long timestampMillis) {
    LedgerEntry {
        if (transactionId == null || transactionId.isBlank()) {
            throw new IllegalArgumentException("transactionId must be non-blank");
        }
        Objects.requireNonNull(type, "type must not be null");
        if (amountCents <= 0) {
            throw new IllegalArgumentException("amountCents must be positive: " + amountCents);
        }
        Objects.requireNonNull(currency, "currency must not be null");
        if (counterpartyWalletId == null || counterpartyWalletId.isBlank()) {
            throw new IllegalArgumentException("counterpartyWalletId must be non-blank");
        }
        if (compensatingForTxId != null && compensatingForTxId.isBlank()) {
            throw new IllegalArgumentException("compensatingForTxId must not be blank when provided");
        }
    }

    static LedgerEntry debit(String txId, long amountCents, Currency currency,
                             String counterpartyId, String compensatingForTxId) {
        return new LedgerEntry(txId, EntryType.DEBIT, amountCents, currency,
                counterpartyId, compensatingForTxId, System.currentTimeMillis());
    }

    static LedgerEntry credit(String txId, long amountCents, Currency currency,
                              String counterpartyId, String compensatingForTxId) {
        return new LedgerEntry(txId, EntryType.CREDIT, amountCents, currency,
                counterpartyId, compensatingForTxId, System.currentTimeMillis());
    }
}

record TransferLeg(String fromWalletId, String toWalletId, long amountCents, Currency currency) {
    TransferLeg {
        if (fromWalletId == null || fromWalletId.isBlank()) {
            throw new IllegalArgumentException("fromWalletId must be non-blank");
        }
        if (toWalletId == null || toWalletId.isBlank()) {
            throw new IllegalArgumentException("toWalletId must be non-blank");
        }
        if (amountCents <= 0) {
            throw new IllegalArgumentException("Leg amount must be positive: " + amountCents);
        }
        if (fromWalletId.equals(toWalletId)) {
            throw new IllegalArgumentException("Self-transfer not permitted: " + fromWalletId);
        }
        Objects.requireNonNull(currency, "currency must not be null");
    }
}

record TransferResult(Status status, String transactionId, String message) {
    enum Status { SUCCESS, PENDING, FAILURE }

    static TransferResult success(String txId) { return new TransferResult(Status.SUCCESS, txId, "OK"); }
    static TransferResult pending(String msg) { return new TransferResult(Status.PENDING, null, msg); }
    static TransferResult failure(String msg) { return new TransferResult(Status.FAILURE, null, msg); }
}

final class Wallet {
    final String id;
    final Currency currency;
    final boolean allowNegative; // true ONLY for external clearing/contra accounts
    final long initialBalanceCents;
    private final ReentrantLock lock = new ReentrantLock();
    private volatile long balanceCents;
    // Append-only concurrent deque avoids copying O(N) history while holding transfer lock
    private final ConcurrentLinkedDeque<LedgerEntry> entries = new ConcurrentLinkedDeque<>();

    Wallet(String id, Currency currency, long initialBalanceCents, boolean allowNegative) {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("Wallet id must be non-blank");
        }
        if (!allowNegative && initialBalanceCents < 0) {
            throw new IllegalArgumentException("Initial balance cannot be negative");
        }
        this.id = id;
        this.currency = Objects.requireNonNull(currency, "currency must not be null");
        this.initialBalanceCents = initialBalanceCents;
        this.balanceCents = initialBalanceCents;
        this.allowNegative = allowNegative;
    }

    // Package-private: only WalletService can acquire locks
    void lock() { lock.lock(); }
    void unlock() { lock.unlock(); }

    public long getBalanceCents() { return balanceCents; }

    void applyDeltaLocked(long deltaCents, LedgerEntry entry) {
        if (!lock.isHeldByCurrentThread()) {
            throw new IllegalStateException("Mutation without holding lock on wallet " + id);
        }
        if (deltaCents == 0) {
            throw new IllegalArgumentException("Delta must be non-zero");
        }
        Objects.requireNonNull(entry, "entry must not be null");
        long next = Math.addExact(balanceCents, deltaCents);
        if (!allowNegative && next < 0) {
            throw new IllegalStateException("Overdraft on wallet " + id);
        }
        balanceCents = next;
        entries.addLast(entry);
    }

    // Non-blocking paginated read (most recent first) — never stalls concurrent transfers
    public List<LedgerEntry> getRecentStatement(int limit) {
        if (limit < 0) {
            throw new IllegalArgumentException("Statement limit must be non-negative: " + limit);
        }
        if (limit == 0) {
            return List.of();
        }
        List<LedgerEntry> result = new ArrayList<>(Math.min(limit, 100));
        Iterator<LedgerEntry> it = entries.descendingIterator();
        while (it.hasNext() && result.size() < limit) {
            result.add(it.next());
        }
        return Collections.unmodifiableList(result);
    }

    public List<LedgerEntry> getAllEntriesSnapshot() {
        return List.copyOf(entries);
    }
}

final class IdempotencyStore {
    public enum Status { IN_PROGRESS, COMPLETED }

    public record Record(
            Status status,
            String fingerprint,
            TransferResult result,
            long expiresAtNanos) {
        boolean isExpired(long nowNanos) { return (nowNanos - expiresAtNanos) >= 0L; }
    }

    private final ConcurrentHashMap<String, Record> store = new ConcurrentHashMap<>();
    private final long inProgressLeaseNanos;
    private final long completedTtlNanos;
    private final LongSupplier monoClockNanos;

    public IdempotencyStore(Duration inProgressLease, Duration completedTtl, LongSupplier monoClockNanos) {
        Objects.requireNonNull(inProgressLease, "inProgressLease must not be null");
        Objects.requireNonNull(completedTtl, "completedTtl must not be null");
        if (inProgressLease.isNegative() || inProgressLease.isZero()) {
            throw new IllegalArgumentException("inProgressLease must be positive");
        }
        if (completedTtl.isNegative() || completedTtl.isZero()) {
            throw new IllegalArgumentException("completedTtl must be positive");
        }
        this.inProgressLeaseNanos = inProgressLease.toNanos();
        this.completedTtlNanos = completedTtl.toNanos();
        this.monoClockNanos = Objects.requireNonNull(monoClockNanos, "monoClockNanos must not be null");
    }

    // Returns empty if caller now owns the key; returns existing Record if duplicate/in-flight
    public Optional<Record> reserve(String key, String fingerprint) {
        requireNonBlank(key, "idempotencyKey");
        requireNonBlank(fingerprint, "fingerprint");
        long now = monoClockNanos.getAsLong();
        Record[] existingHolder = new Record[1];

        store.compute(key, (k, curr) -> {
            if (curr != null && !curr.isExpired(now)) {
                if (!curr.fingerprint().equals(fingerprint)) {
                    throw new IllegalArgumentException("Idempotency key reused with different parameters");
                }
                existingHolder[0] = curr;
                return curr;
            }
            return new Record(Status.IN_PROGRESS, fingerprint, null, now + inProgressLeaseNanos);
        });
        return Optional.ofNullable(existingHolder[0]);
    }

    public void complete(String key, String fingerprint, TransferResult result) {
        requireNonBlank(key, "idempotencyKey");
        requireNonBlank(fingerprint, "fingerprint");
        Objects.requireNonNull(result, "result must not be null");
        long now = monoClockNanos.getAsLong();
        store.compute(key, (k, curr) -> {
            if (curr != null && !curr.isExpired(now) && !curr.fingerprint().equals(fingerprint)) {
                throw new IllegalStateException("Cannot complete key owned by a different fingerprint");
            }
            return new Record(Status.COMPLETED, fingerprint, result, now + completedTtlNanos);
        });
    }

    public void releaseOnTransientError(String key, String fingerprint) {
        requireNonBlank(key, "idempotencyKey");
        requireNonBlank(fingerprint, "fingerprint");
        store.computeIfPresent(key, (k, curr) ->
                (curr.status() == Status.IN_PROGRESS && curr.fingerprint().equals(fingerprint))
                        ? null : curr);
    }

    public int purgeExpired() {
        long now = monoClockNanos.getAsLong();
        int removed = 0;
        for (Map.Entry<String, Record> e : store.entrySet()) {
            if (e.getValue().isExpired(now) && store.remove(e.getKey(), e.getValue())) {
                removed++;
            }
        }
        return removed;
    }

    private static void requireNonBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must be non-blank");
        }
    }
}

class PaymentDeclinedException extends RuntimeException {
    PaymentDeclinedException(String msg) { super(msg); }
}

abstract class PaymentMethod {
    final String loadMoney(WalletService service, String targetWalletId,
                           long amountCents, Currency currency, String idempotencyKey) {
        Objects.requireNonNull(service, "service must not be null");
        Objects.requireNonNull(currency, "currency must not be null");
        if (targetWalletId == null || targetWalletId.isBlank()) {
            throw new IllegalArgumentException("targetWalletId must be non-blank");
        }
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            throw new IllegalArgumentException("idempotencyKey must be non-blank");
        }
        validateAmount(amountCents);
        Wallet target = service.getWallet(targetWalletId);
        if (!target.currency.equals(currency)) {
            throw new IllegalArgumentException("Currency mismatch for wallet " + targetWalletId);
        }

        String externalRef = authorizeWithProvider(amountCents);
        if (externalRef == null || externalRef.isBlank()) {
            throw new PaymentDeclinedException("Authorization declined by " + providerName());
        }
        String contraId = "EXTERNAL:" + providerName() + ":" + currency.getCurrencyCode();
        service.getOrCreateContraWallet(contraId, currency);
        TransferResult res = service.transfer(contraId, targetWalletId, amountCents, currency, idempotencyKey);
        if (res.status() != TransferResult.Status.SUCCESS) {
            throw new IllegalStateException("Load failed: " + res.message());
        }
        return externalRef;
    }

    protected void validateAmount(long amountCents) {
        if (amountCents <= 0) throw new IllegalArgumentException("Amount must be positive");
    }

    protected abstract String authorizeWithProvider(long amountCents);
    protected abstract String providerName();
}

class UpiPaymentMethod extends PaymentMethod {
    @Override protected String authorizeWithProvider(long amountCents) { return "UPI-" + UUID.randomUUID(); }
    @Override protected String providerName() { return "UPI"; }
}

class CreditCardPaymentMethod extends PaymentMethod {
    private static final long MAX_LOAD_CENTS = 500_000_00L;

    @Override
    protected void validateAmount(long amountCents) {
        super.validateAmount(amountCents);
        if (amountCents > MAX_LOAD_CENTS) {
            throw new IllegalArgumentException("Credit card loads capped at " + MAX_LOAD_CENTS + " cents");
        }
    }

    @Override protected String authorizeWithProvider(long amountCents) { return "CC-" + UUID.randomUUID(); }
    @Override protected String providerName() { return "CREDIT_CARD"; }
}

class NetbankingPaymentMethod extends PaymentMethod {
    @Override protected String authorizeWithProvider(long amountCents) { return "NB-" + UUID.randomUUID(); }
    @Override protected String providerName() { return "NETBANKING"; }
}

final class WalletService {
    private final ConcurrentHashMap<String, Wallet> wallets = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, List<TransferLeg>> committedTxLegs = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, TransferResult> reversalResults = new ConcurrentHashMap<>();
    private final IdempotencyStore idempotencyStore;

    public WalletService(IdempotencyStore idempotencyStore) {
        this.idempotencyStore = Objects.requireNonNull(idempotencyStore, "idempotencyStore must not be null");
    }

    public Wallet createWallet(String id, Currency currency, long initialBalanceCents) {
        Wallet fresh = new Wallet(id, currency, initialBalanceCents, false);
        if (wallets.putIfAbsent(id, fresh) != null) {
            throw new IllegalStateException("Wallet already exists: " + id);
        }
        return fresh;
    }

    Wallet getOrCreateContraWallet(String id, Currency currency) {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("Contra wallet id must be non-blank");
        }
        Objects.requireNonNull(currency, "currency must not be null");
        return wallets.computeIfAbsent(id, k -> new Wallet(k, currency, 0L, true));
    }

    public Wallet getWallet(String id) {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("Wallet id must be non-blank");
        }
        Wallet w = wallets.get(id);
        if (w == null) throw new IllegalArgumentException("Unknown wallet: " + id);
        return w;
    }

    public TransferResult transfer(String fromWalletId, String toWalletId,
                                   long amountCents, Currency currency, String idempotencyKey) {
        return executeBatchTransfer(
                List.of(new TransferLeg(fromWalletId, toWalletId, amountCents, currency)),
                idempotencyKey);
    }

    public TransferResult executeBatchTransfer(List<TransferLeg> legs, String idempotencyKey) {
        Objects.requireNonNull(legs, "legs must not be null");
        if (legs.isEmpty()) throw new IllegalArgumentException("Batch must contain at least one leg");
        for (TransferLeg leg : legs) {
            Objects.requireNonNull(leg, "Batch leg must not be null");
        }
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            throw new IllegalArgumentException("idempotencyKey must be non-blank");
        }
        String fingerprint = fingerprintLegs(legs);

        Optional<IdempotencyStore.Record> existing = idempotencyStore.reserve(idempotencyKey, fingerprint);
        if (existing.isPresent()) {
            IdempotencyStore.Record rec = existing.get();
            if (rec.status() == IdempotencyStore.Status.IN_PROGRESS) {
                return TransferResult.pending("Transfer already in progress for key " + idempotencyKey);
            }
            return rec.result();
        }

        try {
            List<Wallet> lockedWallets = resolveSortedDistinctWallets(legs);
            for (Wallet w : lockedWallets) w.lock();
            try {
                // Phase 1: VALIDATE ALL legs against projected balances — write NOTHING yet
                Map<String, Long> projected = new HashMap<>(lockedWallets.size() * 2);
                for (Wallet w : lockedWallets) projected.put(w.id, w.getBalanceCents());

                for (TransferLeg leg : legs) {
                    Wallet from = wallets.get(leg.fromWalletId());
                    Wallet to = wallets.get(leg.toWalletId());
                    if (!from.currency.equals(leg.currency()) || !to.currency.equals(leg.currency())) {
                        TransferResult fail = TransferResult.failure("Currency mismatch");
                        idempotencyStore.complete(idempotencyKey, fingerprint, fail);
                        return fail;
                    }
                    long fromProj = projected.get(from.id);
                    if (!from.allowNegative && fromProj < leg.amountCents()) {
                        TransferResult fail = TransferResult.failure("Insufficient funds in wallet " + from.id);
                        idempotencyStore.complete(idempotencyKey, fingerprint, fail);
                        return fail;
                    }
                    projected.put(from.id, Math.subtractExact(fromProj, leg.amountCents()));
                    projected.put(to.id, Math.addExact(projected.get(to.id), leg.amountCents()));
                }

                // Phase 2: APPLY ALL legs atomically under held locks
                String txId = UUID.randomUUID().toString();
                for (TransferLeg leg : legs) {
                    Wallet from = wallets.get(leg.fromWalletId());
                    Wallet to = wallets.get(leg.toWalletId());
                    from.applyDeltaLocked(-leg.amountCents(),
                            LedgerEntry.debit(txId, leg.amountCents(), leg.currency(), to.id, null));
                    to.applyDeltaLocked(+leg.amountCents(),
                            LedgerEntry.credit(txId, leg.amountCents(), leg.currency(), from.id, null));
                }
                committedTxLegs.put(txId, List.copyOf(legs));
                TransferResult ok = TransferResult.success(txId);
                idempotencyStore.complete(idempotencyKey, fingerprint, ok);
                return ok;
            } finally {
                for (int i = lockedWallets.size() - 1; i >= 0; i--) lockedWallets.get(i).unlock();
            }
        } catch (RuntimeException transientErr) {
            idempotencyStore.releaseOnTransientError(idempotencyKey, fingerprint);
            throw transientErr;
        }
    }

    public TransferResult reverseTransaction(String originalTxId, String reason) {
        if (originalTxId == null || originalTxId.isBlank()) {
            throw new IllegalArgumentException("originalTxId must be non-blank");
        }
        if (reason == null || reason.isBlank()) {
            throw new IllegalArgumentException("Reversal reason must be non-blank");
        }
        List<TransferLeg> originalLegs = committedTxLegs.get(originalTxId);
        if (originalLegs == null) {
            throw new IllegalArgumentException("Unknown transaction: " + originalTxId);
        }

        List<Wallet> lockedWallets = resolveSortedDistinctWallets(originalLegs);
        for (Wallet w : lockedWallets) w.lock();
        try {
            TransferResult alreadyReversed = reversalResults.get(originalTxId);
            if (alreadyReversed != null) {
                return alreadyReversed;
            }

            Map<String, Long> projected = new HashMap<>(lockedWallets.size() * 2);
            for (Wallet w : lockedWallets) projected.put(w.id, w.getBalanceCents());

            for (TransferLeg leg : originalLegs) {
                Wallet origTo = wallets.get(leg.toWalletId());
                long recipientProj = projected.get(origTo.id);
                if (!origTo.allowNegative && recipientProj < leg.amountCents()) {
                    return TransferResult.failure(
                            "Recipient " + origTo.id + " has insufficient funds for reversal");
                }
                projected.put(origTo.id, Math.subtractExact(recipientProj, leg.amountCents()));
                projected.put(leg.fromWalletId(),
                        Math.addExact(projected.get(leg.fromWalletId()), leg.amountCents()));
            }

            String reversalTxId = UUID.randomUUID().toString();
            for (TransferLeg leg : originalLegs) {
                Wallet origFrom = wallets.get(leg.fromWalletId());
                Wallet origTo = wallets.get(leg.toWalletId());
                origTo.applyDeltaLocked(-leg.amountCents(),
                        LedgerEntry.debit(reversalTxId, leg.amountCents(), leg.currency(), origFrom.id, originalTxId));
                origFrom.applyDeltaLocked(+leg.amountCents(),
                        LedgerEntry.credit(reversalTxId, leg.amountCents(), leg.currency(), origTo.id, originalTxId));
            }
            TransferResult result = new TransferResult(
                    TransferResult.Status.SUCCESS, reversalTxId, "Reversed (" + reason + ")");
            reversalResults.put(originalTxId, result);
            return result;
        } finally {
            for (int i = lockedWallets.size() - 1; i >= 0; i--) lockedWallets.get(i).unlock();
        }
    }

    // Atomic drain: reads exact shard balance UNDER canonical lock (zero TOCTOU race)
    void drainAllLocked(String fromWalletId, String toWalletId) {
        if (fromWalletId == null || fromWalletId.isBlank() || toWalletId == null || toWalletId.isBlank()) {
            throw new IllegalArgumentException("Wallet IDs must be non-blank");
        }
        if (fromWalletId.equals(toWalletId)) {
            throw new IllegalArgumentException("Cannot drain wallet into itself: " + fromWalletId);
        }
        Wallet from = getWallet(fromWalletId);
        Wallet to = getWallet(toWalletId);
        if (!from.currency.equals(to.currency)) {
            throw new IllegalArgumentException("Currency mismatch during drain");
        }
        Wallet first = from.id.compareTo(to.id) < 0 ? from : to;
        Wallet second = (first == from) ? to : from;
        first.lock();
        try {
            second.lock();
            try {
                long amount = from.getBalanceCents();
                if (amount <= 0) return;
                String txId = UUID.randomUUID().toString();
                from.applyDeltaLocked(-amount, LedgerEntry.debit(txId, amount, from.currency, to.id, null));
                to.applyDeltaLocked(+amount, LedgerEntry.credit(txId, amount, to.currency, from.id, null));
            } finally {
                second.unlock();
            }
        } finally {
            first.unlock();
        }
    }

    long totalSystemBalanceCents(Currency currency) {
        Objects.requireNonNull(currency, "currency must not be null");
        long total = 0L;
        for (Wallet w : wallets.values()) {
            if (w.currency.equals(currency)) {
                total = Math.addExact(total, w.getBalanceCents());
            }
        }
        return total;
    }

    // Verifies both per-wallet ledger reconciliation and global sum(CREDITS) - sum(DEBITS) == 0
    long verifyDoubleEntryZeroSumCents(Currency currency) {
        Objects.requireNonNull(currency, "currency must not be null");
        long globalNetEntries = 0L;
        for (Wallet w : wallets.values()) {
            if (!w.currency.equals(currency)) continue;
            long netWalletDelta = 0L;
            for (LedgerEntry entry : w.getAllEntriesSnapshot()) {
                if (entry.type() == EntryType.CREDIT) {
                    netWalletDelta = Math.addExact(netWalletDelta, entry.amountCents());
                    globalNetEntries = Math.addExact(globalNetEntries, entry.amountCents());
                } else {
                    netWalletDelta = Math.subtractExact(netWalletDelta, entry.amountCents());
                    globalNetEntries = Math.subtractExact(globalNetEntries, entry.amountCents());
                }
            }
            long expectedBalance = Math.addExact(w.initialBalanceCents, netWalletDelta);
            if (expectedBalance != w.getBalanceCents()) {
                throw new IllegalStateException("Ledger mismatch on wallet " + w.id);
            }
        }
        if (globalNetEntries != 0L) {
            throw new IllegalStateException("Double-entry imbalance: " + globalNetEntries);
        }
        return globalNetEntries;
    }

    private List<Wallet> resolveSortedDistinctWallets(List<TransferLeg> legs) {
        TreeMap<String, Wallet> sorted = new TreeMap<>();
        for (TransferLeg leg : legs) {
            sorted.put(leg.fromWalletId(), getWallet(leg.fromWalletId()));
            sorted.put(leg.toWalletId(), getWallet(leg.toWalletId()));
        }
        return new ArrayList<>(sorted.values());
    }

    private static String fingerprintLegs(List<TransferLeg> legs) {
        StringBuilder sb = new StringBuilder();
        for (TransferLeg l : legs) {
            appendLengthPrefixed(sb, l.fromWalletId());
            appendLengthPrefixed(sb, l.toWalletId());
            sb.append(l.amountCents()).append(':');
            appendLengthPrefixed(sb, l.currency().getCurrencyCode());
            sb.append(';');
        }
        return sb.toString();
    }

    private static void appendLengthPrefixed(StringBuilder sb, String value) {
        sb.append(value.length()).append(':').append(value).append('|');
    }
}

final class ShardedMerchantWallet implements AutoCloseable {
    private final List<Wallet> shards;
    private final Wallet settlementWallet;
    private final WalletService walletService;
    private final ScheduledExecutorService sweeper;

    public ShardedMerchantWallet(
            String merchantId, Currency currency, int shardCount, WalletService walletService) {
        if (merchantId == null || merchantId.isBlank()) {
            throw new IllegalArgumentException("merchantId must be non-blank");
        }
        if (shardCount <= 0) {
            throw new IllegalArgumentException("shardCount must be positive: " + shardCount);
        }
        Objects.requireNonNull(currency, "currency must not be null");
        this.walletService = Objects.requireNonNull(walletService, "walletService must not be null");
        this.settlementWallet = walletService.createWallet(merchantId, currency, 0L);
        this.shards = IntStream.range(0, shardCount)
                .mapToObj(i -> walletService.createWallet(merchantId + "#shard-" + i, currency, 0L))
                .toList();
        this.sweeper = Executors.newSingleThreadScheduledExecutor(
                Thread.ofVirtual().name("wallet-sweeper-", 0).factory());
        this.sweeper.scheduleAtFixedRate(this::sweepAllShardsSafely, 1, 1, TimeUnit.MINUTES);
    }

    public String pickCreditShardId(String payerWalletId) {
        if (payerWalletId == null || payerWalletId.isBlank()) {
            throw new IllegalArgumentException("payerWalletId must be non-blank");
        }
        int idx = Math.floorMod(payerWalletId.hashCode(), shards.size());
        return shards.get(idx).id;
    }

    public long totalMerchantBalanceCents() {
        long total = settlementWallet.getBalanceCents();
        for (Wallet shard : shards) {
            total = Math.addExact(total, shard.getBalanceCents());
        }
        return total;
    }

    void sweepAllShardsSafely() {
        for (Wallet shard : shards) {
            try {
                walletService.drainAllLocked(shard.id, settlementWallet.id);
            } catch (RuntimeException ex) {
                // Log/metric alert in production — keep scheduled sweeper alive across transient failures
            }
        }
    }

    @Override
    public void close() {
        sweeper.shutdownNow();
    }
}
