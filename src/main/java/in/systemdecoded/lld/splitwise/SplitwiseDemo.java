package in.systemdecoded.lld.splitwise;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.locks.ReentrantReadWriteLock;

record User(String id, String name) {
    User {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(name, "name");
    }
    @Override public boolean equals(Object o) { return o instanceof User u && id.equals(u.id); }
    @Override public int hashCode() { return id.hashCode(); }
}

// 1. Cycle-safe, deduplicated Composite
interface ExpenseParticipant {
    void collectMembers(Set<User> out, Set<Group> visited);

    default List<User> resolveMembers() {
        Set<User> unique = new LinkedHashSet<>(); // Preserves deterministic order
        collectMembers(unique, new HashSet<>());
        return List.copyOf(unique);
    }
}

final class Individual implements ExpenseParticipant {
    private final User user;
    Individual(User user) { this.user = Objects.requireNonNull(user); }

    @Override
    public void collectMembers(Set<User> out, Set<Group> visited) {
        out.add(user);
    }
}

final class Group implements ExpenseParticipant {
    final String name;
    private final List<ExpenseParticipant> members = new ArrayList<>();

    Group(String name) { this.name = Objects.requireNonNull(name); }
    void add(ExpenseParticipant p) { members.add(Objects.requireNonNull(p)); }

    @Override
    public void collectMembers(Set<User> out, Set<Group> visited) {
        if (!visited.add(this)) return; // Breaks cycles cleanly
        for (ExpenseParticipant p : members) {
            p.collectMembers(out, visited);
        }
    }
}

interface SplitStrategy {
    Map<User, Long> computeShares(long totalCents, List<User> participants);
}

final class EqualSplitStrategy implements SplitStrategy {
    @Override
    public Map<User, Long> computeShares(long totalCents, List<User> participants) {
        int n = participants.size();
        if (n == 0) throw new IllegalArgumentException("At least one participant required");
        if (totalCents < 0) throw new IllegalArgumentException("Negative total: " + totalCents);

        long base = totalCents / n;
        long remainder = totalCents % n;
        Map<User, Long> shares = new HashMap<>(n);
        for (int i = 0; i < n; i++) {
            shares.put(participants.get(i), base + (i < remainder ? 1 : 0));
        }
        return shares;
    }
}

final class ExactSplitStrategy implements SplitStrategy {
    private final Map<User, Long> exactCents;
    ExactSplitStrategy(Map<User, Long> exactCents) { this.exactCents = Map.copyOf(exactCents); }

    @Override
    public Map<User, Long> computeShares(long totalCents, List<User> participants) {
        if (participants.isEmpty()) throw new IllegalArgumentException("At least one participant required");
        if (totalCents < 0) throw new IllegalArgumentException("Negative total: " + totalCents);
        if (exactCents.size() != participants.size()) {
            throw new IllegalArgumentException("Exact amounts must match participants 1-to-1");
        }

        long sum = 0;
        Map<User, Long> shares = new HashMap<>(participants.size());
        for (User u : participants) {
            Long amt = exactCents.get(u);
            if (amt == null || amt < 0) {
                throw new IllegalArgumentException("Invalid exact amount for " + u);
            }
            sum = Math.addExact(sum, amt);
            shares.put(u, amt);
        }
        if (sum != totalCents) {
            throw new IllegalArgumentException("Exact sum " + sum + " != total " + totalCents);
        }
        return shares;
    }
}

// 2. Integer basis points (10_000 = 100.00%): zero floating-point drift, rejects negatives & stray keys
final class PercentageSplitStrategy implements SplitStrategy {
    private static final int TOTAL_BPS = 10_000;
    private final Map<User, Integer> basisPoints;

    PercentageSplitStrategy(Map<User, Integer> basisPoints) {
        this.basisPoints = Map.copyOf(basisPoints);
    }

    @Override
    public Map<User, Long> computeShares(long totalCents, List<User> participants) {
        if (participants.isEmpty()) throw new IllegalArgumentException("At least one participant required");
        if (totalCents < 0) throw new IllegalArgumentException("Negative total: " + totalCents);
        if (basisPoints.size() != participants.size()) {
            throw new IllegalArgumentException("Basis points must match participants 1-to-1");
        }

        int bpsSum = 0;
        for (User u : participants) {
            Integer bps = basisPoints.get(u);
            if (bps == null || bps < 0) {
                throw new IllegalArgumentException("Invalid basis points for " + u);
            }
            bpsSum += bps;
        }
        if (bpsSum != TOTAL_BPS) {
            throw new IllegalArgumentException("Basis points sum to " + bpsSum + ", expected " + TOTAL_BPS);
        }

        Map<User, Long> shares = new HashMap<>(participants.size());
        Map<User, Long> remainderLosses = new HashMap<>(participants.size());
        long allocated = 0;

        for (User u : participants) {
            long numerator = Math.multiplyExact(totalCents, basisPoints.get(u));
            long floor = numerator / TOTAL_BPS;
            shares.put(u, floor);
            remainderLosses.put(u, numerator % TOTAL_BPS); // Exact integer remainder
            allocated += floor;
        }

        long leftover = totalCents - allocated;
        List<User> byLossDesc = new ArrayList<>(participants);
        byLossDesc.sort((a, b) -> Long.compare(remainderLosses.get(b), remainderLosses.get(a)));
        for (int i = 0; i < leftover; i++) {
            User u = byLossDesc.get(i);
            shares.put(u, shares.get(u) + 1);
        }
        return shares;
    }
}

final class Expense {
    final String id; // Acts as idempotency key
    final String description;
    final long amountCents;
    final User paidBy;
    final Map<User, Long> shares;

    Expense(String id, String description, long amountCents, User paidBy,
            ExpenseParticipant participants, SplitStrategy strategy) {
        this.id = Objects.requireNonNull(id, "id");
        this.description = Objects.requireNonNull(description, "description");
        this.paidBy = Objects.requireNonNull(paidBy, "paidBy");
        this.amountCents = amountCents;

        List<User> resolved = participants.resolveMembers();
        Map<User, Long> computed = strategy.computeShares(amountCents, resolved);
        long sum = 0;
        for (long v : computed.values()) sum = Math.addExact(sum, v);
        if (sum != amountCents) {
            throw new IllegalStateException("Split shares (" + sum + ") != total (" + amountCents + ")");
        }
        this.shares = Map.copyOf(computed);
    }
}

record Settlement(User from, User to, long amountCents) {
    Settlement {
        Objects.requireNonNull(from, "from");
        Objects.requireNonNull(to, "to");
        if (from.equals(to)) throw new IllegalArgumentException("Cannot settle with self");
        if (amountCents <= 0) throw new IllegalArgumentException("Settlement amount must be > 0");
    }
}

// 3. Thread-safe, idempotent Group Ledger supporting both expenses AND settlements
final class Ledger {
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
    private final Set<String> processedKeys = new HashSet<>();
    // owed.get(debtor).get(creditor) = cents debtor owes creditor
    private final Map<User, Map<User, Long>> owed = new HashMap<>();

    boolean recordExpense(Expense expense) {
        rwLock.writeLock().lock();
        try {
            if (!processedKeys.add("exp:" + expense.id)) return false; // Idempotent retry
            for (Map.Entry<User, Long> e : expense.shares.entrySet()) {
                User participant = e.getKey();
                long share = e.getValue();
                if (participant.equals(expense.paidBy) || share == 0) continue;
                applyDebtLocked(participant, expense.paidBy, share);
            }
            return true;
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    // Records an actual payment (works for both direct and simplified settlements)
    boolean recordSettlement(String idempotencyKey, Settlement settlement) {
        Objects.requireNonNull(idempotencyKey, "idempotencyKey");
        rwLock.writeLock().lock();
        try {
            if (!processedKeys.add("settle:" + idempotencyKey)) return false;
            // Paying `from -> to` cancels `from`'s debt to `to` (equivalent to `to` owing `from`)
            applyDebtLocked(settlement.to(), settlement.from(), settlement.amountCents());
            return true;
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    // Nets opposing pairwise edges immediately so pairwise & net views stay compact
    private void applyDebtLocked(User debtor, User creditor, long amount) {
        Map<User, Long> reverseMap = owed.get(creditor);
        long reverseAmt = (reverseMap != null) ? reverseMap.getOrDefault(debtor, 0L) : 0L;

        if (reverseAmt >= amount) {
            long remaining = reverseAmt - amount;
            if (remaining == 0) reverseMap.remove(debtor);
            else reverseMap.put(debtor, remaining);
        } else {
            if (reverseAmt > 0) reverseMap.remove(debtor);
            long netNew = amount - reverseAmt;
            owed.computeIfAbsent(debtor, k -> new HashMap<>()).merge(creditor, netNew, Long::sum);
        }
    }

    Map<User, Long> netBalances() {
        rwLock.readLock().lock();
        try {
            Map<User, Long> net = new HashMap<>();
            for (Map.Entry<User, Map<User, Long>> d : owed.entrySet()) {
                for (Map.Entry<User, Long> c : d.getValue().entrySet()) {
                    net.merge(d.getKey(), -c.getValue(), Long::sum);
                    net.merge(c.getKey(), c.getValue(), Long::sum);
                }
            }
            return net;
        } finally {
            rwLock.readLock().unlock();
        }
    }
}

// 4. DebtSimplifier with zero-sum invariant guard
final class DebtSimplifier {
    List<Settlement> simplify(Map<User, Long> netBalances) {
        long checksum = 0;
        List<User> users = new ArrayList<>();
        for (Map.Entry<User, Long> e : netBalances.entrySet()) {
            checksum = Math.addExact(checksum, e.getValue());
            if (e.getValue() != 0) users.add(e.getKey());
        }
        if (checksum != 0) {
            throw new IllegalArgumentException("Net balances do not sum to zero: " + checksum);
        }

        long[] balances = new long[users.size()];
        for (int i = 0; i < users.size(); i++) {
            balances[i] = netBalances.get(users.get(i));
        }

        List<Settlement> settlements = new ArrayList<>();
        while (true) {
            int maxCred = -1, maxDebt = -1;
            for (int i = 0; i < balances.length; i++) {
                if (balances[i] > 0 && (maxCred == -1 || balances[i] > balances[maxCred])) maxCred = i;
                if (balances[i] < 0 && (maxDebt == -1 || balances[i] < balances[maxDebt])) maxDebt = i;
            }
            if (maxCred == -1 || maxDebt == -1) break;

            long amount = Math.min(balances[maxCred], -balances[maxDebt]);
            settlements.add(new Settlement(users.get(maxDebt), users.get(maxCred), amount));
            balances[maxCred] -= amount;
            balances[maxDebt] += amount;
        }
        return settlements;
    }
}
