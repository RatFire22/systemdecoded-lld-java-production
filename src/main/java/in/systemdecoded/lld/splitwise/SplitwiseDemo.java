package in.systemdecoded.lld.splitwise;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantReadWriteLock;

record User(String id, String name) {
    User {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("User id must not be blank");
        if (name == null || name.isBlank()) throw new IllegalArgumentException("User name must not be blank");
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof User u && id.equals(u.id);
    }

    @Override
    public int hashCode() {
        return id.hashCode();
    }
}

interface ExpenseParticipant {
    void collectMembers(Set<User> out, Set<Group> visited);

    default List<User> resolveMembers() {
        Set<User> unique = new LinkedHashSet<>();
        Set<Group> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        collectMembers(unique, visited);
        return List.copyOf(unique);
    }
}

final class Individual implements ExpenseParticipant {
    private final User user;

    Individual(User user) {
        this.user = Objects.requireNonNull(user, "user");
    }

    User user() {
        return user;
    }

    @Override
    public void collectMembers(Set<User> out, Set<Group> visited) {
        out.add(user);
    }
}

final class Group implements ExpenseParticipant {
    private final String id;
    private final String name;
    private final List<ExpenseParticipant> members = new ArrayList<>();

    Group(String id, String name) {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("Group id must not be blank");
        if (name == null || name.isBlank()) throw new IllegalArgumentException("Group name must not be blank");
        this.id = id;
        this.name = name;
    }

    String id() { return id; }
    String name() { return name; }

    void add(ExpenseParticipant participant) {
        Objects.requireNonNull(participant, "participant");
        if (participant == this) {
            throw new IllegalArgumentException("Group cannot directly contain itself: " + id);
        }
        members.add(participant);
    }

    List<ExpenseParticipant> members() {
        return List.copyOf(members);
    }

    @Override
    public void collectMembers(Set<User> out, Set<Group> visited) {
        if (!visited.add(this)) return;
        for (ExpenseParticipant p : members) {
            p.collectMembers(out, visited);
        }
    }
}

interface SplitStrategy {
    Map<User, Long> computeShares(long totalCents, List<User> participants);
}

final class SplitValidation {
    private SplitValidation() {}

    static void validateInputs(long totalCents, List<User> participants) {
        Objects.requireNonNull(participants, "participants");
        if (participants.isEmpty()) {
            throw new IllegalArgumentException("At least one participant required");
        }
        if (totalCents <= 0) {
            throw new IllegalArgumentException("Total amount must be > 0: " + totalCents);
        }
        Set<User> seen = new HashSet<>(participants.size());
        for (User u : participants) {
            Objects.requireNonNull(u, "participant");
            if (!seen.add(u)) {
                throw new IllegalArgumentException("Duplicate participant: " + u.id());
            }
        }
    }
}

final class EqualSplitStrategy implements SplitStrategy {
    @Override
    public Map<User, Long> computeShares(long totalCents, List<User> participants) {
        SplitValidation.validateInputs(totalCents, participants);
        int n = participants.size();
        long base = totalCents / n;
        long remainder = totalCents % n;
        Map<User, Long> shares = new LinkedHashMap<>(n);
        for (int i = 0; i < n; i++) {
            shares.put(participants.get(i), base + (i < remainder ? 1L : 0L));
        }
        return Collections.unmodifiableMap(shares);
    }
}

final class ExactSplitStrategy implements SplitStrategy {
    private final Map<User, Long> exactCents;

    ExactSplitStrategy(Map<User, Long> exactCents) {
        this.exactCents = Map.copyOf(Objects.requireNonNull(exactCents, "exactCents"));
    }

    @Override
    public Map<User, Long> computeShares(long totalCents, List<User> participants) {
        SplitValidation.validateInputs(totalCents, participants);
        if (exactCents.size() != participants.size()) {
            throw new IllegalArgumentException("Exact amounts must match participants 1-to-1");
        }

        long sum = 0L;
        Map<User, Long> shares = new LinkedHashMap<>(participants.size());
        for (User u : participants) {
            Long amt = exactCents.get(u);
            if (amt == null || amt < 0) {
                throw new IllegalArgumentException("Invalid exact amount for " + u.id());
            }
            sum = Math.addExact(sum, amt);
            shares.put(u, amt);
        }
        if (sum != totalCents) {
            throw new IllegalArgumentException("Exact sum " + sum + " != total " + totalCents);
        }
        return Collections.unmodifiableMap(shares);
    }
}

final class PercentageSplitStrategy implements SplitStrategy {
    private static final int TOTAL_BPS = 10_000;
    private final Map<User, Integer> basisPoints;

    PercentageSplitStrategy(Map<User, Integer> basisPoints) {
        this.basisPoints = Map.copyOf(Objects.requireNonNull(basisPoints, "basisPoints"));
    }

    @Override
    public Map<User, Long> computeShares(long totalCents, List<User> participants) {
        SplitValidation.validateInputs(totalCents, participants);
        if (basisPoints.size() != participants.size()) {
            throw new IllegalArgumentException("Basis points must match participants 1-to-1");
        }

        long bpsSum = 0L;
        for (User u : participants) {
            Integer bps = basisPoints.get(u);
            if (bps == null || bps < 0 || bps > TOTAL_BPS) {
                throw new IllegalArgumentException("Invalid basis points for " + u.id());
            }
            bpsSum = Math.addExact(bpsSum, (long) bps);
        }
        if (bpsSum != TOTAL_BPS) {
            throw new IllegalArgumentException("Basis points sum to " + bpsSum + ", expected " + TOTAL_BPS);
        }

        Map<User, Long> shares = new LinkedHashMap<>(participants.size());
        Map<User, Long> remainderLosses = new HashMap<>(participants.size());
        long allocated = 0L;

        for (User u : participants) {
            long numerator = Math.multiplyExact(totalCents, (long) basisPoints.get(u));
            long floor = numerator / TOTAL_BPS;
            shares.put(u, floor);
            remainderLosses.put(u, numerator % TOTAL_BPS);
            allocated = Math.addExact(allocated, floor);
        }

        long leftover = totalCents - allocated;
        List<User> byLossDesc = new ArrayList<>(participants);
        byLossDesc.sort((a, b) -> Long.compare(remainderLosses.get(b), remainderLosses.get(a)));
        for (int i = 0; i < leftover; i++) {
            User u = byLossDesc.get(i);
            shares.put(u, shares.get(u) + 1L);
        }
        return Collections.unmodifiableMap(shares);
    }
}

final class Expense {
    private final String id;
    private final String description;
    private final long amountCents;
    private final User paidBy;
    private final Map<User, Long> shares;

    Expense(String id, String description, long amountCents, User paidBy,
            ExpenseParticipant participants, SplitStrategy strategy) {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("Expense id must not be blank");
        if (description == null || description.isBlank()) throw new IllegalArgumentException("Description must not be blank");
        if (amountCents <= 0) throw new IllegalArgumentException("Expense amount must be > 0: " + amountCents);
        this.id = id;
        this.description = description;
        this.amountCents = amountCents;
        this.paidBy = Objects.requireNonNull(paidBy, "paidBy");
        Objects.requireNonNull(participants, "participants");
        Objects.requireNonNull(strategy, "strategy");

        List<User> resolved = participants.resolveMembers();
        Map<User, Long> computed = strategy.computeShares(amountCents, resolved);
        long sum = 0L;
        for (Map.Entry<User, Long> e : computed.entrySet()) {
            Objects.requireNonNull(e.getKey(), "share user");
            Long v = Objects.requireNonNull(e.getValue(), "share amount");
            if (v < 0) throw new IllegalStateException("Negative share produced by strategy");
            sum = Math.addExact(sum, v);
        }
        if (sum != amountCents) {
            throw new IllegalStateException("Split shares (" + sum + ") != total (" + amountCents + ")");
        }
        this.shares = Map.copyOf(computed);
    }

    String id() { return id; }
    String description() { return description; }
    long amountCents() { return amountCents; }
    User paidBy() { return paidBy; }
    Map<User, Long> shares() { return shares; }
}

record Settlement(User from, User to, long amountCents) {
    Settlement {
        Objects.requireNonNull(from, "from");
        Objects.requireNonNull(to, "to");
        if (from.equals(to)) throw new IllegalArgumentException("Cannot settle with self");
        if (amountCents <= 0) throw new IllegalArgumentException("Settlement amount must be > 0");
    }
}

final class Ledger {
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
    private final Set<String> processedKeys = new HashSet<>();
    private final List<Expense> expenses = new ArrayList<>();
    // owed.get(debtor).get(creditor) = positive cents debtor owes creditor
    private final Map<User, Map<User, Long>> owed = new HashMap<>();

    boolean recordExpense(Expense expense) {
        Objects.requireNonNull(expense, "expense");
        rwLock.writeLock().lock();
        try {
            if (!processedKeys.add("exp:" + expense.id())) {
                return false;
            }
            expenses.add(expense);
            for (Map.Entry<User, Long> e : expense.shares().entrySet()) {
                User participant = e.getKey();
                long share = e.getValue();
                if (participant.equals(expense.paidBy()) || share == 0) continue;
                applyDebtLocked(participant, expense.paidBy(), share);
            }
            return true;
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    boolean recordSettlement(String idempotencyKey, Settlement settlement) {
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            throw new IllegalArgumentException("idempotencyKey must not be blank");
        }
        Objects.requireNonNull(settlement, "settlement");
        rwLock.writeLock().lock();
        try {
            if (!processedKeys.add("settle:" + idempotencyKey)) {
                return false;
            }
            // Paying `from -> to` cancels `from`'s debt to `to` (equivalent to `to -> from`)
            applyDebtLocked(settlement.to(), settlement.from(), settlement.amountCents());
            return true;
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    private void applyDebtLocked(User debtor, User creditor, long amount) {
        Map<User, Long> reverseMap = owed.get(creditor);
        long reverseAmt = (reverseMap != null) ? reverseMap.getOrDefault(debtor, 0L) : 0L;

        if (reverseAmt >= amount) {
            long remaining = reverseAmt - amount;
            if (remaining == 0L) {
                reverseMap.remove(debtor);
                if (reverseMap.isEmpty()) owed.remove(creditor);
            } else {
                reverseMap.put(debtor, remaining);
            }
        } else {
            if (reverseAmt > 0L) {
                reverseMap.remove(debtor);
                if (reverseMap.isEmpty()) owed.remove(creditor);
            }
            long netNew = amount - reverseAmt;
            owed.computeIfAbsent(debtor, k -> new HashMap<>())
                .merge(creditor, netNew, Math::addExact);
        }
    }

    private Map<User, Long> computeNetBalancesLocked() {
        Map<User, Long> net = new HashMap<>();
        for (Map.Entry<User, Map<User, Long>> d : owed.entrySet()) {
            for (Map.Entry<User, Long> c : d.getValue().entrySet()) {
                net.merge(d.getKey(), -c.getValue(), Math::addExact);
                net.merge(c.getKey(), c.getValue(), Math::addExact);
            }
        }
        net.values().removeIf(v -> v == 0L);
        return net;
    }

    Map<User, Long> netBalances() {
        rwLock.readLock().lock();
        try {
            return Collections.unmodifiableMap(computeNetBalancesLocked());
        } finally {
            rwLock.readLock().unlock();
        }
    }

    Map<User, Long> getBalancesFor(User user) {
        Objects.requireNonNull(user, "user");
        rwLock.readLock().lock();
        try {
            Map<User, Long> result = new HashMap<>();
            Map<User, Long> outgoing = owed.get(user);
            if (outgoing != null) {
                for (Map.Entry<User, Long> e : outgoing.entrySet()) {
                    result.put(e.getKey(), -e.getValue());
                }
            }
            for (Map.Entry<User, Map<User, Long>> d : owed.entrySet()) {
                if (d.getKey().equals(user)) continue;
                Long amt = d.getValue().get(user);
                if (amt != null && amt > 0L) {
                    result.put(d.getKey(), amt);
                }
            }
            return Collections.unmodifiableMap(result);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    List<Settlement> getPairwiseDebts() {
        rwLock.readLock().lock();
        try {
            List<Settlement> edges = new ArrayList<>();
            for (Map.Entry<User, Map<User, Long>> d : owed.entrySet()) {
                for (Map.Entry<User, Long> c : d.getValue().entrySet()) {
                    edges.add(new Settlement(d.getKey(), c.getKey(), c.getValue()));
                }
            }
            edges.sort(Comparator.comparing((Settlement s) -> s.from().id())
                                 .thenComparing(s -> s.to().id()));
            return List.copyOf(edges);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    List<Expense> getExpenses() {
        rwLock.readLock().lock();
        try {
            return List.copyOf(expenses);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    void compact(DebtSimplifier simplifier) {
        Objects.requireNonNull(simplifier, "simplifier");
        rwLock.writeLock().lock();
        try {
            List<Settlement> simplified = simplifier.simplify(computeNetBalancesLocked());
            owed.clear();
            for (Settlement s : simplified) {
                owed.computeIfAbsent(s.from(), k -> new HashMap<>()).put(s.to(), s.amountCents());
            }
        } finally {
            rwLock.writeLock().unlock();
        }
    }
}

final class DebtSimplifier {
    List<Settlement> simplify(Map<User, Long> netBalances) {
        Objects.requireNonNull(netBalances, "netBalances");
        long checksum = 0L;
        List<User> users = new ArrayList<>();
        for (Map.Entry<User, Long> e : netBalances.entrySet()) {
            User u = Objects.requireNonNull(e.getKey(), "user");
            long bal = Objects.requireNonNull(e.getValue(), "balance");
            checksum = Math.addExact(checksum, bal);
            if (bal != 0L) {
                users.add(u);
            }
        }
        if (checksum != 0L) {
            throw new IllegalArgumentException("Net balances do not sum to zero: " + checksum);
        }

        users.sort(Comparator.comparing(User::id));
        long[] balances = new long[users.size()];
        for (int i = 0; i < users.size(); i++) {
            balances[i] = netBalances.get(users.get(i));
        }

        List<Settlement> settlements = new ArrayList<>();
        while (true) {
            int maxCred = -1;
            int maxDebt = -1;
            for (int i = 0; i < balances.length; i++) {
                if (balances[i] > 0 && (maxCred == -1 || balances[i] > balances[maxCred])) {
                    maxCred = i;
                }
                if (balances[i] < 0 && (maxDebt == -1 || balances[i] < balances[maxDebt])) {
                    maxDebt = i;
                }
            }
            if (maxCred == -1 || maxDebt == -1) break;

            long amount = Math.min(balances[maxCred], -balances[maxDebt]);
            settlements.add(new Settlement(users.get(maxDebt), users.get(maxCred), amount));
            balances[maxCred] -= amount;
            balances[maxDebt] += amount;
        }
        return List.copyOf(settlements);
    }
}
