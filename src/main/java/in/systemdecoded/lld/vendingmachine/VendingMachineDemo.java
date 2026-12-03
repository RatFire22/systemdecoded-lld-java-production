package in.systemdecoded.lld.vendingmachine;

import java.util.*;
import java.util.concurrent.locks.ReentrantLock;

enum CoinType {
    DOLLAR(100), QUARTER(25), DIME(10), NICKEL(5), PENNY(1);

    final int value;

    CoinType(int value) {
        this.value = value;
    }
}

record Product(String id, String name, int priceCents) {
    Product {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(name, "name");
        if (priceCents <= 0) {
            throw new IllegalArgumentException("priceCents must be > 0");
        }
    }
}

record DispenseResult(Product product, Map<CoinType, Integer> changeCoins) {
    DispenseResult {
        Objects.requireNonNull(product, "product");
        changeCoins = Map.copyOf(Objects.requireNonNull(changeCoins, "changeCoins"));
    }
}

final class DispenseFailedException extends RuntimeException {
    final Map<CoinType, Integer> refundedCoins;

    DispenseFailedException(String message, Map<CoinType, Integer> refundedCoins) {
        super(message);
        this.refundedCoins = Map.copyOf(Objects.requireNonNull(refundedCoins, "refundedCoins"));
    }
}

final class Slot {
    private final String code;
    private final Product product;
    private int quantity;

    Slot(String code, Product product, int quantity) {
        this.code = validateCode(code);
        this.product = Objects.requireNonNull(product, "product");
        if (quantity < 0) {
            throw new IllegalArgumentException("quantity must be >= 0");
        }
        this.quantity = quantity;
    }

    static String validateCode(String code) {
        if (code == null || code.isBlank()) {
            throw new IllegalArgumentException("Slot code must not be null or blank");
        }
        return code;
    }

    String code() { return code; }
    int priceCents() { return product.priceCents(); }
    boolean isAvailable() { return quantity > 0; }
    int quantity() { return quantity; }

    Product dispense() {
        if (quantity <= 0) {
            throw new IllegalStateException("Slot " + code + " is sold out");
        }
        quantity--;
        return product;
    }

    void restock(int amount) {
        if (amount <= 0) {
            throw new IllegalArgumentException("restock amount must be > 0");
        }
        quantity = Math.addExact(quantity, amount);
    }
}

final class Inventory {
    private final Map<String, Slot> slots = new HashMap<>();

    Inventory(List<Slot> slotList) {
        Objects.requireNonNull(slotList, "slotList");
        for (Slot s : slotList) {
            Objects.requireNonNull(s, "slot");
            if (slots.putIfAbsent(s.code(), s) != null) {
                throw new IllegalArgumentException("Duplicate slot code: " + s.code());
            }
        }
    }

    Slot getSlot(String code) {
        Slot.validateCode(code);
        return slots.get(code);
    }
}

// Separates machine vault from customer escrow; solves finite-coin change exactly.
final class CashBox {
    private static final CoinType[] DESC_COINS = CoinType.values(); // Largest -> smallest
    private final EnumMap<CoinType, Integer> vault = new EnumMap<>(CoinType.class);
    private final EnumMap<CoinType, Integer> escrow = new EnumMap<>(CoinType.class);
    private int escrowBalanceCents = 0;

    CashBox(Map<CoinType, Integer> initialVault) {
        Objects.requireNonNull(initialVault, "initialVault");
        for (CoinType c : DESC_COINS) {
            int count = initialVault.getOrDefault(c, 0);
            if (count < 0) {
                throw new IllegalArgumentException("Negative coin count for " + c);
            }
            vault.put(c, count);
        }
    }

    void depositToEscrow(CoinType coin) {
        Objects.requireNonNull(coin, "coin");
        escrow.merge(coin, 1, Integer::sum);
        escrowBalanceCents = Math.addExact(escrowBalanceCents, coin.value);
    }

    int escrowBalanceCents() {
        return escrowBalanceCents;
    }

    Map<CoinType, Integer> vaultSnapshot() {
        return Map.copyOf(vault);
    }

    Map<CoinType, Integer> refundEscrow() {
        Map<CoinType, Integer> refund = Map.copyOf(escrow);
        escrow.clear();
        escrowBalanceCents = 0;
        return refund;
    }

    // Two-phase: plans exact change over (vault + escrow) WITHOUT mutating either.
    Map<CoinType, Integer> planChange(int changeCents) {
        if (changeCents < 0) {
            throw new IllegalArgumentException("Negative change: " + changeCents);
        }
        if (changeCents == 0) {
            return Map.of();
        }

        int[] avail = new int[DESC_COINS.length];
        int[] suffixMax = new int[DESC_COINS.length + 1];
        int availableGcd = 0;

        for (int i = DESC_COINS.length - 1; i >= 0; i--) {
            CoinType c = DESC_COINS[i];
            avail[i] = vault.getOrDefault(c, 0) + escrow.getOrDefault(c, 0);
            if (avail[i] > 0) {
                availableGcd = gcd(availableGcd, c.value);
            }
            suffixMax[i] = Math.addExact(suffixMax[i + 1], Math.multiplyExact(avail[i], c.value));
        }

        if (changeCents > suffixMax[0] || availableGcd == 0 || changeCents % availableGcd != 0) {
            throw new IllegalStateException("Exact change unavailable for " + changeCents + " cents");
        }

        EnumMap<CoinType, Integer> plan = new EnumMap<>(CoinType.class);
        if (!solveChange(0, changeCents, avail, suffixMax, plan)) {
            throw new IllegalStateException("Exact change unavailable for " + changeCents + " cents");
        }
        return Map.copyOf(plan);
    }

    private boolean solveChange(int idx, int rem, int[] avail, int[] suffixMax, Map<CoinType, Integer> plan) {
        if (rem == 0) {
            return true;
        }
        if (idx == DESC_COINS.length || rem > suffixMax[idx]) {
            return false;
        }

        CoinType coin = DESC_COINS[idx];
        int maxTake = Math.min(avail[idx], rem / coin.value);
        for (int take = maxTake; take >= 0; take--) {
            if (take > 0) {
                plan.put(coin, take);
            } else {
                plan.remove(coin);
            }

            if (solveChange(idx + 1, rem - take * coin.value, avail, suffixMax, plan)) {
                return true;
            }
        }
        plan.remove(coin);
        return false;
    }

    private static int gcd(int a, int b) {
        while (b != 0) {
            int t = a % b;
            a = b;
            b = t;
        }
        return a;
    }

    // Commits escrow into vault and deducts planned change atomically after product dispense succeeds.
    void commitSale(Map<CoinType, Integer> changeToDispense) {
        Objects.requireNonNull(changeToDispense, "changeToDispense");

        // Validate against combined pool before mutating vault/escrow.
        for (Map.Entry<CoinType, Integer> entry : changeToDispense.entrySet()) {
            int count = entry.getValue();
            if (count < 0) {
                throw new IllegalArgumentException("Negative change count for " + entry.getKey());
            }
            int combined = vault.getOrDefault(entry.getKey(), 0) + escrow.getOrDefault(entry.getKey(), 0);
            if (count > combined) {
                throw new IllegalStateException("Insufficient vault/escrow coins for " + entry.getKey());
            }
        }

        escrow.forEach((coin, count) -> vault.merge(coin, count, Integer::sum));
        escrow.clear();
        escrowBalanceCents = 0;
        changeToDispense.forEach((coin, count) -> vault.merge(coin, -count, Integer::sum));
    }
}

interface VendingMachineState {
    void insertCoin(VendingMachine machine, CoinType coin);
    DispenseResult selectProduct(VendingMachine machine, String code);
    DispenseResult dispense(VendingMachine machine, String code);
    Map<CoinType, Integer> cancel(VendingMachine machine);
}

final class IdleState implements VendingMachineState {
    @Override
    public void insertCoin(VendingMachine machine, CoinType coin) {
        machine.cashBox().depositToEscrow(coin);
        machine.transitionTo(VendingMachine.HAS_MONEY_STATE);
    }

    @Override
    public DispenseResult selectProduct(VendingMachine machine, String code) {
        throw new IllegalStateException("Insert coins to begin");
    }

    @Override
    public DispenseResult dispense(VendingMachine machine, String code) {
        throw new IllegalStateException("No product selected");
    }

    @Override
    public Map<CoinType, Integer> cancel(VendingMachine machine) {
        return Map.of();
    }
}

final class HasMoneyState implements VendingMachineState {
    @Override
    public void insertCoin(VendingMachine machine, CoinType coin) {
        machine.cashBox().depositToEscrow(coin);
    }

    @Override
    public DispenseResult selectProduct(VendingMachine machine, String code) {
        Slot slot = machine.inventory().getSlot(code);
        if (slot == null) {
            throw new IllegalArgumentException("Unknown slot: " + code);
        }
        if (!slot.isAvailable()) {
            throw new IllegalStateException("Slot " + code + " is sold out");
        }
        int balance = machine.cashBox().escrowBalanceCents();
        if (balance < slot.priceCents()) {
            throw new IllegalStateException(
                "Insufficient funds, insert " + (slot.priceCents() - balance) + " more cents"
            );
        }
        machine.transitionTo(VendingMachine.DISPENSING_STATE);
        return machine.currentState().dispense(machine, code);
    }

    @Override
    public DispenseResult dispense(VendingMachine machine, String code) {
        throw new IllegalStateException("Select a product first");
    }

    @Override
    public Map<CoinType, Integer> cancel(VendingMachine machine) {
        Map<CoinType, Integer> refund = machine.cashBox().refundEscrow();
        machine.transitionTo(VendingMachine.IDLE_STATE);
        return refund;
    }
}

final class DispensingState implements VendingMachineState {
    @Override
    public void insertCoin(VendingMachine machine, CoinType coin) {
        throw new IllegalStateException("Dispensing in progress");
    }

    @Override
    public DispenseResult selectProduct(VendingMachine machine, String code) {
        throw new IllegalStateException("Dispensing in progress");
    }

    @Override
    public Map<CoinType, Integer> cancel(VendingMachine machine) {
        throw new IllegalStateException("Cannot cancel while dispensing");
    }

    @Override
    public DispenseResult dispense(VendingMachine machine, String code) {
        Slot slot = machine.inventory().getSlot(code);
        if (slot == null) {
            machine.cashBox().refundEscrow();
            machine.transitionTo(VendingMachine.IDLE_STATE);
            throw new IllegalArgumentException("Unknown slot: " + code);
        }

        int changeOwed = machine.cashBox().escrowBalanceCents() - slot.priceCents();

        // Phase 1: Verify exact change BEFORE consuming stock.
        Map<CoinType, Integer> changePlan;
        try {
            changePlan = machine.cashBox().planChange(changeOwed);
        } catch (RuntimeException ex) {
            Map<CoinType, Integer> refund = machine.cashBox().refundEscrow();
            machine.transitionTo(VendingMachine.IDLE_STATE);
            throw new DispenseFailedException("Exact change unavailable", refund);
        }

        // Phase 2: Dispense physical stock; rollback escrow untouched on hardware/inventory failure.
        Product product;
        try {
            product = slot.dispense();
        } catch (RuntimeException ex) {
            Map<CoinType, Integer> refund = machine.cashBox().refundEscrow();
            machine.transitionTo(VendingMachine.IDLE_STATE);
            throw new DispenseFailedException("Dispense failed: " + ex.getMessage(), refund);
        }

        // Phase 3: Commit escrow to vault and release change.
        machine.cashBox().commitSale(changePlan);
        machine.transitionTo(VendingMachine.IDLE_STATE);
        return new DispenseResult(product, changePlan);
    }
}

final class VendingMachine {
    static final VendingMachineState IDLE_STATE = new IdleState();
    static final VendingMachineState HAS_MONEY_STATE = new HasMoneyState();
    static final VendingMachineState DISPENSING_STATE = new DispensingState();

    private final ReentrantLock lock = new ReentrantLock();
    private final Inventory inventory;
    private final CashBox cashBox;
    private VendingMachineState currentState = IDLE_STATE;

    public VendingMachine(Inventory inventory, CashBox cashBox) {
        this.inventory = Objects.requireNonNull(inventory, "inventory");
        this.cashBox = Objects.requireNonNull(cashBox, "cashBox");
    }

    public void insertCoin(CoinType coin) {
        lock.lock();
        try {
            currentState.insertCoin(this, coin);
        } finally {
            lock.unlock();
        }
    }

    public DispenseResult selectProduct(String code) {
        lock.lock();
        try {
            return currentState.selectProduct(this, code);
        } finally {
            lock.unlock();
        }
    }

    public Map<CoinType, Integer> cancel() {
        lock.lock();
        try {
            return currentState.cancel(this);
        } finally {
            lock.unlock();
        }
    }

    public void restock(String code, int amount) {
        lock.lock();
        try {
            Slot slot = inventory.getSlot(code);
            if (slot == null) {
                throw new IllegalArgumentException("Unknown slot: " + code);
            }
            slot.restock(amount);
        } finally {
            lock.unlock();
        }
    }

    public int getBalanceCents() {
        lock.lock();
        try {
            return cashBox.escrowBalanceCents();
        } finally {
            lock.unlock();
        }
    }

    // Package-private hooks for stateless state singletons only (never public).
    Inventory inventory() { return inventory; }
    CashBox cashBox() { return cashBox; }
    VendingMachineState currentState() { return currentState; }
    void transitionTo(VendingMachineState next) { this.currentState = next; }
}
