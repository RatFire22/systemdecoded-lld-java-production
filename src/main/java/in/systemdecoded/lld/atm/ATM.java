package in.systemdecoded.lld.atm;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

enum NoteType {
    HUNDRED(100), TWO_HUNDRED(200), FIVE_HUNDRED(500), TWO_THOUSAND(2000);

    public final int value;

    NoteType(int value) {
        this.value = value;
    }
}

sealed interface DispenseOutcome permits
        DispenseOutcome.Success,
        DispenseOutcome.FailedNoCashMoved,
        DispenseOutcome.PartialJam {
    record Success(Map<NoteType, Integer> dispensed) implements DispenseOutcome {}
    record FailedNoCashMoved(String reason) implements DispenseOutcome {}
    record PartialJam(Map<NoteType, Integer> dispensedSoFar, String reason) implements DispenseOutcome {}
}

@FunctionalInterface
interface DispenserHardware {
    DispenseOutcome ejectNotes(Map<NoteType, Integer> breakdown);
}

class TransientBankException extends RuntimeException {
    TransientBankException(String message) {
        super(message);
    }
}

class CashDispenser {
    private final EnumMap<NoteType, Integer> stock = new EnumMap<>(NoteType.class);
    private final List<NoteType> descDenoms;
    private final int minDenom;
    private final DispenserHardware hardware;

    public CashDispenser(Map<NoteType, Integer> initialStock, DispenserHardware hardware) {
        Objects.requireNonNull(initialStock, "initialStock");
        this.hardware = Objects.requireNonNull(hardware, "hardware");
        for (NoteType t : NoteType.values()) {
            int count = initialStock.getOrDefault(t, 0);
            if (count < 0) {
                throw new IllegalArgumentException("Negative stock for " + t);
            }
            this.stock.put(t, count);
        }
        this.descDenoms = Arrays.stream(NoteType.values())
                .sorted(Comparator.comparingInt((NoteType t) -> t.value).reversed())
                .toList();
        this.minDenom = descDenoms.getLast().value;
    }

    // Pure feasibility check: handles non-canonical denominations (e.g., 500 + 200 for 600).
    public synchronized Map<NoteType, Integer> planDispense(long amount) {
        if (amount <= 0 || amount % minDenom != 0) {
            throw new IllegalArgumentException("Amount must be a positive multiple of " + minDenom);
        }

        int n = descDenoms.size();
        int[] avail = new int[n];
        long[] suffixMax = new long[n + 1];
        int availableGcd = 0;

        for (int i = n - 1; i >= 0; i--) {
            NoteType note = descDenoms.get(i);
            avail[i] = stock.getOrDefault(note, 0);
            if (avail[i] > 0) {
                availableGcd = gcd(availableGcd, note.value);
            }
            suffixMax[i] = Math.addExact(suffixMax[i + 1], Math.multiplyExact((long) avail[i], note.value));
        }

        if (amount > suffixMax[0] || availableGcd == 0 || amount % availableGcd != 0) {
            throw new IllegalStateException("Cannot dispense exact amount with available notes");
        }

        EnumMap<NoteType, Integer> plan = new EnumMap<>(NoteType.class);
        if (!searchExact(0, amount, avail, suffixMax, plan)) {
            throw new IllegalStateException("Cannot dispense exact amount with available notes");
        }
        return Map.copyOf(plan);
    }

    private boolean searchExact(int idx, long remaining, int[] avail, long[] suffixMax,
                                EnumMap<NoteType, Integer> plan) {
        if (remaining == 0) return true;
        if (idx == descDenoms.size() || remaining > suffixMax[idx]) return false;

        NoteType note = descDenoms.get(idx);
        int maxUse = (int) Math.min(avail[idx], remaining / note.value);

        // Try largest count first (minimizes note count) and backtrack if remainder is unmakeable.
        for (int use = maxUse; use >= 0; use--) {
            if (use > 0) plan.put(note, use);
            else plan.remove(note);
            if (searchExact(idx + 1, remaining - (long) use * note.value, avail, suffixMax, plan)) {
                return true;
            }
        }
        plan.remove(note);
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

    public synchronized DispenseOutcome dispense(Map<NoteType, Integer> breakdown) {
        Objects.requireNonNull(breakdown, "breakdown");
        for (Map.Entry<NoteType, Integer> entry : breakdown.entrySet()) {
            if (stock.getOrDefault(entry.getKey(), 0) < entry.getValue()) {
                return new DispenseOutcome.FailedNoCashMoved(
                        "Insufficient stock for " + entry.getKey());
            }
        }
        DispenseOutcome outcome = hardware.ejectNotes(breakdown);
        switch (outcome) {
            case DispenseOutcome.Success s -> subtractStock(s.dispensed());
            case DispenseOutcome.PartialJam p -> subtractStock(p.dispensedSoFar());
            case DispenseOutcome.FailedNoCashMoved ignored -> {}
        }
        return outcome;
    }

    private void subtractStock(Map<NoteType, Integer> dispensed) {
        for (Map.Entry<NoteType, Integer> entry : dispensed.entrySet()) {
            int count = entry.getValue();
            int current = stock.getOrDefault(entry.getKey(), 0);
            if (count < 0 || count > current) {
                throw new IllegalStateException("Hardware dispensed invalid count for " + entry.getKey());
            }
            stock.put(entry.getKey(), current - count);
        }
    }

    public synchronized void refill(Map<NoteType, Integer> addedNotes) {
        Objects.requireNonNull(addedNotes, "addedNotes");
        for (Map.Entry<NoteType, Integer> entry : addedNotes.entrySet()) {
            if (entry.getValue() < 0) {
                throw new IllegalArgumentException("Negative refill for " + entry.getKey());
            }
            if (entry.getValue() > 0) {
                stock.put(entry.getKey(), Math.addExact(stock.getOrDefault(entry.getKey(), 0), entry.getValue()));
            }
        }
    }

    public synchronized int getStockOf(NoteType type) {
        return stock.getOrDefault(type, 0);
    }
}

interface CardReader {
    void ejectCard(String cardId);
    void retainCard(String cardId);
}

record AccountBalances(long ledgerBalance, long availableBalance) {}

// External bank boundary: owns ledger vs. available balance, daily limits, and idempotency.
interface BankService {
    boolean validatePin(String cardId, String pin);
    String getAccountId(String cardId);
    AccountBalances getBalances(String accountId);
    String holdFunds(String txId, String accountId, long amount);
    void commitHold(String txId, String holdId);
    void releaseHold(String txId, String holdId);
}

class InMemoryBankService implements BankService {
    private static final class Account {
        final ReentrantLock lock = new ReentrantLock();
        long ledgerBalance;
        long heldBalance;
        long dailyWithdrawn;
        final long dailyLimit;

        Account(long initialBalance, long dailyLimit) {
            this.ledgerBalance = initialBalance;
            this.dailyLimit = dailyLimit;
        }

        long availableBalance() {
            return ledgerBalance - heldBalance;
        }
    }

    private enum HoldStatus { OPEN, COMMITTED, RELEASED }

    private static final class Hold {
        final String holdId;
        final String txId;
        final String accountId;
        final long amount;
        HoldStatus status = HoldStatus.OPEN;

        Hold(String holdId, String txId, String accountId, long amount) {
            this.holdId = holdId;
            this.txId = txId;
            this.accountId = accountId;
            this.amount = amount;
        }
    }

    private final Map<String, String> cardPins = new ConcurrentHashMap<>();
    private final Map<String, String> cardToAccount = new ConcurrentHashMap<>();
    private final Map<String, Account> accounts = new ConcurrentHashMap<>();
    private final Map<String, Hold> holdsById = new ConcurrentHashMap<>();
    private final Map<String, Hold> holdsByTxId = new ConcurrentHashMap<>();
    private final AtomicLong holdSeq = new AtomicLong(0);

    public void registerCard(String cardId, String pin, String accountId,
                             long initialBalance, long dailyLimit) {
        cardPins.put(requireNonBlank(cardId, "cardId"), requireNonBlank(pin, "pin"));
        cardToAccount.put(cardId, requireNonBlank(accountId, "accountId"));
        accounts.putIfAbsent(accountId, new Account(initialBalance, dailyLimit));
    }

    @Override
    public boolean validatePin(String cardId, String pin) {
        if (cardId == null || pin == null) return false;
        return pin.equals(cardPins.get(cardId));
    }

    @Override
    public String getAccountId(String cardId) {
        if (cardId == null) return null;
        return cardToAccount.get(cardId);
    }

    @Override
    public AccountBalances getBalances(String accountId) {
        Account acc = requireAccount(accountId);
        acc.lock.lock();
        try {
            return new AccountBalances(acc.ledgerBalance, acc.availableBalance());
        } finally {
            acc.lock.unlock();
        }
    }

    @Override
    public String holdFunds(String txId, String accountId, long amount) {
        requireNonBlank(txId, "txId");
        requireNonBlank(accountId, "accountId");
        if (amount <= 0) throw new IllegalArgumentException("Amount must be positive");

        Hold existing = holdsByTxId.get(txId);
        if (existing != null) {
            verifySameHoldParams(existing, accountId, amount);
            return existing.holdId;
        }

        Account acc = requireAccount(accountId);
        acc.lock.lock();
        try {
            existing = holdsByTxId.get(txId);
            if (existing != null) {
                verifySameHoldParams(existing, accountId, amount);
                return existing.holdId;
            }

            if (acc.availableBalance() < amount) {
                throw new IllegalStateException("Insufficient available balance");
            }
            if (acc.dailyWithdrawn + acc.heldBalance + amount > acc.dailyLimit) {
                throw new IllegalStateException("Daily withdrawal limit exceeded");
            }
            acc.heldBalance += amount;
            String holdId = "H" + holdSeq.incrementAndGet();
            Hold hold = new Hold(holdId, txId, accountId, amount);
            holdsById.put(holdId, hold);
            holdsByTxId.put(txId, hold);
            return holdId;
        } finally {
            acc.lock.unlock();
        }
    }

    @Override
    public void commitHold(String txId, String holdId) {
        requireNonBlank(txId, "txId");
        Hold hold = requireHold(holdId);
        if (!hold.txId.equals(txId)) {
            throw new IllegalArgumentException("txId mismatch for hold " + holdId);
        }
        Account acc = requireAccount(hold.accountId);
        acc.lock.lock();
        try {
            if (hold.status == HoldStatus.COMMITTED) return;
            if (hold.status == HoldStatus.RELEASED) {
                throw new IllegalStateException("Cannot commit already-released hold: " + holdId);
            }
            hold.status = HoldStatus.COMMITTED;
            acc.heldBalance -= hold.amount;
            acc.ledgerBalance -= hold.amount;
            acc.dailyWithdrawn += hold.amount;
        } finally {
            acc.lock.unlock();
        }
    }

    @Override
    public void releaseHold(String txId, String holdId) {
        requireNonBlank(txId, "txId");
        Hold hold = requireHold(holdId);
        if (!hold.txId.equals(txId)) {
            throw new IllegalArgumentException("txId mismatch for hold " + holdId);
        }
        Account acc = requireAccount(hold.accountId);
        acc.lock.lock();
        try {
            if (hold.status == HoldStatus.RELEASED) return;
            if (hold.status == HoldStatus.COMMITTED) {
                throw new IllegalStateException("Cannot release already-committed hold: " + holdId);
            }
            hold.status = HoldStatus.RELEASED;
            acc.heldBalance -= hold.amount;
        } finally {
            acc.lock.unlock();
        }
    }

    public boolean hasOpenHold(String holdId) {
        Hold h = holdsById.get(holdId);
        return h != null && h.status == HoldStatus.OPEN;
    }

    private static void verifySameHoldParams(Hold existing, String accountId, long amount) {
        if (!existing.accountId.equals(accountId) || existing.amount != amount) {
            throw new IllegalArgumentException("Idempotency conflict for txId " + existing.txId);
        }
    }

    private static String requireNonBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be null or blank");
        }
        return value;
    }

    private Account requireAccount(String accountId) {
        Account acc = accounts.get(accountId);
        if (acc == null) throw new IllegalArgumentException("Unknown account: " + accountId);
        return acc;
    }

    private Hold requireHold(String holdId) {
        Hold h = holdsById.get(holdId);
        if (h == null) throw new IllegalStateException("Unknown hold: " + holdId);
        return h;
    }
}

enum SettlementAction { COMMIT_HOLD, RELEASE_HOLD, PARTIAL_JAM_AUDIT }

record PendingSettlement(String txId, String holdId, SettlementAction action, long dispensedAmount) {}

interface SettlementOutbox {
    void record(PendingSettlement item);
    void markResolved(String txId);
    List<PendingSettlement> pendingItems();
}

class InMemorySettlementOutbox implements SettlementOutbox {
    private final Map<String, PendingSettlement> pending = new ConcurrentHashMap<>();

    @Override
    public void record(PendingSettlement item) {
        pending.put(item.txId(), item);
    }

    @Override
    public void markResolved(String txId) {
        pending.remove(txId);
    }

    @Override
    public List<PendingSettlement> pendingItems() {
        return List.copyOf(pending.values());
    }

    public void retryPending(BankService bank) {
        for (PendingSettlement item : pendingItems()) {
            switch (item.action()) {
                case COMMIT_HOLD -> {
                    bank.commitHold(item.txId(), item.holdId());
                    markResolved(item.txId());
                }
                case RELEASE_HOLD -> {
                    bank.releaseHold(item.txId(), item.holdId());
                    markResolved(item.txId());
                }
                case PARTIAL_JAM_AUDIT -> {
                    // Requires technician/operator reconciliation before resolving.
                }
            }
        }
    }
}

record WithdrawalResult(long amount, Map<NoteType, Integer> noteBreakdown) {}

interface ATMState {
    void insertCard(ATM atm, String cardId);
    void enterPin(ATM atm, String pin);
    AccountBalances checkBalance(ATM atm);
    void requestWithdrawal(ATM atm, long amount);
    void dispense(ATM atm);
    void ejectCard(ATM atm);
}

final class IdleState implements ATMState {
    @Override
    public void insertCard(ATM atm, String cardId) {
        if (cardId == null || cardId.isBlank()) {
            throw new IllegalArgumentException("cardId must not be null or blank");
        }
        atm.reset();
        atm.setCardId(cardId);
        atm.touchActivity();
        atm.setState(ATM.CARD_INSERTED_STATE);
    }

    @Override public void enterPin(ATM atm, String pin) { throw new IllegalStateException("Insert a card first"); }
    @Override public AccountBalances checkBalance(ATM atm) { throw new IllegalStateException("Insert a card first"); }
    @Override public void requestWithdrawal(ATM atm, long amount) { throw new IllegalStateException("Insert a card first"); }
    @Override public void dispense(ATM atm) { throw new IllegalStateException("No active session"); }
    @Override public void ejectCard(ATM atm) { /* Benign no-op */ }
}

final class CardInsertedState implements ATMState {
    @Override
    public void insertCard(ATM atm, String cardId) {
        throw new IllegalStateException("A card is already inserted, eject it first");
    }

    @Override
    public void enterPin(ATM atm, String pin) {
        atm.touchActivity();
        String cardId = atm.getCardId();
        String accountId = atm.getBank().getAccountId(cardId);
        if (accountId == null) {
            atm.getCardReader().ejectCard(cardId);
            atm.reset();
            atm.setState(ATM.IDLE_STATE);
            throw new IllegalStateException("Unrecognized card, ejected");
        }

        if (atm.getBank().validatePin(cardId, pin)) {
            atm.setAccountId(accountId);
            atm.setPinAttempts(0);
            atm.setState(ATM.PIN_VALIDATED_STATE);
            return;
        }

        atm.setPinAttempts(atm.getPinAttempts() + 1);
        if (atm.getPinAttempts() >= 3) {
            atm.getCardReader().retainCard(cardId);
            atm.reset();
            atm.setState(ATM.IDLE_STATE);
            throw new IllegalStateException("Incorrect PIN 3 times, card retained");
        }
        int remaining = 3 - atm.getPinAttempts();
        throw new IllegalStateException("Incorrect PIN, " + remaining + " attempt(s) remaining");
    }

    @Override public AccountBalances checkBalance(ATM atm) { throw new IllegalStateException("Enter PIN first"); }
    @Override public void requestWithdrawal(ATM atm, long amount) { throw new IllegalStateException("Enter PIN first"); }
    @Override public void dispense(ATM atm) { throw new IllegalStateException("No withdrawal in progress"); }

    @Override
    public void ejectCard(ATM atm) {
        atm.getCardReader().ejectCard(atm.getCardId());
        atm.reset();
        atm.setState(ATM.IDLE_STATE);
    }
}

final class PinValidatedState implements ATMState {
    @Override public void insertCard(ATM atm, String cardId) { throw new IllegalStateException("A card is already inserted, eject it first"); }
    @Override public void enterPin(ATM atm, String pin) { throw new IllegalStateException("PIN already validated for this session"); }

    @Override
    public AccountBalances checkBalance(ATM atm) {
        atm.touchActivity();
        return atm.getBank().getBalances(atm.getAccountId());
    }

    @Override
    public void requestWithdrawal(ATM atm, long amount) {
        atm.touchActivity();
        // 1. Pure local feasibility check (no network call, no state mutated).
        Map<NoteType, Integer> breakdown = atm.getCashDispenser().planDispense(amount);

        // 2. Authoritative atomic check + reservation on the bank side.
        String txId = UUID.randomUUID().toString();
        String holdId = atm.getBank().holdFunds(txId, atm.getAccountId(), amount);

        atm.setPendingTxId(txId);
        atm.setPendingHoldId(holdId);
        atm.setPendingAmount(amount);
        atm.setPendingBreakdown(breakdown);
        atm.setState(ATM.WITHDRAWING_STATE);
        atm.getCurrentState().dispense(atm);
    }

    @Override public void dispense(ATM atm) { throw new IllegalStateException("No withdrawal in progress"); }

    @Override
    public void ejectCard(ATM atm) {
        atm.getCardReader().ejectCard(atm.getCardId());
        atm.reset();
        atm.setState(ATM.IDLE_STATE);
    }
}

final class WithdrawingState implements ATMState {
    @Override public void insertCard(ATM atm, String cardId) { throw new IllegalStateException("Transaction in progress, please wait"); }
    @Override public void enterPin(ATM atm, String pin) { throw new IllegalStateException("Transaction in progress, please wait"); }
    @Override public AccountBalances checkBalance(ATM atm) { throw new IllegalStateException("Transaction in progress, please wait"); }
    @Override public void requestWithdrawal(ATM atm, long amount) { throw new IllegalStateException("Transaction in progress, please wait"); }
    @Override public void ejectCard(ATM atm) { throw new IllegalStateException("Cannot eject card, transaction in progress"); }

    @Override
    public void dispense(ATM atm) {
        String txId = atm.getPendingTxId();
        String holdId = atm.getPendingHoldId();
        long requestedAmount = atm.getPendingAmount();
        Map<NoteType, Integer> breakdown = atm.getPendingBreakdown();

        DispenseOutcome outcome = atm.getCashDispenser().dispense(breakdown);
        atm.clearPending();

        switch (outcome) {
            case DispenseOutcome.Success s -> {
                atm.getOutbox().record(new PendingSettlement(
                        txId, holdId, SettlementAction.COMMIT_HOLD, requestedAmount));
                atm.setLastResult(new WithdrawalResult(requestedAmount, s.dispensed()));
                atm.setState(ATM.PIN_VALIDATED_STATE);
                try {
                    atm.getBank().commitHold(txId, holdId);
                    atm.getOutbox().markResolved(txId);
                } catch (TransientBankException transientError) {
                    // Outbox worker retries commitHold(txId, holdId) idempotently.
                }
            }
            case DispenseOutcome.FailedNoCashMoved f -> {
                atm.getOutbox().record(new PendingSettlement(
                        txId, holdId, SettlementAction.RELEASE_HOLD, 0L));
                atm.setState(ATM.PIN_VALIDATED_STATE);
                try {
                    atm.getBank().releaseHold(txId, holdId);
                    atm.getOutbox().markResolved(txId);
                } catch (TransientBankException transientError) {
                    // Outbox worker retries releaseHold(txId, holdId) idempotently.
                }
                throw new IllegalStateException("Dispense failed (" + f.reason() + "); no funds debited");
            }
            case DispenseOutcome.PartialJam p -> {
                long partialAmount = p.dispensedSoFar().entrySet().stream()
                        .mapToLong(e -> (long) e.getKey().value * e.getValue()).sum();
                atm.getOutbox().record(new PendingSettlement(
                        txId, holdId, SettlementAction.PARTIAL_JAM_AUDIT, partialAmount));
                atm.getCardReader().ejectCard(atm.getCardId());
                atm.reset();
                atm.setState(ATM.OUT_OF_SERVICE_STATE);
                throw new IllegalStateException(
                        "Hardware jam during dispense; ATM locked for reconciliation, ref " + txId);
            }
        }
    }
}

final class OutOfServiceState implements ATMState {
    @Override public void insertCard(ATM atm, String cardId) { throw new IllegalStateException("ATM is out of service"); }
    @Override public void enterPin(ATM atm, String pin) { throw new IllegalStateException("ATM is out of service"); }
    @Override public AccountBalances checkBalance(ATM atm) { throw new IllegalStateException("ATM is out of service"); }
    @Override public void requestWithdrawal(ATM atm, long amount) { throw new IllegalStateException("ATM is out of service"); }
    @Override public void dispense(ATM atm) { throw new IllegalStateException("ATM is out of service"); }
    @Override public void ejectCard(ATM atm) { /* No active card */ }
}

public class ATM {
    public static final ATMState IDLE_STATE = new IdleState();
    public static final ATMState CARD_INSERTED_STATE = new CardInsertedState();
    public static final ATMState PIN_VALIDATED_STATE = new PinValidatedState();
    public static final ATMState WITHDRAWING_STATE = new WithdrawingState();
    public static final ATMState OUT_OF_SERVICE_STATE = new OutOfServiceState();

    private final CashDispenser cashDispenser;
    private final BankService bank;
    private final CardReader cardReader;
    private final SettlementOutbox outbox;
    private ATMState currentState = IDLE_STATE;

    private String cardId;
    private String accountId;
    private int pinAttempts;
    private long lastActivityNanos;

    private String pendingTxId;
    private String pendingHoldId;
    private long pendingAmount;
    private Map<NoteType, Integer> pendingBreakdown;

    private WithdrawalResult lastResult;

    public ATM(CashDispenser cashDispenser, BankService bank,
               CardReader cardReader, SettlementOutbox outbox) {
        this.cashDispenser = Objects.requireNonNull(cashDispenser, "cashDispenser");
        this.bank = Objects.requireNonNull(bank, "bank");
        this.cardReader = Objects.requireNonNull(cardReader, "cardReader");
        this.outbox = Objects.requireNonNull(outbox, "outbox");
    }

    public synchronized void insertCard(String cardId) { currentState.insertCard(this, cardId); }
    public synchronized void enterPin(String pin) { currentState.enterPin(this, pin); }
    public synchronized AccountBalances checkBalance() { return currentState.checkBalance(this); }
    public synchronized void requestWithdrawal(long amount) { currentState.requestWithdrawal(this, amount); }
    public synchronized void ejectCard() { currentState.ejectCard(this); }
    public synchronized WithdrawalResult getLastResult() { return lastResult; }
    public synchronized ATMState getCurrentState() { return currentState; }

    public synchronized void onSessionTimeout(long nowNanos, long timeoutNanos) {
        if ((currentState == CARD_INSERTED_STATE || currentState == PIN_VALIDATED_STATE)
                && nowNanos - lastActivityNanos >= timeoutNanos) {
            cardReader.ejectCard(cardId);
            reset();
            currentState = IDLE_STATE;
        }
    }

    public synchronized void technicianRefill(Map<NoteType, Integer> notes) {
        if (currentState != IDLE_STATE && currentState != OUT_OF_SERVICE_STATE) {
            throw new IllegalStateException("Cannot refill while a customer session is active");
        }
        cashDispenser.refill(notes);
    }

    public synchronized void technicianClearOutOfService() {
        if (currentState == OUT_OF_SERVICE_STATE) {
            reset();
            currentState = IDLE_STATE;
        }
    }

    // Package-private mutators so external callers cannot bypass the state machine.
    void reset() {
        this.cardId = null;
        this.accountId = null;
        this.pinAttempts = 0;
        this.lastActivityNanos = 0L;
        this.lastResult = null;
        clearPending();
    }

    void clearPending() {
        this.pendingTxId = null;
        this.pendingHoldId = null;
        this.pendingAmount = 0L;
        this.pendingBreakdown = null;
    }

    void touchActivity() { this.lastActivityNanos = System.nanoTime(); }
    void setState(ATMState state) { this.currentState = state; }
    String getCardId() { return cardId; }
    void setCardId(String cardId) { this.cardId = cardId; }
    String getAccountId() { return accountId; }
    void setAccountId(String accountId) { this.accountId = accountId; }
    int getPinAttempts() { return pinAttempts; }
    void setPinAttempts(int pinAttempts) { this.pinAttempts = pinAttempts; }
    String getPendingTxId() { return pendingTxId; }
    void setPendingTxId(String pendingTxId) { this.pendingTxId = pendingTxId; }
    String getPendingHoldId() { return pendingHoldId; }
    void setPendingHoldId(String pendingHoldId) { this.pendingHoldId = pendingHoldId; }
    long getPendingAmount() { return pendingAmount; }
    void setPendingAmount(long pendingAmount) { this.pendingAmount = pendingAmount; }
    Map<NoteType, Integer> getPendingBreakdown() { return pendingBreakdown; }
    void setPendingBreakdown(Map<NoteType, Integer> pendingBreakdown) { this.pendingBreakdown = pendingBreakdown; }
    void setLastResult(WithdrawalResult lastResult) { this.lastResult = lastResult; }
    CashDispenser getCashDispenser() { return cashDispenser; }
    BankService getBank() { return bank; }
    CardReader getCardReader() { return cardReader; }
    SettlementOutbox getOutbox() { return outbox; }
}
