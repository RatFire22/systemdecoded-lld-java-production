package in.systemdecoded.lld.messagequeue;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.locks.ReentrantLock;

final class Message {
    final String key;   // nullable
    final String value;
    final long producedAtMillis;

    Message(String key, String value, long producedAtMillis) {
        this.key = key;
        this.value = value;
        this.producedAtMillis = producedAtMillis;
    }

    @Override
    public String toString() {
        return "Message{key=" + key + ", value=" + value + "}";
    }
}

// One node in the lock-free append-only log. `next` is CAS'd via an
// AtomicReferenceFieldUpdater, the same mechanism java.util.concurrent's own
// lock-free queues use internally.
final class LogNode {
    final Message message; // null only for the head sentinel
    final long offset;     // -1 for the head sentinel
    volatile LogNode next;

    LogNode(Message message, long offset) {
        this.message = message;
        this.offset = offset;
    }
}

// A genuinely lock-free (CAS-based, no locks anywhere) multi-producer
// append-only log — the Michael-Scott lock-free queue algorithm, adapted so
// each node's OFFSET is assigned as an inherent side effect of the SAME CAS
// that links it into the chain, rather than reserved separately beforehand.
//
// That distinction matters and is the actual subtlety here. A tempting but
// WRONG design is: reserve the next offset via AtomicLong.getAndIncrement(),
// then separately append to a ConcurrentLinkedQueue. Those are two
// independent atomic operations — nothing stops the thread that reserved
// offset 6 from finishing its enqueue before the thread that reserved offset
// 5, leaving the queue's actual order inconsistent with offset order. Tying
// the offset to the CAS that performs the linking closes that gap: whichever
// thread's CAS on `currentTail.next` succeeds is, by construction, exactly
// the one whose node becomes reachable at that position — there is no
// separate reservation step to race against.
final class LockFreePartitionLog {
    private static final AtomicReferenceFieldUpdater<LogNode, LogNode> NEXT_UPDATER =
            AtomicReferenceFieldUpdater.newUpdater(LogNode.class, LogNode.class, "next");

    volatile LogNode head = new LogNode(null, -1); // sentinel; advances on trimBefore()
    private final AtomicReference<LogNode> tail = new AtomicReference<>(head);
    private final AtomicLong casRetries = new AtomicLong(0);
    volatile Runnable testRaceWidener = () -> { };

    long append(Message message) {
        return appendNode(message).offset;
    }

    LogNode appendNode(Message message) {
        while (true) {
            LogNode currentTail = tail.get();
            testRaceWidener.run();
            LogNode next = currentTail.next;
            if (next == null) {
                long newOffset = currentTail.offset + 1;
                LogNode newNode = new LogNode(message, newOffset);
                if (NEXT_UPDATER.compareAndSet(currentTail, null, newNode)) {
                    tail.compareAndSet(currentTail, newNode);
                    return newNode;
                }
                casRetries.incrementAndGet();
            } else {
                tail.compareAndSet(currentTail, next);
            }
        }
    }

    void trimBefore(long minOffset) {
        LogNode curr = head;
        while (curr.next != null && curr.next.offset < minOffset) {
            curr = curr.next;
        }
        head = curr;
    }

    long casRetryCount() { return casRetries.get(); }
}

final class PartitionCursor {
    private LogNode current;

    PartitionCursor(LogNode startNode) {
        this.current = startNode;
    }

    // Peek without advancing — fixes AT_LEAST_ONCE message skip on in-process retries
    LogNode peekNext() {
        return current.next;
    }

    void advanceTo(LogNode next) {
        this.current = next;
    }

    Message poll() {
        LogNode next = current.next;
        if (next == null) return null;
        current = next;
        return next.message;
    }

    long lastOffsetRead() {
        return current.offset;
    }
}

interface PartitionObserver {
    void onMessageAppended(int partitionIndex, long offset);
}

final class Partition {
    private static final int INDEX_STRIDE = 1024;

    final int index;
    private final LockFreePartitionLog log = new LockFreePartitionLog();
    private final ConcurrentHashMap<Long, LogNode> sparseIndex = new ConcurrentHashMap<>();
    private final List<PartitionObserver> observers = new CopyOnWriteArrayList<>();

    private final Object notifyMonitor = new Object();
    private final AtomicInteger activeWaiters = new AtomicInteger(0);

    Partition(int index) {
        this.index = index;
        // Fast path: only acquires notifyMonitor when activeWaiters > 0 (zero-waiter appends stay 100% lock-free)
        observers.add((partitionIndex, offset) -> {
            if (activeWaiters.get() > 0) {
                synchronized (notifyMonitor) {
                    notifyMonitor.notifyAll();
                }
            }
        });
    }

    long append(Message message) {
        LogNode appended = log.appendNode(message);
        if ((appended.offset & (INDEX_STRIDE - 1)) == 0L) {
            sparseIndex.put(appended.offset, appended);
        }
        for (PartitionObserver o : observers) {
            try {
                o.onMessageAppended(index, appended.offset);
            } catch (Throwable ignored) {
                // Isolate faulty external observers from already-committed appends
            }
        }
        return appended.offset;
    }

    void attach(PartitionObserver observer) {
        observers.add(observer);
    }

    void trimBefore(long minOffset) {
        log.trimBefore(minOffset);
        sparseIndex.keySet().removeIf(k -> k < minOffset);
    }

    PartitionCursor newCursor() {
        return new PartitionCursor(log.head);
    }

    // Near-O(1) seek using sparseIndex instead of O(N) walk from offset 0
    PartitionCursor cursorAtCommitted(long committedOffset) {
        long anchorOffset = (committedOffset >= 0)
                ? (committedOffset / INDEX_STRIDE) * INDEX_STRIDE
                : -1L;
        LogNode start = (anchorOffset >= 0)
                ? sparseIndex.getOrDefault(anchorOffset, log.head)
                : log.head;
        PartitionCursor cursor = new PartitionCursor(start);
        while (cursor.lastOffsetRead() < committedOffset) {
            if (cursor.poll() == null) break;
        }
        return cursor;
    }

    long casRetryCount() { return log.casRetryCount(); }
    void setTestRaceWidener(Runnable widener) { log.testRaceWidener = widener; }
    Message poll(PartitionCursor cursor) { return cursor.poll(); }

    // Monotonic nanoTime wait + activeWaiters tracking (immune to NTP jumps, no lost wakeups)
    Message pollBlocking(PartitionCursor cursor, long timeoutMillis) throws InterruptedException {
        Message m = cursor.poll();
        if (m != null) return m;

        long deadlineNanos = System.nanoTime() + Math.max(0L, TimeUnit.MILLISECONDS.toNanos(timeoutMillis));
        activeWaiters.incrementAndGet();
        try {
            synchronized (notifyMonitor) {
                while (true) {
                    m = cursor.poll(); // Re-check AFTER incrementing activeWaiters
                    if (m != null) return m;
                    long remainingNanos = deadlineNanos - System.nanoTime();
                    if (remainingNanos <= 0L) return null;
                    notifyMonitor.wait(remainingNanos / 1_000_000L, (int) (remainingNanos % 1_000_000L));
                }
            }
        } finally {
            activeWaiters.decrementAndGet();
        }
    }
}

// ---------- Strategy: partition routing ----------
// Real Kafka's default partitioner is a hybrid (hash the key if present,
// otherwise round-robin/sticky). Implemented here as two separate, single-
// behavior strategies instead of one hybrid — each is simpler to reason
// about and test in isolation, and the hybrid behavior is trivially
// recoverable by having a caller check for a null key itself if wanted. The
// substitutability is the actual point of Strategy here, not cleverness.
interface PartitionStrategy {
    int assignPartition(String key, int partitionCount);
}

// Same key ALWAYS lands on the same partition — the real Kafka guarantee
// that preserves per-key ordering (all events for one user/order/entity are
// strictly ordered relative to each other, since they're all in one log).
class KeyHashPartitionStrategy implements PartitionStrategy {
    @Override
    public int assignPartition(String key, int partitionCount) {
        if (key == null) {
            throw new IllegalArgumentException("KeyHashPartitionStrategy requires a non-null key");
        }
        return Math.floorMod(key.hashCode(), partitionCount);
    }
}

// Ignores the key entirely and rotates through partitions — for even
// distribution when per-key ordering isn't a requirement.
class RoundRobinPartitionStrategy implements PartitionStrategy {
    private final AtomicLong counter = new AtomicLong(0);

    @Override
    public int assignPartition(String key, int partitionCount) {
        return (int) Math.floorMod(counter.getAndIncrement(), partitionCount);
    }
}

final class Topic {
    final String name;
    final List<Partition> partitions;
    private final PartitionStrategy partitionStrategy;

    Topic(String name, int partitionCount, PartitionStrategy partitionStrategy) {
        this.name = name;
        this.partitionStrategy = partitionStrategy;
        List<Partition> ps = new ArrayList<>();
        for (int i = 0; i < partitionCount; i++) ps.add(new Partition(i));
        this.partitions = Collections.unmodifiableList(ps);
    }

    // Returns {partitionIndex, offset}.
    long[] send(String key, String value) {
        int partitionIndex = partitionStrategy.assignPartition(key, partitions.size());
        long offset = partitions.get(partitionIndex).append(new Message(key, value, System.currentTimeMillis()));
        return new long[]{partitionIndex, offset};
    }
}

// A consumer group: partitions of the topic are assigned EXCLUSIVELY across
// the group's CURRENT members (Kafka's core parallelism-with-exclusivity
// rule) — every partition has exactly one owner within a group at all
// times, and different groups are fully independent of each other (each
// gets its own copy of the full stream via its own cursors).
//
// Rebalancing here is deliberately simple and disclosed as such: a
// deterministic round-robin re-assignment of ALL partitions across the
// CURRENT member set, recomputed on every join/leave. Real Kafka's protocol
// (group coordinator, generation IDs, sticky/cooperative assignment to
// avoid unnecessary reassignment churn) is materially more complex and out
// of scope — the property this DOES guarantee and that actually matters for
// correctness is the one tested here: at every point, the assigned
// partitions across all current members are an exact, non-overlapping,
// gap-free partition of the full partition set.
final class ConsumerGroup {
    record GroupEpoch(long generationId, Map<String, Set<Integer>> assignments) {
        boolean owns(String consumerId, int partition) {
            return assignments.getOrDefault(consumerId, Set.of()).contains(partition);
        }
    }

    final String name;
    private final Topic topic;
    private final Set<String> memberIds = new TreeSet<>();
    private final AtomicReference<GroupEpoch> epochRef =
            new AtomicReference<>(new GroupEpoch(0L, Map.of()));
    private final Map<Integer, AtomicLong> committedOffsets = new ConcurrentHashMap<>();
    private final ReentrantLock rebalanceLock = new ReentrantLock();

    ConsumerGroup(String name, Topic topic) {
        this.name = name;
        this.topic = topic;
        for (int i = 0; i < topic.partitions.size(); i++) {
            committedOffsets.put(i, new AtomicLong(-1L));
        }
    }

    GroupEpoch currentEpoch() {
        return epochRef.get(); // Lock-free immutable snapshot
    }

    long join(String consumerId) {
        rebalanceLock.lock();
        try {
            memberIds.add(consumerId);
            return rebalanceLocked();
        } finally {
            rebalanceLock.unlock();
        }
    }

    long leave(String consumerId) {
        rebalanceLock.lock();
        try {
            memberIds.remove(consumerId);
            return rebalanceLocked();
        } finally {
            rebalanceLock.unlock();
        }
    }

    private long rebalanceLocked() {
        long nextGen = epochRef.get().generationId() + 1L;
        if (memberIds.isEmpty()) {
            epochRef.set(new GroupEpoch(nextGen, Map.of()));
            return nextGen;
        }
        List<String> sorted = new ArrayList<>(memberIds);
        Map<String, Set<Integer>> next = new HashMap<>(sorted.size() * 2);
        for (String m : sorted) next.put(m, new HashSet<>());
        for (int p = 0; p < topic.partitions.size(); p++) {
            next.get(sorted.get(p % sorted.size())).add(p);
        }
        Map<String, Set<Integer>> immutable = new HashMap<>(next.size() * 2);
        next.forEach((k, v) -> immutable.put(k, Set.copyOf(v)));
        epochRef.set(new GroupEpoch(nextGen, Map.copyOf(immutable)));
        return nextGen;
    }

    Set<Integer> assignedPartitions(String consumerId) {
        return epochRef.get().assignments().getOrDefault(consumerId, Set.of());
    }

    Set<String> members() {
        return epochRef.get().assignments().keySet();
    }

    long committedOffset(int partition) {
        return committedOffsets.get(partition).get();
    }

    // Fenced, monotonic commit: rejects zombie consumers & never rewinds committed offset
    boolean commit(String consumerId, long expectedGeneration, int partition, long offset) {
        GroupEpoch epoch = epochRef.get();
        if (epoch.generationId() != expectedGeneration || !epoch.owns(consumerId, partition)) {
            return false;
        }
        committedOffsets.get(partition).accumulateAndGet(offset, Math::max);
        return true;
    }
}

enum DeliveryMode { AT_LEAST_ONCE, AT_MOST_ONCE }

interface MessageProcessor {
    void process(Message message) throws Exception;
}

final class GroupConsumer {
    final String id;
    private final ConsumerGroup group;
    private final Topic topic;
    private final DeliveryMode mode;
    private final Map<Integer, PartitionCursor> cursors = new ConcurrentHashMap<>();
    private volatile long syncedGenerationId;

    GroupConsumer(String id, ConsumerGroup group, Topic topic, DeliveryMode mode) {
        this.id = id;
        this.group = group;
        this.topic = topic;
        this.mode = mode;
        this.syncedGenerationId = group.join(id);
    }

    void leave() {
        cursors.clear();
        group.leave(id);
    }

    private PartitionCursor cursorFor(int partition, long currentGen) {
        // Invalidate stale cursors whenever a rebalance occurs
        if (syncedGenerationId != currentGen) {
            cursors.clear();
            syncedGenerationId = currentGen;
        }
        return cursors.computeIfAbsent(partition, p ->
                topic.partitions.get(p).cursorAtCommitted(group.committedOffset(p)));
    }

    boolean processNext(int partition, MessageProcessor processor) throws Exception {
        ConsumerGroup.GroupEpoch epoch = group.currentEpoch();
        if (!epoch.owns(id, partition)) return false;

        PartitionCursor cursor = cursorFor(partition, epoch.generationId());
        LogNode nextNode = cursor.peekNext(); // Peek without advancing yet
        if (nextNode == null) return false;

        if (mode == DeliveryMode.AT_MOST_ONCE) {
            if (!group.commit(id, epoch.generationId(), partition, nextNode.offset)) {
                cursors.remove(partition);
                return false;
            }
            cursor.advanceTo(nextNode);
            processor.process(nextNode.message);
        } else {
            // AT_LEAST_ONCE: process FIRST; advance cursor & commit ONLY on success
            processor.process(nextNode.message);
            if (!group.commit(id, epoch.generationId(), partition, nextNode.offset)) {
                cursors.remove(partition);
                return false;
            }
            cursor.advanceTo(nextNode);
        }
        return true;
    }
}

// Thin, deliberately un-clever wrapper — the actual producer-side logic
// (partition routing, appending) already lives in Topic/Partition. Kept as
// its own class because "Producer" is a first-class participant in the
// Producer-Consumer pattern this problem names, and giving it a real
// identity (rather than having callers hit Topic directly) is what that
// pattern actually asks for here.
final class Producer {
    private final Topic topic;

    Producer(Topic topic) {
        this.topic = topic;
    }

    long[] send(String key, String value) {
        return topic.send(key, value);
    }
}
