package in.systemdecoded.lld.messagequeue;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.locks.*;

class MessageQueueSystem {

    // --- Core Value Types ---

    public record Message(String key, String value, long producedAtMillis) {
        public Message {
            if (value == null) {
                throw new IllegalArgumentException("Message payload (value) must not be null");
            }
        }
    }

    public record LogEntry(long offset, Message message) {}

    public record ProduceResult(int partition, long offset) {}

    public enum DeliveryMode {
        AT_LEAST_ONCE,
        AT_MOST_ONCE
    }

    @FunctionalInterface
    public interface MessageProcessor {
        void process(Message message) throws Exception;
    }

    @FunctionalInterface
    public interface PartitionObserver {
        void onMessageAppended(int partitionIndex, long offset);
    }

    // --- Lock-Free Append-Only Log (Michael-Scott CAS + Bound Offset) ---

    static final class LogNode {
        final Message message; // null only for initial head sentinel
        final long offset;     // -1 for initial head sentinel
        volatile LogNode next;

        LogNode(Message message, long offset) {
            this.message = message;
            this.offset = offset;
        }
    }

    static final class LockFreePartitionLog {
        private static final AtomicReferenceFieldUpdater<LogNode, LogNode> NEXT_UPDATER =
                AtomicReferenceFieldUpdater.newUpdater(LogNode.class, LogNode.class, "next");

        volatile LogNode head = new LogNode(null, -1L);
        private final AtomicReference<LogNode> tail = new AtomicReference<>(head);
        volatile Runnable testRaceWidener = () -> {};

        LogNode appendNode(Message message) {
            Objects.requireNonNull(message, "message must not be null");
            while (true) {
                LogNode currentTail = tail.get();
                testRaceWidener.run();
                LogNode next = currentTail.next;
                if (next == null) {
                    long newOffset = currentTail.offset + 1L;
                    LogNode newNode = new LogNode(message, newOffset);
                    if (NEXT_UPDATER.compareAndSet(currentTail, null, newNode)) {
                        tail.compareAndSet(currentTail, newNode);
                        return newNode;
                    }
                } else {
                    tail.compareAndSet(currentTail, next);
                }
            }
        }

        long latestOffset() {
            LogNode t = tail.get();
            while (t.next != null) {
                t = t.next;
            }
            return t.offset;
        }

        long earliestAvailableOffset() {
            return head.offset + 1L;
        }

        void trimBefore(long minOffset) {
            if (minOffset < 0L) {
                throw new IllegalArgumentException("minOffset must be non-negative: " + minOffset);
            }
            LogNode curr = head;
            while (curr.next != null && curr.next.offset < minOffset) {
                curr = curr.next;
            }
            head = curr;
        }
    }

    static final class PartitionCursor {
        private LogNode current;

        PartitionCursor(LogNode startNode) {
            this.current = Objects.requireNonNull(startNode, "startNode must not be null");
        }

        LogNode peekNext() {
            return current.next;
        }

        void advanceTo(LogNode next) {
            this.current = Objects.requireNonNull(next, "next node must not be null");
        }

        LogEntry poll() {
            LogNode next = current.next;
            if (next == null) {
                return null;
            }
            current = next;
            return new LogEntry(next.offset, next.message);
        }

        long lastOffsetRead() {
            return current.offset;
        }
    }

    // --- Partition (Log + Sparse Index + Condition Wakeup Observer + Shutdown) ---

    public static final class Partition {
        private static final int INDEX_STRIDE = 1024;

        public final int index;
        private final LockFreePartitionLog log = new LockFreePartitionLog();
        private final ConcurrentHashMap<Long, LogNode> sparseIndex = new ConcurrentHashMap<>();
        private final List<PartitionObserver> observers = new CopyOnWriteArrayList<>();

        private final ReentrantLock wakeupLock = new ReentrantLock();
        private final Condition dataAvailable = wakeupLock.newCondition();
        private final AtomicInteger activeWaiters = new AtomicInteger(0);
        private volatile boolean closed = false;

        Partition(int index) {
            if (index < 0) {
                throw new IllegalArgumentException("Partition index must be >= 0");
            }
            this.index = index;
            // Wakeup is registered as a true PartitionObserver, gated by activeWaiters
            // so zero-waiter appends stay 100% lock-free.
            observers.add((partitionIndex, offset) -> {
                if (activeWaiters.get() > 0) {
                    wakeupLock.lock();
                    try {
                        dataAvailable.signalAll();
                    } finally {
                        wakeupLock.unlock();
                    }
                }
            });
        }

        long append(Message message) {
            if (closed) {
                throw new IllegalStateException("Partition " + index + " is shut down");
            }
            LogNode appended = log.appendNode(message);
            if ((appended.offset & (INDEX_STRIDE - 1)) == 0L) {
                sparseIndex.put(appended.offset, appended);
            }
            for (PartitionObserver observer : observers) {
                try {
                    observer.onMessageAppended(index, appended.offset);
                } catch (Throwable ignored) {
                    // Isolate faulty external observers from already-committed appends
                }
            }
            return appended.offset;
        }

        public void attach(PartitionObserver observer) {
            Objects.requireNonNull(observer, "observer must not be null");
            observers.add(observer);
        }

        public void trimBefore(long minOffset) {
            log.trimBefore(minOffset);
            sparseIndex.keySet().removeIf(k -> k < minOffset);
        }

        public long earliestOffset() {
            return log.earliestAvailableOffset();
        }

        public long latestOffset() {
            return log.latestOffset();
        }

        public boolean isClosed() {
            return closed;
        }

        void shutdown() {
            closed = true;
            wakeupLock.lock();
            try {
                dataAvailable.signalAll();
            } finally {
                wakeupLock.unlock();
            }
        }

        PartitionCursor cursorAtCommitted(long committedOffset) {
            if (committedOffset < -1L) {
                throw new IllegalArgumentException("committedOffset must be >= -1: " + committedOffset);
            }
            LogNode headSnapshot = log.head;
            long effectiveTarget = Math.max(committedOffset, headSnapshot.offset);
            long anchorOffset = (effectiveTarget >= 0L)
                    ? (effectiveTarget / INDEX_STRIDE) * INDEX_STRIDE
                    : -1L;
            LogNode start = (anchorOffset >= 0L)
                    ? sparseIndex.getOrDefault(anchorOffset, headSnapshot)
                    : headSnapshot;
            if (start.offset > effectiveTarget) {
                start = headSnapshot;
            }
            PartitionCursor cursor = new PartitionCursor(start);
            while (cursor.lastOffsetRead() < effectiveTarget) {
                if (cursor.poll() == null) {
                    break;
                }
            }
            return cursor;
        }

        List<LogEntry> pollBatch(PartitionCursor cursor, int maxBatchSize) {
            if (maxBatchSize <= 0) {
                throw new IllegalArgumentException("maxBatchSize must be > 0: " + maxBatchSize);
            }
            List<LogEntry> batch = new ArrayList<>();
            while (batch.size() < maxBatchSize) {
                LogEntry entry = cursor.poll();
                if (entry == null) {
                    break;
                }
                batch.add(entry);
            }
            return batch;
        }

        List<LogEntry> pollBlocking(PartitionCursor cursor, int maxBatchSize, long timeoutMillis)
                throws InterruptedException {
            Objects.requireNonNull(cursor, "cursor must not be null");
            if (maxBatchSize <= 0) {
                throw new IllegalArgumentException("maxBatchSize must be > 0: " + maxBatchSize);
            }
            if (timeoutMillis < 0L) {
                throw new IllegalArgumentException("timeoutMillis must be >= 0: " + timeoutMillis);
            }
            if (closed) {
                return List.of();
            }
            List<LogEntry> batch = pollBatch(cursor, maxBatchSize);
            if (!batch.isEmpty() || timeoutMillis == 0L) {
                return batch;
            }

            long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
            activeWaiters.incrementAndGet();
            try {
                wakeupLock.lockInterruptibly();
                try {
                    while (!closed) {
                        batch = pollBatch(cursor, maxBatchSize);
                        if (!batch.isEmpty()) {
                            return batch;
                        }
                        long remainingNanos = deadlineNanos - System.nanoTime();
                        if (remainingNanos <= 0L) {
                            return List.of();
                        }
                        dataAvailable.awaitNanos(remainingNanos);
                    }
                    return List.of();
                } finally {
                    wakeupLock.unlock();
                }
            } finally {
                activeWaiters.decrementAndGet();
            }
        }

        void setTestRaceWidener(Runnable widener) {
            log.testRaceWidener = Objects.requireNonNull(widener, "widener must not be null");
        }
    }

    // --- Strategy: Partition Routing ---

    public interface PartitionStrategy {
        int assignPartition(String key, int partitionCount);
    }

    public static final class KeyHashPartitionStrategy implements PartitionStrategy {
        @Override
        public int assignPartition(String key, int partitionCount) {
            if (partitionCount <= 0) {
                throw new IllegalArgumentException("partitionCount must be > 0: " + partitionCount);
            }
            if (key == null || key.isBlank()) {
                throw new IllegalArgumentException("KeyHashPartitionStrategy requires a non-blank key");
            }
            // Use Math.floorMod instead of Math.abs(key.hashCode()) % partitionCount
            // to avoid negative indices when key.hashCode() == Integer.MIN_VALUE.
            return Math.floorMod(key.hashCode(), partitionCount);
        }
    }

    public static final class RoundRobinPartitionStrategy implements PartitionStrategy {
        private final AtomicLong counter = new AtomicLong(0L);

        @Override
        public int assignPartition(String key, int partitionCount) {
            if (partitionCount <= 0) {
                throw new IllegalArgumentException("partitionCount must be > 0: " + partitionCount);
            }
            return (int) Math.floorMod(counter.getAndIncrement(), partitionCount);
        }
    }

    // --- Strategy: Consumer Group Rebalancing ---

    public interface RebalanceStrategy {
        Map<String, Set<Integer>> assign(List<String> sortedMembers, int partitionCount);
    }

    public static final class RoundRobinRebalanceStrategy implements RebalanceStrategy {
        @Override
        public Map<String, Set<Integer>> assign(List<String> sortedMembers, int partitionCount) {
            if (partitionCount <= 0) {
                throw new IllegalArgumentException("partitionCount must be > 0: " + partitionCount);
            }
            if (sortedMembers.isEmpty()) {
                return Map.of();
            }
            Map<String, Set<Integer>> mutable = new HashMap<>(sortedMembers.size() * 2);
            for (String m : sortedMembers) {
                mutable.put(m, new HashSet<>());
            }
            for (int p = 0; p < partitionCount; p++) {
                mutable.get(sortedMembers.get(p % sortedMembers.size())).add(p);
            }
            Map<String, Set<Integer>> immutable = new HashMap<>(mutable.size() * 2);
            mutable.forEach((k, v) -> immutable.put(k, Set.copyOf(v)));
            return Map.copyOf(immutable);
        }
    }

    // --- Topic ---

    public static final class Topic {
        public final String name;
        public final List<Partition> partitions;
        private final PartitionStrategy partitionStrategy;

        Topic(String name, int partitionCount, PartitionStrategy partitionStrategy) {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("Topic name must not be null or blank");
            }
            if (partitionCount <= 0) {
                throw new IllegalArgumentException("partitionCount must be > 0: " + partitionCount);
            }
            this.name = name;
            this.partitionStrategy = Objects.requireNonNull(partitionStrategy, "partitionStrategy must not be null");
            List<Partition> ps = new ArrayList<>(partitionCount);
            for (int i = 0; i < partitionCount; i++) {
                ps.add(new Partition(i));
            }
            this.partitions = Collections.unmodifiableList(ps);
        }

        ProduceResult send(String key, String value) {
            if (value == null) {
                throw new IllegalArgumentException("Message payload (value) must not be null");
            }
            int partitionIndex = partitionStrategy.assignPartition(key, partitions.size());
            long offset = partitions.get(partitionIndex)
                    .append(new Message(key, value, System.currentTimeMillis()));
            return new ProduceResult(partitionIndex, offset);
        }

        public Partition partition(int index) {
            if (index < 0 || index >= partitions.size()) {
                throw new IllegalArgumentException("Invalid partition index " + index + " for topic " + name);
            }
            return partitions.get(index);
        }

        void shutdown() {
            for (Partition p : partitions) {
                p.shutdown();
            }
        }
    }

    // --- ConsumerGroup (Epoch Fencing + Exclusive Rebalancing + Monotonic Offsets) ---

    public static final class ConsumerGroup {
        public record GroupEpoch(long generationId, Map<String, Set<Integer>> assignments) {
            public boolean owns(String consumerId, int partition) {
                return assignments.getOrDefault(consumerId, Set.of()).contains(partition);
            }
        }

        public final String name;
        public final Topic topic;
        private final RebalanceStrategy rebalanceStrategy;
        private final Set<String> memberIds = new TreeSet<>();
        private final AtomicReference<GroupEpoch> epochRef =
                new AtomicReference<>(new GroupEpoch(0L, Map.of()));
        private final Map<Integer, AtomicLong> committedOffsets = new ConcurrentHashMap<>();
        private final ReentrantLock rebalanceLock = new ReentrantLock();

        ConsumerGroup(String name, Topic topic, RebalanceStrategy rebalanceStrategy) {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("ConsumerGroup name must not be null or blank");
            }
            this.name = name;
            this.topic = Objects.requireNonNull(topic, "topic must not be null");
            this.rebalanceStrategy = Objects.requireNonNull(rebalanceStrategy, "rebalanceStrategy must not be null");
            for (int i = 0; i < topic.partitions.size(); i++) {
                committedOffsets.put(i, new AtomicLong(-1L));
            }
        }

        public GroupEpoch currentEpoch() {
            return epochRef.get();
        }

        public long join(String consumerId) {
            validateId(consumerId, "consumerId");
            rebalanceLock.lock();
            try {
                if (!memberIds.add(consumerId)) {
                    throw new IllegalStateException(
                            "Duplicate consumer registration in group '" + name + "': " + consumerId);
                }
                return rebalanceLocked();
            } finally {
                rebalanceLock.unlock();
            }
        }

        public long leave(String consumerId) {
            validateId(consumerId, "consumerId");
            rebalanceLock.lock();
            try {
                if (!memberIds.remove(consumerId)) {
                    return epochRef.get().generationId();
                }
                return rebalanceLocked();
            } finally {
                rebalanceLock.unlock();
            }
        }

        private long rebalanceLocked() {
            long nextGen = epochRef.get().generationId() + 1L;
            List<String> sorted = new ArrayList<>(memberIds);
            Map<String, Set<Integer>> nextAssignments =
                    rebalanceStrategy.assign(sorted, topic.partitions.size());
            epochRef.set(new GroupEpoch(nextGen, nextAssignments));
            return nextGen;
        }

        public Set<Integer> assignedPartitions(String consumerId) {
            validateId(consumerId, "consumerId");
            return epochRef.get().assignments().getOrDefault(consumerId, Set.of());
        }

        public Set<String> members() {
            return epochRef.get().assignments().keySet();
        }

        public long committedOffset(int partition) {
            validatePartition(partition);
            return committedOffsets.get(partition).get();
        }

        public boolean commitOffset(String consumerId, long expectedGeneration, int partition, long offset) {
            validateId(consumerId, "consumerId");
            validatePartition(partition);
            long latest = topic.partitions.get(partition).latestOffset();
            if (offset < 0L || offset > latest) {
                throw new IllegalArgumentException(
                        "Invalid commit offset " + offset + " for partition " + partition + " (latest=" + latest + ")");
            }
            GroupEpoch epoch = epochRef.get();
            if (epoch.generationId() != expectedGeneration || !epoch.owns(consumerId, partition)) {
                return false; // Fence zombie/stale consumer
            }
            committedOffsets.get(partition).accumulateAndGet(offset, Math::max);
            return true;
        }

        public boolean seekOffset(String consumerId, long expectedGeneration, int partition, long targetNextOffset) {
            validateId(consumerId, "consumerId");
            validatePartition(partition);
            Partition p = topic.partitions.get(partition);
            long earliest = p.earliestOffset();
            long latest = p.latestOffset();
            if (targetNextOffset < 0L || targetNextOffset < earliest || targetNextOffset > latest + 1L) {
                throw new IllegalArgumentException(
                        "Invalid seek offset " + targetNextOffset + " for partition " + partition
                                + " (valid range [" + earliest + ", " + (latest + 1L) + "])");
            }
            GroupEpoch epoch = epochRef.get();
            if (epoch.generationId() != expectedGeneration || !epoch.owns(consumerId, partition)) {
                return false;
            }
            committedOffsets.get(partition).set(targetNextOffset - 1L);
            return true;
        }

        private void validatePartition(int partition) {
            if (partition < 0 || partition >= topic.partitions.size()) {
                throw new IllegalArgumentException(
                        "Partition " + partition + " out of range [0, " + (topic.partitions.size() - 1) + "]");
            }
        }

        private static void validateId(String val, String field) {
            if (val == null || val.isBlank()) {
                throw new IllegalArgumentException(field + " must not be null or blank");
            }
        }
    }

    // --- GroupConsumer, Producer, and MessageBroker ---

    public static final class GroupConsumer {
        public final String id;
        private final ConsumerGroup group;
        private final Topic topic;
        private final DeliveryMode mode;
        private final Map<Integer, PartitionCursor> cursors = new ConcurrentHashMap<>();
        private volatile long syncedGenerationId;

        public GroupConsumer(String id, ConsumerGroup group, Topic topic, DeliveryMode mode) {
            if (id == null || id.isBlank()) {
                throw new IllegalArgumentException("Consumer id must not be null or blank");
            }
            this.group = Objects.requireNonNull(group, "group must not be null");
            this.topic = Objects.requireNonNull(topic, "topic must not be null");
            if (group.topic != topic) {
                throw new IllegalArgumentException(
                        "ConsumerGroup '" + group.name + "' belongs to topic '" + group.topic.name
                                + "', not '" + topic.name + "'");
            }
            this.id = id;
            this.mode = Objects.requireNonNull(mode, "mode must not be null");
            this.syncedGenerationId = group.join(id);
        }

        public void leave() {
            cursors.clear();
            group.leave(id);
        }

        public long generationId() {
            return group.currentEpoch().generationId();
        }

        private PartitionCursor cursorFor(int partition, long currentGen) {
            if (syncedGenerationId != currentGen) {
                cursors.clear();
                syncedGenerationId = currentGen;
            }
            return cursors.computeIfAbsent(partition, p ->
                    topic.partitions.get(p).cursorAtCommitted(group.committedOffset(p)));
        }

        public List<LogEntry> poll(int partition, int maxBatchSize, long timeoutMillis) throws InterruptedException {
            if (partition < 0 || partition >= topic.partitions.size()) {
                throw new IllegalArgumentException("Partition out of range: " + partition);
            }
            if (maxBatchSize <= 0) {
                throw new IllegalArgumentException("maxBatchSize must be > 0: " + maxBatchSize);
            }
            if (timeoutMillis < 0L) {
                throw new IllegalArgumentException("timeoutMillis must be >= 0: " + timeoutMillis);
            }
            ConsumerGroup.GroupEpoch epoch = group.currentEpoch();
            if (!epoch.owns(id, partition)) {
                return List.of();
            }
            PartitionCursor cursor = cursorFor(partition, epoch.generationId());
            return topic.partitions.get(partition).pollBlocking(cursor, maxBatchSize, timeoutMillis);
        }

        public boolean commitOffset(int partition, long offset) {
            ConsumerGroup.GroupEpoch epoch = group.currentEpoch();
            boolean committed = group.commitOffset(id, epoch.generationId(), partition, offset);
            if (!committed) {
                cursors.remove(partition);
            }
            return committed;
        }

        public boolean seek(int partition, long targetNextOffset) {
            ConsumerGroup.GroupEpoch epoch = group.currentEpoch();
            boolean ok = group.seekOffset(id, epoch.generationId(), partition, targetNextOffset);
            if (ok) {
                cursors.put(partition, topic.partitions.get(partition).cursorAtCommitted(targetNextOffset - 1L));
            }
            return ok;
        }

        public boolean processNext(int partition, MessageProcessor processor) throws Exception {
            Objects.requireNonNull(processor, "processor must not be null");
            if (partition < 0 || partition >= topic.partitions.size()) {
                throw new IllegalArgumentException("Partition out of range: " + partition);
            }
            ConsumerGroup.GroupEpoch epoch = group.currentEpoch();
            if (!epoch.owns(id, partition)) {
                return false;
            }

            PartitionCursor cursor = cursorFor(partition, epoch.generationId());
            LogNode nextNode = cursor.peekNext();
            if (nextNode == null) {
                return false;
            }

            if (mode == DeliveryMode.AT_MOST_ONCE) {
                if (!group.commitOffset(id, epoch.generationId(), partition, nextNode.offset)) {
                    cursors.remove(partition);
                    return false;
                }
                cursor.advanceTo(nextNode);
                processor.process(nextNode.message);
            } else {
                processor.process(nextNode.message);
                if (!group.commitOffset(id, epoch.generationId(), partition, nextNode.offset)) {
                    cursors.remove(partition);
                    return false;
                }
                cursor.advanceTo(nextNode);
            }
            return true;
        }
    }

    public static final class Producer {
        private final Topic topic;

        public Producer(Topic topic) {
            this.topic = Objects.requireNonNull(topic, "topic must not be null");
        }

        public ProduceResult send(String key, String value) {
            return topic.send(key, value);
        }
    }

    public static final class MessageBroker {
        private final ConcurrentHashMap<String, Topic> topics = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, ConsumerGroup> groups = new ConcurrentHashMap<>();
        private volatile boolean closed = false;

        public Topic createTopic(String name, int partitionCount, PartitionStrategy strategy) {
            if (closed) {
                throw new IllegalStateException("MessageBroker is shut down");
            }
            Topic created = new Topic(name, partitionCount, strategy);
            Topic existing = topics.putIfAbsent(name, created);
            if (existing != null) {
                throw new IllegalStateException("Topic already exists: " + name);
            }
            return created;
        }

        public Topic getTopic(String name) {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("Topic name must not be null or blank");
            }
            Topic topic = topics.get(name);
            if (topic == null) {
                throw new NoSuchElementException("Topic not found: " + name);
            }
            return topic;
        }

        public ConsumerGroup createConsumerGroup(String groupName, String topicName, RebalanceStrategy rebalanceStrategy) {
            if (closed) {
                throw new IllegalStateException("MessageBroker is shut down");
            }
            Topic topic = getTopic(topicName);
            ConsumerGroup created = new ConsumerGroup(groupName, topic, rebalanceStrategy);
            ConsumerGroup existing = groups.putIfAbsent(groupName, created);
            if (existing != null) {
                throw new IllegalStateException("ConsumerGroup already exists: " + groupName);
            }
            return created;
        }

        public Producer createProducer(String topicName) {
            if (closed) {
                throw new IllegalStateException("MessageBroker is shut down");
            }
            return new Producer(getTopic(topicName));
        }

        public void shutdown() {
            closed = true;
            for (Topic topic : topics.values()) {
                topic.shutdown();
            }
        }
    }
}
