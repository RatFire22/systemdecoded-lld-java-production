package in.systemdecoded.lld.cache;

import java.time.Duration;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;

enum EvictionPolicyType {
    LRU,
    LFU
}

// Strategy contract decoupling O(1) eviction mechanics from synchronization and sharding.
interface EvictionPolicy<K, V> {
    Optional<V> get(K key);
    void put(K key, V value);
    void put(K key, V value, Duration ttl);
    boolean remove(K key);
    boolean containsKey(K key);
    int size();
    int purgeExpired();
}

// Shared template base for O(1) eviction policies: handles validation, monotonic
// clock anchoring, lazy + min-heap TTL expiration, and full-cache update semantics.
abstract class AbstractEvictionPolicy<K, V, N extends AbstractEvictionPolicy.BaseNode<K, V>>
        implements EvictionPolicy<K, V> {

    static class BaseNode<K, V> {
        final K key;
        V value;
        boolean hasTtl;
        long expireAtNanos;
        ExpiryToken<BaseNode<?, ?>> expiryToken;

        BaseNode(K key, V value) {
            this.key = key;
            this.value = value;
        }
    }

    static final class ExpiryToken<T extends BaseNode<?, ?>> {
        final T node;
        final long expireAtNanos;
        boolean cancelled;

        ExpiryToken(T node, long expireAtNanos) {
            this.node = node;
            this.expireAtNanos = expireAtNanos;
        }
    }

    protected final int capacity;
    protected final Map<K, N> map = new HashMap<>();
    private final LongSupplier clockSource;
    private final long originNanos;
    private final PriorityQueue<ExpiryToken<BaseNode<?, ?>>> expiryQueue =
            new PriorityQueue<>(Comparator.comparingLong(t -> t.expireAtNanos));

    protected AbstractEvictionPolicy(int capacity, LongSupplier clockSource) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0");
        }
        this.capacity = capacity;
        this.clockSource = Objects.requireNonNull(clockSource, "clockSource must not be null");
        this.originNanos = clockSource.getAsLong();
    }

    protected final long nowNanos() {
        return Math.max(0L, clockSource.getAsLong() - originNanos);
    }

    @Override
    public final Optional<V> get(K key) {
        Objects.requireNonNull(key, "key must not be null");
        N node = map.get(key);
        if (node == null) {
            return Optional.empty();
        }
        long now = nowNanos();
        if (isExpired(node, now)) {
            evictNode(node);
            return Optional.empty();
        }
        onAccess(node);
        return Optional.of(node.value);
    }

    @Override
    public final void put(K key, V value) {
        putInternal(key, value, null);
    }

    @Override
    public final void put(K key, V value, Duration ttl) {
        Objects.requireNonNull(ttl, "ttl must not be null");
        if (ttl.isZero() || ttl.isNegative()) {
            throw new IllegalArgumentException("ttl must be > 0");
        }
        putInternal(key, value, ttl);
    }

    private void putInternal(K key, V value, Duration ttl) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(value, "value must not be null");

        long now = nowNanos();
        boolean hasTtl = ttl != null;
        long expireAt = hasTtl ? addSaturating(now, ttl.toNanos()) : 0L;

        N existing = map.get(key);
        if (existing != null) {
            if (isExpired(existing, now)) {
                evictNode(existing);
            } else {
                existing.value = value;
                cancelExpiry(existing);
                if (hasTtl) {
                    scheduleExpiry(existing, expireAt);
                } else {
                    existing.hasTtl = false;
                }
                onAccess(existing);
                return;
            }
        }

        if (map.size() >= capacity) {
            purgeExpiredAt(now);
        }
        if (map.size() >= capacity) {
            N victim = evictVictim();
            if (victim != null) {
                cancelExpiry(victim);
                map.remove(victim.key, victim);
            }
        }

        N fresh = newNode(key, value);
        if (hasTtl) {
            scheduleExpiry(fresh, expireAt);
        }
        map.put(key, fresh);
        onInsert(fresh);
    }

    @Override
    public final boolean remove(K key) {
        Objects.requireNonNull(key, "key must not be null");
        N node = map.remove(key);
        if (node == null) {
            return false;
        }
        cancelExpiry(node);
        onUnlink(node);
        return true;
    }

    @Override
    public final boolean containsKey(K key) {
        Objects.requireNonNull(key, "key must not be null");
        N node = map.get(key);
        if (node == null) {
            return false;
        }
        if (isExpired(node, nowNanos())) {
            evictNode(node);
            return false;
        }
        return true;
    }

    @Override
    public final int size() {
        if (!expiryQueue.isEmpty()) {
            purgeExpiredAt(nowNanos());
        }
        return map.size();
    }

    @Override
    public final int purgeExpired() {
        return purgeExpiredAt(nowNanos());
    }

    private int purgeExpiredAt(long now) {
        int purged = 0;
        while (!expiryQueue.isEmpty()) {
            ExpiryToken<BaseNode<?, ?>> top = expiryQueue.peek();
            if (top.cancelled) {
                expiryQueue.poll();
                continue;
            }
            if (now - top.expireAtNanos < 0L) {
                break;
            }
            expiryQueue.poll();
            @SuppressWarnings("unchecked")
            N node = (N) top.node;
            if (node.expiryToken == top) {
                node.expiryToken = null;
                map.remove(node.key, node);
                onUnlink(node);
                purged++;
            }
        }
        compactExpiryQueueIfNeeded();
        return purged;
    }

    private void compactExpiryQueueIfNeeded() {
        int limit = Math.max(64, capacity * 4);
        if (expiryQueue.size() <= limit) {
            return;
        }
        PriorityQueue<ExpiryToken<BaseNode<?, ?>>> compacted =
                new PriorityQueue<>(Comparator.comparingLong(t -> t.expireAtNanos));
        for (ExpiryToken<BaseNode<?, ?>> token : expiryQueue) {
            if (!token.cancelled) {
                compacted.offer(token);
            }
        }
        expiryQueue.clear();
        expiryQueue.addAll(compacted);
    }

    private boolean isExpired(N node, long now) {
        return node.hasTtl && (now - node.expireAtNanos) >= 0L;
    }

    private void evictNode(N node) {
        cancelExpiry(node);
        map.remove(node.key, node);
        onUnlink(node);
    }

    private void scheduleExpiry(N node, long expireAt) {
        node.hasTtl = true;
        node.expireAtNanos = expireAt;
        ExpiryToken<BaseNode<?, ?>> token = new ExpiryToken<>(node, expireAt);
        node.expiryToken = token;
        expiryQueue.offer(token);
    }

    private void cancelExpiry(N node) {
        if (node.expiryToken != null) {
            node.expiryToken.cancelled = true;
            node.expiryToken = null;
        }
    }

    private static long addSaturating(long now, long delta) {
        long sum = now + delta;
        return sum < now ? Long.MAX_VALUE : sum;
    }

    protected abstract N newNode(K key, V value);
    protected abstract void onInsert(N node);
    protected abstract void onAccess(N node);
    protected abstract void onUnlink(N node);
    protected abstract N evictVictim();
}

// Strict O(1) LRU via HashMap + intrusive doubly-linked list with sentinel head/tail.
final class LruEvictionPolicy<K, V>
        extends AbstractEvictionPolicy<K, V, LruEvictionPolicy.LruNode<K, V>> {

    static final class LruNode<K, V> extends AbstractEvictionPolicy.BaseNode<K, V> {
        LruNode<K, V> prev;
        LruNode<K, V> next;

        LruNode(K key, V value) {
            super(key, value);
        }
    }

    private final LruNode<K, V> head = new LruNode<>(null, null); // MRU sentinel
    private final LruNode<K, V> tail = new LruNode<>(null, null); // LRU sentinel

    LruEvictionPolicy(int capacity) {
        this(capacity, System::nanoTime);
    }

    LruEvictionPolicy(int capacity, LongSupplier clockSource) {
        super(capacity, clockSource);
        head.next = tail;
        tail.prev = head;
    }

    @Override
    protected LruNode<K, V> newNode(K key, V value) {
        return new LruNode<>(key, value);
    }

    @Override
    protected void onInsert(LruNode<K, V> node) {
        insertAtHead(node);
    }

    @Override
    protected void onAccess(LruNode<K, V> node) {
        unlink(node);
        insertAtHead(node);
    }

    @Override
    protected void onUnlink(LruNode<K, V> node) {
        unlink(node);
    }

    @Override
    protected LruNode<K, V> evictVictim() {
        LruNode<K, V> victim = tail.prev;
        if (victim == head) {
            return null;
        }
        unlink(victim);
        return victim;
    }

    private void unlink(LruNode<K, V> node) {
        if (node.prev == null || node.next == null) {
            return;
        }
        node.prev.next = node.next;
        node.next.prev = node.prev;
        node.prev = null;
        node.next = null;
    }

    private void insertAtHead(LruNode<K, V> node) {
        node.next = head.next;
        node.prev = head;
        head.next.prev = node;
        head.next = node;
    }
}

// Strict O(1) LFU via HashMap + doubly-linked FreqBucket chain.
// Ties within the minimum-frequency bucket are broken by LRU (bucket tail).
final class LfuEvictionPolicy<K, V>
        extends AbstractEvictionPolicy<K, V, LfuEvictionPolicy.LfuNode<K, V>> {

    static final class LfuNode<K, V> extends AbstractEvictionPolicy.BaseNode<K, V> {
        FreqBucket<K, V> bucket;
        LfuNode<K, V> prev;
        LfuNode<K, V> next;

        LfuNode(K key, V value) {
            super(key, value);
        }
    }

    static final class FreqBucket<K, V> {
        final long freq;
        FreqBucket<K, V> prev;
        FreqBucket<K, V> next;
        final LfuNode<K, V> head = new LfuNode<>(null, null); // MRU within bucket
        final LfuNode<K, V> tail = new LfuNode<>(null, null); // LRU within bucket

        FreqBucket(long freq) {
            this.freq = freq;
            head.next = tail;
            tail.prev = head;
        }

        boolean isEmpty() {
            return head.next == tail;
        }

        void addFirst(LfuNode<K, V> node) {
            node.bucket = this;
            node.next = head.next;
            node.prev = head;
            head.next.prev = node;
            head.next = node;
        }

        void unlink(LfuNode<K, V> node) {
            node.prev.next = node.next;
            node.next.prev = node.prev;
            node.prev = null;
            node.next = null;
            node.bucket = null;
        }

        LfuNode<K, V> removeLast() {
            if (isEmpty()) {
                return null;
            }
            LfuNode<K, V> last = tail.prev;
            unlink(last);
            return last;
        }
    }

    private final FreqBucket<K, V> headBucket = new FreqBucket<>(0L);
    private final FreqBucket<K, V> tailBucket = new FreqBucket<>(Long.MAX_VALUE);

    LfuEvictionPolicy(int capacity) {
        this(capacity, System::nanoTime);
    }

    LfuEvictionPolicy(int capacity, LongSupplier clockSource) {
        super(capacity, clockSource);
        headBucket.next = tailBucket;
        tailBucket.prev = headBucket;
    }

    long minFrequency() {
        return headBucket.next == tailBucket ? 0L : headBucket.next.freq;
    }

    @Override
    protected LfuNode<K, V> newNode(K key, V value) {
        return new LfuNode<>(key, value);
    }

    @Override
    protected void onInsert(LfuNode<K, V> node) {
        FreqBucket<K, V> b1 = headBucket.next;
        if (b1 == tailBucket || b1.freq != 1L) {
            b1 = insertBucketAfter(headBucket, new FreqBucket<>(1L));
        }
        b1.addFirst(node);
    }

    @Override
    protected void onAccess(LfuNode<K, V> node) {
        FreqBucket<K, V> curr = node.bucket;
        if (curr == null) {
            return;
        }
        if (curr.freq == Long.MAX_VALUE - 1) {
            curr.unlink(node);
            curr.addFirst(node);
            return;
        }
        long nextFreq = curr.freq + 1L;
        FreqBucket<K, V> target = curr.next;
        if (target == tailBucket || target.freq != nextFreq) {
            target = insertBucketAfter(curr, new FreqBucket<>(nextFreq));
        }
        curr.unlink(node);
        target.addFirst(node);
        if (curr.isEmpty()) {
            unlinkBucket(curr);
        }
    }

    @Override
    protected void onUnlink(LfuNode<K, V> node) {
        FreqBucket<K, V> curr = node.bucket;
        if (curr == null) {
            return;
        }
        curr.unlink(node);
        if (curr.isEmpty()) {
            unlinkBucket(curr);
        }
    }

    @Override
    protected LfuNode<K, V> evictVictim() {
        FreqBucket<K, V> min = headBucket.next;
        if (min == tailBucket) {
            return null;
        }
        LfuNode<K, V> victim = min.removeLast();
        if (min.isEmpty()) {
            unlinkBucket(min);
        }
        return victim;
    }

    private FreqBucket<K, V> insertBucketAfter(FreqBucket<K, V> anchor, FreqBucket<K, V> fresh) {
        fresh.next = anchor.next;
        fresh.prev = anchor;
        anchor.next.prev = fresh;
        anchor.next = fresh;
        return fresh;
    }

    private void unlinkBucket(FreqBucket<K, V> bucket) {
        bucket.prev.next = bucket.next;
        bucket.next.prev = bucket.prev;
        bucket.prev = null;
        bucket.next = null;
    }
}

final class CacheFactory {
    private CacheFactory() {}

    static <K, V> EvictionPolicy<K, V> createPolicy(
            EvictionPolicyType type, int capacity, LongSupplier clockSource) {
        Objects.requireNonNull(type, "policy type must not be null");
        return switch (type) {
            case LRU -> new LruEvictionPolicy<>(capacity, clockSource);
            case LFU -> new LfuEvictionPolicy<>(capacity, clockSource);
        };
    }
}

// Thread-safe Cache facade using an exclusive ReentrantLock.
// ReadWriteLock is unsound here because get() mutates DLL / FreqBucket links.
final class ThreadSafeCache<K, V> {
    private final EvictionPolicy<K, V> policy;
    private final ReentrantLock lock = new ReentrantLock();

    ThreadSafeCache(EvictionPolicy<K, V> policy) {
        this.policy = Objects.requireNonNull(policy, "policy must not be null");
    }

    Optional<V> get(K key) {
        Objects.requireNonNull(key, "key must not be null");
        lock.lock();
        try {
            return policy.get(key);
        } finally {
            lock.unlock();
        }
    }

    void put(K key, V value) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(value, "value must not be null");
        lock.lock();
        try {
            policy.put(key, value);
        } finally {
            lock.unlock();
        }
    }

    void put(K key, V value, Duration ttl) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(value, "value must not be null");
        Objects.requireNonNull(ttl, "ttl must not be null");
        if (ttl.isZero() || ttl.isNegative()) {
            throw new IllegalArgumentException("ttl must be > 0");
        }
        lock.lock();
        try {
            policy.put(key, value, ttl);
        } finally {
            lock.unlock();
        }
    }

    boolean remove(K key) {
        Objects.requireNonNull(key, "key must not be null");
        lock.lock();
        try {
            return policy.remove(key);
        } finally {
            lock.unlock();
        }
    }

    boolean containsKey(K key) {
        Objects.requireNonNull(key, "key must not be null");
        lock.lock();
        try {
            return policy.containsKey(key);
        } finally {
            lock.unlock();
        }
    }

    int size() {
        lock.lock();
        try {
            return policy.size();
        } finally {
            lock.unlock();
        }
    }

    int purgeExpired() {
        lock.lock();
        try {
            return policy.purgeExpired();
        } finally {
            lock.unlock();
        }
    }
}

// Lock-striped cache partitioning key space across N independent ThreadSafeCache shards.
final class StripedCache<K, V> {
    private final ThreadSafeCache<K, V>[] shards;

    StripedCache(int shardCount, int perShardCapacity, EvictionPolicyType policyType) {
        this(shardCount, perShardCapacity, policyType, System::nanoTime);
    }

    @SuppressWarnings("unchecked")
    StripedCache(
            int shardCount,
            int perShardCapacity,
            EvictionPolicyType policyType,
            LongSupplier clockSource) {
        if (shardCount <= 0) {
            throw new IllegalArgumentException("shardCount must be > 0");
        }
        if (perShardCapacity <= 0) {
            throw new IllegalArgumentException("perShardCapacity must be > 0");
        }
        Objects.requireNonNull(policyType, "policyType must not be null");
        Objects.requireNonNull(clockSource, "clockSource must not be null");

        this.shards = new ThreadSafeCache[shardCount];
        for (int i = 0; i < shardCount; i++) {
            this.shards[i] = new ThreadSafeCache<>(
                    CacheFactory.createPolicy(policyType, perShardCapacity, clockSource));
        }
    }

    private ThreadSafeCache<K, V> shardFor(K key) {
        Objects.requireNonNull(key, "key must not be null");
        int h = key.hashCode();
        h ^= (h >>> 16);
        int idx = (h & 0x7fffffff) % shards.length;
        return shards[idx];
    }

    Optional<V> get(K key) { return shardFor(key).get(key); }
    void put(K key, V value) { shardFor(key).put(key, value); }
    void put(K key, V value, Duration ttl) { shardFor(key).put(key, value, ttl); }
    boolean remove(K key) { return shardFor(key).remove(key); }
    boolean containsKey(K key) { return shardFor(key).containsKey(key); }
    int shardCount() { return shards.length; }

    int totalSize() {
        int sum = 0;
        for (ThreadSafeCache<K, V> shard : shards) {
            sum += shard.size();
        }
        return sum;
    }

    int purgeExpired() {
        int purged = 0;
        for (ThreadSafeCache<K, V> shard : shards) {
            purged += shard.purgeExpired();
        }
        return purged;
    }
}
