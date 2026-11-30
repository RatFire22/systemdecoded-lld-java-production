package in.systemdecoded.lld.cache;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

// O(1) Cache interface & EvictionPolicy Strategy separating eviction mechanics
// from concurrency control and storage.
interface EvictionPolicy<K, V> {
    Optional<V> get(K key);
    void put(K key, V value);
    boolean remove(K key);
    int size();
    boolean containsKey(K key);
}

// O(1) LRU via HashMap + intrusive doubly-linked list (dummy head/tail sentinels
// eliminate null-pointer edge cases on head/tail unlink).
final class LruEvictionPolicy<K, V> implements EvictionPolicy<K, V> {
    private static final class Node<K, V> {
        final K key;
        V value;
        Node<K, V> prev;
        Node<K, V> next;

        Node(K key, V value) {
            this.key = key;
            this.value = value;
        }
    }

    private final int capacity;
    private final Map<K, Node<K, V>> map = new HashMap<>();
    private final Node<K, V> head = new Node<>(null, null); // MRU side
    private final Node<K, V> tail = new Node<>(null, null); // LRU side

    LruEvictionPolicy(int capacity) {
        if (capacity <= 0) throw new IllegalArgumentException("capacity must be > 0");
        this.capacity = capacity;
        head.next = tail;
        tail.prev = head;
    }

    @Override
    public Optional<V> get(K key) {
        Node<K, V> node = map.get(key);
        if (node == null) return Optional.empty();
        unlink(node);
        insertAtHead(node);
        return Optional.of(node.value);
    }

    @Override
    public void put(K key, V value) {
        Node<K, V> existing = map.get(key);
        if (existing != null) {
            existing.value = value;
            unlink(existing);
            insertAtHead(existing);
            return;
        }
        if (map.size() >= capacity) {
            Node<K, V> victim = tail.prev;
            if (victim != head) {
                unlink(victim);
                map.remove(victim.key);
            }
        }
        Node<K, V> fresh = new Node<>(key, value);
        insertAtHead(fresh);
        map.put(key, fresh);
    }

    @Override
    public boolean remove(K key) {
        Node<K, V> node = map.remove(key);
        if (node == null) return false;
        unlink(node);
        return true;
    }

    @Override
    public int size() {
        return map.size();
    }

    @Override
    public boolean containsKey(K key) {
        return map.containsKey(key);
    }

    private void unlink(Node<K, V> node) {
        node.prev.next = node.next;
        node.next.prev = node.prev;
    }

    private void insertAtHead(Node<K, V> node) {
        node.next = head.next;
        node.prev = head;
        head.next.prev = node;
        head.next = node;
    }
}

// O(1) LFU via key->Node map + freq->DoublyLinkedList map + minFreq pointer.
// Ties at minFreq are broken by LRU (evict tail of minFreq list).
final class LfuEvictionPolicy<K, V> implements EvictionPolicy<K, V> {
    private static final class Node<K, V> {
        final K key;
        V value;
        int freq = 1;
        Node<K, V> prev;
        Node<K, V> next;

        Node(K key, V value) {
            this.key = key;
            this.value = value;
        }
    }

    private static final class DoublyLinkedList<K, V> {
        final Node<K, V> head = new Node<>(null, null);
        final Node<K, V> tail = new Node<>(null, null);
        int size = 0;

        DoublyLinkedList() {
            head.next = tail;
            tail.prev = head;
        }

        void addFirst(Node<K, V> node) {
            node.next = head.next;
            node.prev = head;
            head.next.prev = node;
            head.next = node;
            size++;
        }

        void remove(Node<K, V> node) {
            node.prev.next = node.next;
            node.next.prev = node.prev;
            size--;
        }

        Node<K, V> removeLast() {
            if (size == 0) return null;
            Node<K, V> last = tail.prev;
            remove(last);
            return last;
        }
    }

    private final int capacity;
    private int minFreq = 0;
    private final Map<K, Node<K, V>> keyMap = new HashMap<>();
    private final Map<Integer, DoublyLinkedList<K, V>> freqMap = new HashMap<>();

    LfuEvictionPolicy(int capacity) {
        if (capacity <= 0) throw new IllegalArgumentException("capacity must be > 0");
        this.capacity = capacity;
    }

    @Override
    public Optional<V> get(K key) {
        Node<K, V> node = keyMap.get(key);
        if (node == null) return Optional.empty();
        promote(node);
        return Optional.of(node.value);
    }

    @Override
    public void put(K key, V value) {
        Node<K, V> existing = keyMap.get(key);
        if (existing != null) {
            existing.value = value;
            promote(existing);
            return;
        }
        if (keyMap.size() >= capacity) {
            DoublyLinkedList<K, V> minList = freqMap.get(minFreq);
            Node<K, V> victim = minList.removeLast();
            keyMap.remove(victim.key);
            if (minList.size == 0) {
                freqMap.remove(minFreq);
            }
        }
        Node<K, V> fresh = new Node<>(key, value);
        keyMap.put(key, fresh);
        freqMap.computeIfAbsent(1, f -> new DoublyLinkedList<>()).addFirst(fresh);
        minFreq = 1;
    }

    @Override
    public boolean remove(K key) {
        Node<K, V> node = keyMap.remove(key);
        if (node == null) return false;
        DoublyLinkedList<K, V> list = freqMap.get(node.freq);
        list.remove(node);
        if (list.size == 0) {
            freqMap.remove(node.freq);
            if (node.freq == minFreq) {
                minFreq = recomputeMinFreq();
            }
        }
        return true;
    }

    @Override
    public int size() {
        return keyMap.size();
    }

    @Override
    public boolean containsKey(K key) {
        return keyMap.containsKey(key);
    }

    private void promote(Node<K, V> node) {
        int oldFreq = node.freq;
        DoublyLinkedList<K, V> oldList = freqMap.get(oldFreq);
        oldList.remove(node);
        if (oldList.size == 0) {
            freqMap.remove(oldFreq);
            if (oldFreq == minFreq) {
                minFreq = oldFreq + 1;
            }
        }
        node.freq = oldFreq + 1;
        freqMap.computeIfAbsent(node.freq, f -> new DoublyLinkedList<>()).addFirst(node);
    }

    private int recomputeMinFreq() {
        int min = Integer.MAX_VALUE;
        for (int f : freqMap.keySet()) {
            if (f < min) min = f;
        }
        return min == Integer.MAX_VALUE ? 0 : min;
    }
}

// Thread-safe Cache facade. Note: why ReentrantLock (NOT ReadWriteLock)?
// In LRU/LFU, even get() MUTATES the linked list / frequency bucket, so a
// read lock would be unsound! Sharded striping (StripedCache) scales reads
// across shards cleanly while keeping each shard O(1) and race-free.
final class ThreadSafeCache<K, V> {
    private final EvictionPolicy<K, V> policy;
    private final ReentrantLock lock = new ReentrantLock();

    ThreadSafeCache(EvictionPolicy<K, V> policy) {
        this.policy = Objects.requireNonNull(policy);
    }

    Optional<V> get(K key) {
        Objects.requireNonNull(key);
        lock.lock();
        try {
            return policy.get(key);
        } finally {
            lock.unlock();
        }
    }

    void put(K key, V value) {
        Objects.requireNonNull(key);
        Objects.requireNonNull(value);
        lock.lock();
        try {
            policy.put(key, value);
        } finally {
            lock.unlock();
        }
    }

    boolean remove(K key) {
        Objects.requireNonNull(key);
        lock.lock();
        try {
            return policy.remove(key);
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

    boolean containsKey(K key) {
        lock.lock();
        try {
            return policy.containsKey(key);
        } finally {
            lock.unlock();
        }
    }
}

// Striped/sharded cache partitioning key space across N independent shards
// to reduce lock contention while preserving strict per-shard O(1) LRU/LFU.
final class StripedCache<K, V> {
    private final ThreadSafeCache<K, V>[] shards;

    @SuppressWarnings("unchecked")
    StripedCache(int shardCount, int perShardCapacity, boolean useLfu) {
        if (shardCount <= 0) throw new IllegalArgumentException("shardCount must be > 0");
        this.shards = new ThreadSafeCache[shardCount];
        for (int i = 0; i < shardCount; i++) {
            EvictionPolicy<K, V> policy = useLfu
                    ? new LfuEvictionPolicy<>(perShardCapacity)
                    : new LruEvictionPolicy<>(perShardCapacity);
            shards[i] = new ThreadSafeCache<>(policy);
        }
    }

    private ThreadSafeCache<K, V> shardFor(K key) {
        int h = key.hashCode();
        h ^= (h >>> 16); // Bit-mixing prevents low-entropy/sequential key clustering
        int idx = (h & 0x7fffffff) % shards.length;
        return shards[idx];
    }

    Optional<V> get(K key) { return shardFor(key).get(key); }
    void put(K key, V value) { shardFor(key).put(key, value); }
    boolean remove(K key) { return shardFor(key).remove(key); }

    int totalSize() {
        int sum = 0;
        for (ThreadSafeCache<K, V> s : shards) sum += s.size();
        return sum;
    }
}
