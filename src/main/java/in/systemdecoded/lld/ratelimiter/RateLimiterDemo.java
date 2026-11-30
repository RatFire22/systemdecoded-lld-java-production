package in.systemdecoded.lld.ratelimiter;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

enum RateLimitAlgorithm { TOKEN_BUCKET, LEAKY_BUCKET, SLIDING_WINDOW_COUNTER }

record RateLimitDecision(boolean allowed, long remaining, long retryAfterMillis) {}

record RateLimitRule(
    RateLimitAlgorithm algorithm,
    long capacity,
    long refillPerSecond,
    Duration window
) {
    RateLimitRule {
        if (capacity <= 0) throw new IllegalArgumentException("capacity must be > 0");
        Objects.requireNonNull(algorithm, "algorithm");
    }

    static RateLimitRule tokenBucket(long capacity, long refillPerSecond) {
        if (refillPerSecond <= 0) throw new IllegalArgumentException("refillPerSecond must be > 0");
        return new RateLimitRule(RateLimitAlgorithm.TOKEN_BUCKET, capacity, refillPerSecond, Duration.ZERO);
    }

    static RateLimitRule leakyBucket(long capacity, long leakPerSecond) {
        if (leakPerSecond <= 0) throw new IllegalArgumentException("leakPerSecond must be > 0");
        return new RateLimitRule(RateLimitAlgorithm.LEAKY_BUCKET, capacity, leakPerSecond, Duration.ZERO);
    }

    static RateLimitRule slidingWindowCounter(long maxRequests, Duration window) {
        if (window == null || window.toMillis() <= 0) throw new IllegalArgumentException("window must be > 0");
        return new RateLimitRule(RateLimitAlgorithm.SLIDING_WINDOW_COUNTER, maxRequests, 0, window);
    }
}

interface RateLimiterStrategy {
    RateLimitDecision tryAcquire(String key, int permits, long nowMillis);
    void evictIdleKeys(long nowMillis);
}

// 1. Token Bucket: ConcurrentHashMap.compute() removes per-key lock bloat & eviction races
final class TokenBucketStrategy implements RateLimiterStrategy {
    private static final class Bucket {
        double tokens;
        long lastRefillMillis;
        Bucket(long capacity, long nowMillis) {
            this.tokens = capacity;
            this.lastRefillMillis = nowMillis;
        }
    }

    private final long capacity;
    private final double refillPerMilli;
    private final ConcurrentHashMap<String, Bucket> buckets = new ConcurrentHashMap<>();

    TokenBucketStrategy(long capacity, long refillPerSecond) {
        this.capacity = capacity;
        this.refillPerMilli = refillPerSecond / 1000.0;
    }

    @Override
    public RateLimitDecision tryAcquire(String key, int permits, long nowMillis) {
        if (permits <= 0 || permits > capacity) {
            throw new IllegalArgumentException("permits must be in [1, " + capacity + "]");
        }
        RateLimitDecision[] decision = new RateLimitDecision[1];
        buckets.compute(key, (k, bucket) -> {
            if (bucket == null) {
                bucket = new Bucket(capacity, nowMillis);
            } else if (nowMillis > bucket.lastRefillMillis) {
                double elapsed = nowMillis - bucket.lastRefillMillis;
                bucket.tokens = Math.min(capacity, bucket.tokens + elapsed * refillPerMilli);
                bucket.lastRefillMillis = nowMillis;
            }
            if (bucket.tokens >= permits) {
                bucket.tokens -= permits;
                decision[0] = new RateLimitDecision(true, (long) Math.floor(bucket.tokens), 0);
            } else {
                long retryMs = (long) Math.ceil((permits - bucket.tokens) / refillPerMilli);
                decision[0] = new RateLimitDecision(false, (long) Math.floor(bucket.tokens), Math.max(1, retryMs));
            }
            return bucket;
        });
        return decision[0];
    }

    // Race-free cleanup: a bucket idle long enough to be full holds zero state
    @Override
    public void evictIdleKeys(long nowMillis) {
        long fullRefillMillis = (long) Math.ceil(capacity / refillPerMilli);
        for (String key : buckets.keySet()) {
            buckets.computeIfPresent(key, (k, b) ->
                (nowMillis - b.lastRefillMillis >= fullRefillMillis) ? null : b
            );
        }
    }
}

// 2. Sliding Window Counter: exact retryAfterMillis + monotonic clock clamp + race-free eviction
final class SlidingWindowCounterStrategy implements RateLimiterStrategy {
    private static final class WindowState {
        long currentWindowStart;
        long currentCount;
        long prevCount;
        WindowState(long windowStart) { this.currentWindowStart = windowStart; }
    }

    private final long maxRequests;
    private final long windowMillis;
    private final ConcurrentHashMap<String, WindowState> windows = new ConcurrentHashMap<>();

    SlidingWindowCounterStrategy(long maxRequests, Duration window) {
        this.maxRequests = maxRequests;
        this.windowMillis = window.toMillis();
    }

    @Override
    public RateLimitDecision tryAcquire(String key, int permits, long nowMillis) {
        if (permits <= 0 || permits > maxRequests) {
            throw new IllegalArgumentException("permits must be in [1, " + maxRequests + "]");
        }
        long windowStart = Math.floorDiv(nowMillis, windowMillis) * windowMillis;
        RateLimitDecision[] decision = new RateLimitDecision[1];

        windows.compute(key, (k, st) -> {
            if (st == null) {
                st = new WindowState(windowStart);
            } else if (windowStart > st.currentWindowStart) {
                long windowsPassed = (windowStart - st.currentWindowStart) / windowMillis;
                st.prevCount = (windowsPassed == 1) ? st.currentCount : 0;
                st.currentCount = 0;
                st.currentWindowStart = windowStart;
            }

            long elapsed = Math.max(0, Math.min(windowMillis, nowMillis - st.currentWindowStart));
            double prevWeight = (double) (windowMillis - elapsed) / windowMillis;
            double estimated = st.currentCount + (st.prevCount * prevWeight);

            if (estimated + permits <= maxRequests) {
                st.currentCount += permits;
                long remaining = Math.max(0, (long) Math.floor(maxRequests - (estimated + permits)));
                decision[0] = new RateLimitDecision(true, remaining, 0);
            } else {
                long retryMs = computeRetryAfterMillis(st.currentCount, st.prevCount, permits, elapsed);
                decision[0] = new RateLimitDecision(false, 0, Math.max(1, retryMs));
            }
            return st;
        });
        return decision[0];
    }

    private long computeRetryAfterMillis(long currentCount, long prevCount, int permits, long elapsed) {
        // Case 1: Only blocked by prevCount decaying inside the current window
        if (currentCount + permits <= maxRequests && prevCount > 0) {
            long allowedPrev = maxRequests - currentCount - permits;
            double targetElapsed = windowMillis * (1.0 - (allowedPrev / (double) prevCount));
            return (long) Math.ceil(targetElapsed - elapsed);
        }
        // Case 2: currentCount itself fills the quota; must cross into next window and decay
        long timeToNextWindow = windowMillis - elapsed;
        long nextAllowedPrev = maxRequests - permits;
        double nextElapsedNeeded = windowMillis * (1.0 - (nextAllowedPrev / (double) currentCount));
        return timeToNextWindow + (long) Math.ceil(nextElapsedNeeded);
    }

    @Override
    public void evictIdleKeys(long nowMillis) {
        long currentStart = Math.floorDiv(nowMillis, windowMillis) * windowMillis;
        for (String key : windows.keySet()) {
            windows.computeIfPresent(key, (k, st) ->
                (currentStart - st.currentWindowStart >= 2 * windowMillis) ? null : st
            );
        }
    }
}

final class RateLimiterService {
    private final LongSupplier monotonicMillis;
    private final Map<String, RateLimiterStrategy> routes = new ConcurrentHashMap<>();

    // Default: monotonic clock immune to NTP backward jumps
    RateLimiterService() {
        final long startNanos = System.nanoTime();
        this.monotonicMillis = () -> (System.nanoTime() - startNanos) / 1_000_000L;
    }

    // Injectable monotonic time source for deterministic unit tests
    RateLimiterService(LongSupplier monotonicMillis) {
        this.monotonicMillis = Objects.requireNonNull(monotonicMillis);
    }

    void registerRoute(String routeId, RateLimitRule rule) {
        RateLimiterStrategy strategy = switch (rule.algorithm()) {
            case TOKEN_BUCKET, LEAKY_BUCKET -> new TokenBucketStrategy(rule.capacity(), rule.refillPerSecond());
            case SLIDING_WINDOW_COUNTER -> new SlidingWindowCounterStrategy(rule.capacity(), rule.window());
        };
        routes.put(routeId, strategy);
    }

    RateLimitDecision allowRequest(String routeId, String clientId) {
        return allowRequest(routeId, clientId, 1);
    }

    RateLimitDecision allowRequest(String routeId, String clientId, int permits) {
        RateLimiterStrategy strategy = routes.get(routeId);
        if (strategy == null) throw new IllegalArgumentException("Unknown route: " + routeId);
        return strategy.tryAcquire(clientId, permits, monotonicMillis.getAsLong());
    }

    void evictIdleKeys() {
        long now = monotonicMillis.getAsLong();
        for (RateLimiterStrategy s : routes.values()) s.evictIdleKeys(now);
    }
}
