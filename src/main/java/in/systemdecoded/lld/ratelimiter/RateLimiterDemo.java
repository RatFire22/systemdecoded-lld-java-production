package in.systemdecoded.lld.ratelimiter;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

enum RateLimitAlgorithm {
    TOKEN_BUCKET,
    LEAKY_BUCKET,
    SLIDING_WINDOW_COUNTER
}

record RateLimitDecision(boolean allowed, long remaining, long retryAfterMillis) {
    RateLimitDecision {
        if (remaining < 0) {
            throw new IllegalArgumentException("remaining must be >= 0");
        }
        if (allowed && retryAfterMillis != 0) {
            throw new IllegalArgumentException("allowed decisions must have retryAfterMillis == 0");
        }
        if (!allowed && retryAfterMillis < 1) {
            throw new IllegalArgumentException("rejected decisions must have retryAfterMillis >= 1");
        }
    }
}

record RateLimitRule(
    RateLimitAlgorithm algorithm,
    long capacity,
    long ratePerSecond,
    Duration window
) {
    RateLimitRule {
        Objects.requireNonNull(algorithm, "algorithm must not be null");
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0");
        }
        switch (algorithm) {
            case TOKEN_BUCKET, LEAKY_BUCKET -> {
                if (ratePerSecond <= 0) {
                    throw new IllegalArgumentException("ratePerSecond must be > 0 for " + algorithm);
                }
                if (window == null) {
                    window = Duration.ZERO;
                }
            }
            case SLIDING_WINDOW_COUNTER -> {
                if (window == null || window.toMillis() <= 0) {
                    throw new IllegalArgumentException("window must be > 0 ms for SLIDING_WINDOW_COUNTER");
                }
            }
        }
    }

    static RateLimitRule tokenBucket(long capacity, long refillPerSecond) {
        return new RateLimitRule(RateLimitAlgorithm.TOKEN_BUCKET, capacity, refillPerSecond, Duration.ZERO);
    }

    static RateLimitRule leakyBucket(long capacity, long leakPerSecond) {
        return new RateLimitRule(RateLimitAlgorithm.LEAKY_BUCKET, capacity, leakPerSecond, Duration.ZERO);
    }

    static RateLimitRule slidingWindowCounter(long maxRequests, Duration window) {
        return new RateLimitRule(RateLimitAlgorithm.SLIDING_WINDOW_COUNTER, maxRequests, 0, window);
    }
}

interface RateLimiterStrategy {
    RateLimitDecision tryAcquire(String key, int permits, long nowMillis);
    void evictIdleKeys(long nowMillis);
    int activeKeyCount();
}

final class InputValidation {
    private InputValidation() {}

    static String requireNonBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be null or blank");
        }
        return value;
    }
}

// 1. Token Bucket: lazy monotonic refill + per-bin atomicity + IEEE-754 drift guard
final class TokenBucketStrategy implements RateLimiterStrategy {
    private static final double EPSILON = 1e-9;

    private static final class Bucket {
        double tokens;
        long lastRefillMillis;

        Bucket(long capacity, long nowMillis) {
            this.tokens = capacity;
            this.lastRefillMillis = nowMillis;
        }
    }

    private final long capacity;
    private final long refillPerSecond;
    private final ConcurrentHashMap<String, Bucket> buckets = new ConcurrentHashMap<>();

    TokenBucketStrategy(long capacity, long refillPerSecond) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0");
        }
        if (refillPerSecond <= 0) {
            throw new IllegalArgumentException("refillPerSecond must be > 0");
        }
        this.capacity = capacity;
        this.refillPerSecond = refillPerSecond;
    }

    @Override
    public RateLimitDecision tryAcquire(String key, int permits, long nowMillis) {
        InputValidation.requireNonBlank(key, "clientId");
        if (permits <= 0 || permits > capacity) {
            throw new IllegalArgumentException("permits must be in [1, " + capacity + "]");
        }

        RateLimitDecision[] decision = new RateLimitDecision[1];
        buckets.compute(key, (k, bucket) -> {
            if (bucket == null) {
                bucket = new Bucket(capacity, nowMillis);
            } else if (nowMillis > bucket.lastRefillMillis) {
                double elapsed = (double) nowMillis - (double) bucket.lastRefillMillis;
                double added = (elapsed * refillPerSecond) / 1000.0;
                bucket.tokens = Math.min(capacity, bucket.tokens + added);
                bucket.lastRefillMillis = nowMillis;
            }

            if (bucket.tokens + EPSILON >= permits) {
                bucket.tokens = Math.max(0.0, bucket.tokens - permits);
                long remaining = Math.min(capacity, Math.max(0L, (long) Math.floor(bucket.tokens + EPSILON)));
                decision[0] = new RateLimitDecision(true, remaining, 0);
            } else {
                double deficit = permits - bucket.tokens;
                long retryMs = (long) Math.ceil((deficit * 1000.0) / refillPerSecond);
                long remaining = Math.min(capacity, Math.max(0L, (long) Math.floor(bucket.tokens + EPSILON)));
                decision[0] = new RateLimitDecision(false, remaining, Math.max(1L, retryMs));
            }
            return bucket;
        });
        return decision[0];
    }

    @Override
    public void evictIdleKeys(long nowMillis) {
        for (String key : buckets.keySet()) {
            buckets.computeIfPresent(key, (k, b) -> {
                double elapsed = (nowMillis > b.lastRefillMillis)
                    ? ((double) nowMillis - (double) b.lastRefillMillis)
                    : 0.0;
                double projected = Math.min(capacity, b.tokens + (elapsed * refillPerSecond) / 1000.0);
                return (projected >= capacity - EPSILON) ? null : b;
            });
        }
    }

    @Override
    public int activeKeyCount() {
        return buckets.size();
    }
}

// 2. Leaky Bucket (metering/policing): lazy drain + overflow rejection + empty-bucket eviction
final class LeakyBucketStrategy implements RateLimiterStrategy {
    private static final double EPSILON = 1e-9;

    private static final class LeakyState {
        double water;
        long lastDrainMillis;

        LeakyState(long nowMillis) {
            this.water = 0.0;
            this.lastDrainMillis = nowMillis;
        }
    }

    private final long capacity;
    private final long leakPerSecond;
    private final ConcurrentHashMap<String, LeakyState> buckets = new ConcurrentHashMap<>();

    LeakyBucketStrategy(long capacity, long leakPerSecond) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0");
        }
        if (leakPerSecond <= 0) {
            throw new IllegalArgumentException("leakPerSecond must be > 0");
        }
        this.capacity = capacity;
        this.leakPerSecond = leakPerSecond;
    }

    @Override
    public RateLimitDecision tryAcquire(String key, int permits, long nowMillis) {
        InputValidation.requireNonBlank(key, "clientId");
        if (permits <= 0 || permits > capacity) {
            throw new IllegalArgumentException("permits must be in [1, " + capacity + "]");
        }

        RateLimitDecision[] decision = new RateLimitDecision[1];
        buckets.compute(key, (k, state) -> {
            if (state == null) {
                state = new LeakyState(nowMillis);
            } else if (nowMillis > state.lastDrainMillis) {
                double elapsed = (double) nowMillis - (double) state.lastDrainMillis;
                double drained = (elapsed * leakPerSecond) / 1000.0;
                state.water = Math.max(0.0, state.water - drained);
                state.lastDrainMillis = nowMillis;
            }

            if (state.water + permits <= capacity + EPSILON) {
                state.water = Math.min(capacity, state.water + permits);
                long remaining = Math.min(capacity, Math.max(0L, (long) Math.floor(capacity - state.water + EPSILON)));
                decision[0] = new RateLimitDecision(true, remaining, 0);
            } else {
                double overflow = (state.water + permits) - capacity;
                long retryMs = (long) Math.ceil((overflow * 1000.0) / leakPerSecond);
                long remaining = Math.min(capacity, Math.max(0L, (long) Math.floor(capacity - state.water + EPSILON)));
                decision[0] = new RateLimitDecision(false, remaining, Math.max(1L, retryMs));
            }
            return state;
        });
        return decision[0];
    }

    @Override
    public void evictIdleKeys(long nowMillis) {
        for (String key : buckets.keySet()) {
            buckets.computeIfPresent(key, (k, state) -> {
                double elapsed = (nowMillis > state.lastDrainMillis)
                    ? ((double) nowMillis - (double) state.lastDrainMillis)
                    : 0.0;
                double projectedWater = Math.max(0.0, state.water - (elapsed * leakPerSecond) / 1000.0);
                return (projectedWater <= EPSILON) ? null : state;
            });
        }
    }

    @Override
    public int activeKeyCount() {
        return buckets.size();
    }
}

// 3. Sliding Window Counter: O(1) space, exact retryAfterMillis (decay + rollover), atomic eviction
final class SlidingWindowCounterStrategy implements RateLimiterStrategy {
    private static final double EPSILON = 1e-9;

    private static final class WindowState {
        long currentWindowStart;
        long currentCount;
        long prevCount;

        WindowState(long windowStart) {
            this.currentWindowStart = windowStart;
        }
    }

    private final long maxRequests;
    private final long windowMillis;
    private final ConcurrentHashMap<String, WindowState> windows = new ConcurrentHashMap<>();

    SlidingWindowCounterStrategy(long maxRequests, Duration window) {
        if (maxRequests <= 0) {
            throw new IllegalArgumentException("maxRequests must be > 0");
        }
        Objects.requireNonNull(window, "window must not be null");
        long millis = window.toMillis();
        if (millis <= 0) {
            throw new IllegalArgumentException("window must be > 0 ms");
        }
        this.maxRequests = maxRequests;
        this.windowMillis = millis;
    }

    @Override
    public RateLimitDecision tryAcquire(String key, int permits, long nowMillis) {
        InputValidation.requireNonBlank(key, "clientId");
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

            long elapsed = (nowMillis <= st.currentWindowStart)
                ? 0L
                : Math.min(windowMillis, nowMillis - st.currentWindowStart);
            double prevWeight = (double) (windowMillis - elapsed) / windowMillis;
            double estimated = st.currentCount + (st.prevCount * prevWeight);

            if (estimated + permits <= maxRequests + EPSILON) {
                st.currentCount += permits;
                long remaining = Math.max(0L, (long) Math.floor(maxRequests - (estimated + permits) + EPSILON));
                decision[0] = new RateLimitDecision(true, remaining, 0);
            } else {
                long retryMs = computeRetryAfterMillis(st.currentCount, st.prevCount, permits, elapsed);
                decision[0] = new RateLimitDecision(false, 0, Math.max(1L, retryMs));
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
        // Case 2: currentCount itself blocks admission; must roll into next window and decay
        long timeToNextWindow = windowMillis - elapsed;
        long nextAllowedPrev = maxRequests - permits;
        double nextElapsedNeeded = windowMillis * (1.0 - (nextAllowedPrev / (double) currentCount));
        return timeToNextWindow + (long) Math.ceil(nextElapsedNeeded);
    }

    @Override
    public void evictIdleKeys(long nowMillis) {
        long currentStart = Math.floorDiv(nowMillis, windowMillis) * windowMillis;
        for (String key : windows.keySet()) {
            windows.computeIfPresent(key, (k, st) -> {
                if (currentStart < st.currentWindowStart) {
                    return st;
                }
                long windowsPassed = (currentStart - st.currentWindowStart) / windowMillis;
                boolean idle = (windowsPassed >= 2)
                    || (windowsPassed == 1 && st.currentCount == 0)
                    || (windowsPassed == 0 && st.prevCount == 0 && st.currentCount == 0);
                return idle ? null : st;
            });
        }
    }

    @Override
    public int activeKeyCount() {
        return windows.size();
    }
}

final class RateLimiterFactory {
    private RateLimiterFactory() {}

    static RateLimiterStrategy create(RateLimitRule rule) {
        Objects.requireNonNull(rule, "rule must not be null");
        return switch (rule.algorithm()) {
            case TOKEN_BUCKET -> new TokenBucketStrategy(rule.capacity(), rule.ratePerSecond());
            case LEAKY_BUCKET -> new LeakyBucketStrategy(rule.capacity(), rule.ratePerSecond());
            case SLIDING_WINDOW_COUNTER -> new SlidingWindowCounterStrategy(rule.capacity(), rule.window());
        };
    }
}

final class RateLimiterService {
    private final LongSupplier monotonicMillis;
    private final Map<String, RateLimiterStrategy> routes = new ConcurrentHashMap<>();

    // Default: origin-anchored monotonic clock immune to NTP wall-clock jumps
    RateLimiterService() {
        final long startNanos = System.nanoTime();
        this.monotonicMillis = () -> (System.nanoTime() - startNanos) / 1_000_000L;
    }

    // Injectable monotonic time source for deterministic unit tests
    RateLimiterService(LongSupplier monotonicMillis) {
        this.monotonicMillis = Objects.requireNonNull(monotonicMillis, "monotonicMillis must not be null");
    }

    void registerRoute(String routeId, RateLimitRule rule) {
        InputValidation.requireNonBlank(routeId, "routeId");
        routes.put(routeId, RateLimiterFactory.create(rule));
    }

    RateLimitDecision allowRequest(String routeId, String clientId) {
        return allowRequest(routeId, clientId, 1);
    }

    RateLimitDecision allowRequest(String routeId, String clientId, int permits) {
        InputValidation.requireNonBlank(routeId, "routeId");
        InputValidation.requireNonBlank(clientId, "clientId");
        RateLimiterStrategy strategy = routes.get(routeId);
        if (strategy == null) {
            throw new IllegalArgumentException("Unknown route: " + routeId);
        }
        return strategy.tryAcquire(clientId, permits, monotonicMillis.getAsLong());
    }

    void evictIdleKeys() {
        long now = monotonicMillis.getAsLong();
        for (RateLimiterStrategy s : routes.values()) {
            s.evictIdleKeys(now);
        }
    }

    int activeKeysForRoute(String routeId) {
        InputValidation.requireNonBlank(routeId, "routeId");
        RateLimiterStrategy strategy = routes.get(routeId);
        if (strategy == null) {
            throw new IllegalArgumentException("Unknown route: " + routeId);
        }
        return strategy.activeKeyCount();
    }
}
