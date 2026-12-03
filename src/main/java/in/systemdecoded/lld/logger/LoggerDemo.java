package in.systemdecoded.lld.logger;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

enum LogLevel {
    TRACE(10), DEBUG(20), INFO(30), WARN(40), ERROR(50), FATAL(60);

    final int severity;

    LogLevel(int severity) {
        this.severity = severity;
    }

    boolean isAtLeast(LogLevel threshold) {
        return this.severity >= threshold.severity;
    }

    boolean isHighPriority() {
        return this.severity >= ERROR.severity;
    }
}

enum LifecycleState { RUNNING, DRAINING, STOPPED }

enum AdmissionResult { ACCEPTED, FILTERED, DROPPED_FULL, CALLER_RUN, REJECTED_CLOSING }

enum BackpressurePolicy { PRIORITY_DROP, DROP_NEWEST, BLOCK, CALLER_RUNS }

enum CircuitState { CLOSED, OPEN, HALF_OPEN }

record LogEvent(
    long timestampMillis,
    String loggerName,
    LogLevel level,
    String threadName,
    long threadSeq,
    String rawMessage,
    Map<String, String> mdcSnapshot,
    String throwableSummary
) {
    LogEvent {
        Objects.requireNonNull(loggerName, "loggerName");
        Objects.requireNonNull(level, "level");
        Objects.requireNonNull(threadName, "threadName");
        Objects.requireNonNull(rawMessage, "rawMessage");
        mdcSnapshot = (mdcSnapshot == null || mdcSnapshot.isEmpty()) ? Map.of() : Map.copyOf(mdcSnapshot);
    }
}

final class MdcContext {
    private static final ThreadLocal<Map<String, String>> CONTEXT =
        ThreadLocal.withInitial(HashMap::new);

    private MdcContext() {}

    static void put(String key, String value) {
        Objects.requireNonNull(key, "key");
        if (value == null) {
            CONTEXT.get().remove(key);
        } else {
            CONTEXT.get().put(key, value);
        }
    }

    static String get(String key) {
        return CONTEXT.get().get(key);
    }

    static void remove(String key) {
        CONTEXT.get().remove(key);
    }

    static void clear() {
        CONTEXT.remove();
    }

    static Map<String, String> snapshot() {
        Map<String, String> current = CONTEXT.get();
        return current.isEmpty() ? Map.of() : Map.copyOf(current);
    }
}

// Mutable ONLY on the caller thread during the synchronous LogProcessor chain.
// Frozen into an immutable LogEvent before crossing any thread boundary.
final class LogEventContext {
    final long timestampMillis;
    final String loggerName;
    final LogLevel level;
    final String threadName;
    final long threadSeq;
    String message;
    final Map<String, String> mdc;
    final String throwableSummary;

    LogEventContext(
        long timestampMillis,
        String loggerName,
        LogLevel level,
        String threadName,
        long threadSeq,
        String message,
        Map<String, String> mdc,
        String throwableSummary
    ) {
        this.timestampMillis = timestampMillis;
        this.loggerName = loggerName;
        this.level = level;
        this.threadName = threadName;
        this.threadSeq = threadSeq;
        this.message = message;
        this.mdc = new LinkedHashMap<>(mdc);
        this.throwableSummary = throwableSummary;
    }

    LogEvent toImmutableEvent() {
        return new LogEvent(
            timestampMillis,
            loggerName,
            level,
            threadName,
            threadSeq,
            message,
            mdc,
            throwableSummary
        );
    }
}

// Chain of Responsibility: runs synchronously on caller thread for enrichment/redaction/veto.
interface LogProcessor {
    boolean process(LogEventContext ctx);
}

final class DuplicateSuppressionProcessor implements LogProcessor {
    private final long windowNanos;
    private final int maxKeys;
    private final ConcurrentHashMap<String, Long> lastEmittedNanos = new ConcurrentHashMap<>();
    private final AtomicLong suppressedCount = new AtomicLong();

    DuplicateSuppressionProcessor(Duration window, int maxKeys) {
        if (window == null || window.isNegative() || window.isZero()) {
            throw new IllegalArgumentException("window must be positive");
        }
        if (maxKeys <= 0) {
            throw new IllegalArgumentException("maxKeys must be positive");
        }
        this.windowNanos = window.toNanos();
        this.maxKeys = maxKeys;
    }

    @Override
    public boolean process(LogEventContext ctx) {
        if (ctx.level == LogLevel.FATAL) {
            return true; // Never suppress FATAL signals
        }
        String key = ctx.loggerName + "\u0000" + ctx.level.name() + "\u0000" + ctx.message;
        long now = System.nanoTime();

        if (!lastEmittedNanos.containsKey(key) && lastEmittedNanos.size() >= maxKeys) {
            // Reclaim expired keys once before failing open to avoid permanent lock-out
            lastEmittedNanos.entrySet().removeIf(e -> (now - e.getValue()) >= windowNanos);
            if (lastEmittedNanos.size() >= maxKeys) {
                return true; // Bounded cap: fail-open rather than OOMing
            }
        }

        boolean[] emit = {false};
        lastEmittedNanos.compute(key, (k, last) -> {
            if (last == null || (now - last) >= windowNanos) {
                emit[0] = true;
                return now; // Update timestamp ONLY when emitted so sustained outages still surface
            }
            return last;
        });

        if (!emit[0]) {
            suppressedCount.incrementAndGet();
            return false;
        }
        return true;
    }

    long suppressedCount() {
        return suppressedCount.get();
    }
}

final class SecretRedactionProcessor implements LogProcessor {
    @Override
    public boolean process(LogEventContext ctx) {
        if (ctx.message != null && ctx.message.contains("password=")) {
            ctx.message = ctx.message.replaceAll("password=\\S+", "password=[REDACTED]");
        }
        return true;
    }
}

interface LogFormatter {
    String format(LogEvent event);
}

final class PatternLogFormatter implements LogFormatter {
    @Override
    public String format(LogEvent event) {
        StringBuilder sb = new StringBuilder(128);
        sb.append('[').append(Instant.ofEpochMilli(event.timestampMillis())).append("] ")
          .append('[').append(event.level().name()).append("] ")
          .append('[').append(event.threadName()).append('#').append(event.threadSeq()).append("] ")
          .append(event.loggerName());
        if (!event.mdcSnapshot().isEmpty()) {
            sb.append(' ').append(event.mdcSnapshot());
        }
        sb.append(" - ").append(event.rawMessage());
        if (event.throwableSummary() != null) {
            sb.append(" | err=").append(event.throwableSummary());
        }
        return sb.toString();
    }
}

final class JsonLogFormatter implements LogFormatter {
    @Override
    public String format(LogEvent event) {
        StringBuilder sb = new StringBuilder(160);
        sb.append('{')
          .append("\"ts\":").append(event.timestampMillis()).append(',')
          .append("\"level\":\"").append(event.level().name()).append("\",")
          .append("\"logger\":\"").append(escape(event.loggerName())).append("\",")
          .append("\"thread\":\"").append(escape(event.threadName())).append("\",")
          .append("\"seq\":").append(event.threadSeq()).append(',')
          .append("\"msg\":\"").append(escape(event.rawMessage())).append('"');
        if (!event.mdcSnapshot().isEmpty()) {
            sb.append(",\"mdc\":{");
            boolean first = true;
            for (Map.Entry<String, String> entry : event.mdcSnapshot().entrySet()) {
                if (!first) sb.append(',');
                first = false;
                sb.append('"').append(escape(entry.getKey())).append("\":\"")
                  .append(escape(entry.getValue())).append('"');
            }
            sb.append('}');
        }
        if (event.throwableSummary() != null) {
            sb.append(",\"error\":\"").append(escape(event.throwableSummary())).append('"');
        }
        sb.append('}');
        return sb.toString();
    }

    private static String escape(String s) {
        if (s == null) return "";
        StringBuilder out = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        return out.toString();
    }
}

interface LogAppender {
    String name();
    void writeBatch(List<LogEvent> events) throws Exception;
    default void flush() throws Exception {}
    default void close() throws Exception {}
}

final class ConsoleAppender implements LogAppender {
    private final String name;
    private final PrintStream out;
    private final LogFormatter formatter;

    ConsoleAppender(String name, PrintStream out, LogFormatter formatter) {
        this.name = Objects.requireNonNull(name, "name");
        this.out = Objects.requireNonNull(out, "out");
        this.formatter = Objects.requireNonNull(formatter, "formatter");
    }

    @Override
    public String name() { return name; }

    @Override
    public synchronized void writeBatch(List<LogEvent> events) {
        for (LogEvent e : events) {
            out.println(formatter.format(e));
        }
    }

    @Override
    public synchronized void flush() {
        out.flush();
    }
}

final class FileAppender implements LogAppender {
    private final String name;
    private final BufferedWriter writer;
    private final LogFormatter formatter;
    private boolean closed = false;

    FileAppender(String name, Path path, LogFormatter formatter) throws IOException {
        this.name = Objects.requireNonNull(name, "name");
        Objects.requireNonNull(path, "path");
        this.formatter = Objects.requireNonNull(formatter, "formatter");
        if (path.getParent() != null) {
            Files.createDirectories(path.getParent());
        }
        this.writer = Files.newBufferedWriter(
            path,
            StandardCharsets.UTF_8,
            StandardOpenOption.CREATE,
            StandardOpenOption.APPEND
        );
    }

    @Override
    public String name() { return name; }

    @Override
    public synchronized void writeBatch(List<LogEvent> events) throws IOException {
        if (closed) throw new IOException("FileAppender is closed: " + name);
        for (LogEvent e : events) {
            writer.write(formatter.format(e));
            writer.newLine();
        }
        writer.flush();
    }

    @Override
    public synchronized void flush() throws IOException {
        if (!closed) {
            writer.flush();
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (!closed) {
            closed = true;
            writer.flush();
            writer.close();
        }
    }
}

final class SinkWorker {
    private static final int HIGH_TO_NORMAL_RATIO = 4;

    private final LogAppender appender;
    private final LogLevel minLevel;
    private final int highCap;
    private final int normalCap;
    private final int maxBatchSize;
    private final BackpressurePolicy backpressurePolicy;
    private final int failureThreshold;
    private final long openDurationNanos;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();
    private final Condition notFull = lock.newCondition();
    private final ArrayDeque<LogEvent> highQueue;
    private final ArrayDeque<LogEvent> normalQueue;
    private boolean draining = false; // Strictly guarded by `lock`
    private int highStreak = 0;

    private volatile CircuitState circuitState = CircuitState.CLOSED;
    private int consecutiveFailures = 0;
    private long openUntilNanos = 0L;

    private final AtomicLong deliveredCount = new AtomicLong();
    private final AtomicLong droppedCount = new AtomicLong();
    private final AtomicLong callerRunCount = new AtomicLong();
    private final AtomicLong sinkErrorCount = new AtomicLong();
    private final Thread workerThread;

    SinkWorker(
        LogAppender appender,
        LogLevel minLevel,
        int highCap,
        int normalCap,
        int maxBatchSize,
        BackpressurePolicy backpressurePolicy
    ) {
        this(appender, minLevel, highCap, normalCap, maxBatchSize, backpressurePolicy, 3, Duration.ofSeconds(5));
    }

    SinkWorker(
        LogAppender appender,
        LogLevel minLevel,
        int highCap,
        int normalCap,
        int maxBatchSize,
        BackpressurePolicy backpressurePolicy,
        int failureThreshold,
        Duration openDuration
    ) {
        this.appender = Objects.requireNonNull(appender, "appender");
        this.minLevel = Objects.requireNonNull(minLevel, "minLevel");
        if (highCap <= 0) throw new IllegalArgumentException("highCap must be positive");
        if (!minLevel.isHighPriority() && normalCap <= 0) {
            throw new IllegalArgumentException("normalCap must be positive when minLevel accepts normal events");
        }
        if (normalCap < 0) throw new IllegalArgumentException("normalCap cannot be negative");
        if (maxBatchSize <= 0) throw new IllegalArgumentException("maxBatchSize must be positive");
        if (failureThreshold <= 0) throw new IllegalArgumentException("failureThreshold must be positive");
        Objects.requireNonNull(backpressurePolicy, "backpressurePolicy");
        Objects.requireNonNull(openDuration, "openDuration");

        this.highCap = highCap;
        this.normalCap = normalCap;
        this.maxBatchSize = maxBatchSize;
        this.backpressurePolicy = backpressurePolicy;
        this.failureThreshold = failureThreshold;
        this.openDurationNanos = Math.max(1L, openDuration.toNanos());
        this.highQueue = new ArrayDeque<>(highCap);
        this.normalQueue = new ArrayDeque<>(Math.max(1, normalCap));
        this.workerThread = new Thread(this::runLoop, "log-sink-" + appender.name());
        this.workerThread.setDaemon(true);
        this.workerThread.start();
    }

    AdmissionResult offer(LogEvent event) {
        if (!event.level().isAtLeast(minLevel)) {
            return AdmissionResult.FILTERED;
        }
        boolean isHigh = event.level().isHighPriority();
        boolean runOnCaller = false;

        lock.lock();
        try {
            if (draining) {
                return AdmissionResult.REJECTED_CLOSING;
            }
            ArrayDeque<LogEvent> target = isHigh ? highQueue : normalQueue;
            int cap = isHigh ? highCap : normalCap;

            if (target.size() >= cap) {
                switch (backpressurePolicy) {
                    case PRIORITY_DROP -> {
                        if (isHigh) {
                            target.pollFirst(); // Evict oldest high-priority event to keep freshest error
                            droppedCount.incrementAndGet();
                        } else {
                            droppedCount.incrementAndGet();
                            return AdmissionResult.DROPPED_FULL;
                        }
                    }
                    case DROP_NEWEST -> {
                        droppedCount.incrementAndGet();
                        return AdmissionResult.DROPPED_FULL;
                    }
                    case BLOCK -> {
                        while (target.size() >= cap && !draining) {
                            try {
                                notFull.await();
                            } catch (InterruptedException ie) {
                                Thread.currentThread().interrupt();
                                droppedCount.incrementAndGet();
                                return AdmissionResult.DROPPED_FULL;
                            }
                        }
                        if (draining) {
                            return AdmissionResult.REJECTED_CLOSING;
                        }
                    }
                    case CALLER_RUNS -> runOnCaller = true;
                }
            }

            if (!runOnCaller) {
                target.addLast(event);
                notEmpty.signal();
                return AdmissionResult.ACCEPTED;
            }
        } finally {
            lock.unlock();
        }

        // CALLER_RUNS executes outside SinkWorker.lock so consumer never blocks behind caller I/O
        try {
            appender.writeBatch(List.of(event));
            deliveredCount.incrementAndGet();
            callerRunCount.incrementAndGet();
            return AdmissionResult.CALLER_RUN;
        } catch (Throwable t) {
            sinkErrorCount.incrementAndGet();
            droppedCount.incrementAndGet();
            return AdmissionResult.DROPPED_FULL;
        }
    }

    void initiateDrain() {
        lock.lock();
        try {
            draining = true;
            notEmpty.signalAll();
            notFull.signalAll();
        } finally {
            lock.unlock();
        }
    }

    boolean awaitTermination(long remainingNanos) throws InterruptedException {
        if (remainingNanos <= 0L) return !workerThread.isAlive();
        workerThread.join(remainingNanos / 1_000_000L, (int) (remainingNanos % 1_000_000L));
        return !workerThread.isAlive();
    }

    void forceInterrupt() {
        workerThread.interrupt();
    }

    private void runLoop() {
        List<LogEvent> batch = new ArrayList<>(maxBatchSize);
        try {
            while (true) {
                batch.clear();
                if (circuitState == CircuitState.OPEN && (System.nanoTime() - openUntilNanos) >= 0L) {
                    circuitState = CircuitState.HALF_OPEN;
                }
                int limit = (circuitState == CircuitState.HALF_OPEN) ? 1 : maxBatchSize;
                if (!drainBatch(batch, limit)) {
                    break;
                }
                deliverBatchSafely(batch);
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        } finally {
            closeAppenderSafely();
        }
    }

    private boolean drainBatch(List<LogEvent> out, int limit) throws InterruptedException {
        lock.lock();
        try {
            while (highQueue.isEmpty() && normalQueue.isEmpty()) {
                if (draining) return false;
                notEmpty.await();
            }
            while (out.size() < limit && (!highQueue.isEmpty() || !normalQueue.isEmpty())) {
                if (!highQueue.isEmpty() && (normalQueue.isEmpty() || highStreak < HIGH_TO_NORMAL_RATIO)) {
                    out.add(highQueue.pollFirst());
                    highStreak++;
                } else {
                    out.add(normalQueue.pollFirst());
                    highStreak = 0;
                }
            }
            notFull.signalAll();
            return true;
        } finally {
            lock.unlock();
        }
    }

    private void deliverBatchSafely(List<LogEvent> batch) {
        if (circuitState == CircuitState.OPEN) {
            if ((System.nanoTime() - openUntilNanos) < 0L) {
                droppedCount.addAndGet(batch.size());
                return;
            }
            circuitState = CircuitState.HALF_OPEN;
            if (!tryWrite(List.of(batch.get(0)))) {
                droppedCount.addAndGet(batch.size() - 1);
                return;
            }
            if (batch.size() > 1) {
                tryWrite(batch.subList(1, batch.size()));
            }
            return;
        }
        tryWrite(batch);
    }

    private boolean tryWrite(List<LogEvent> batch) {
        try {
            appender.writeBatch(batch);
            deliveredCount.addAndGet(batch.size());
            consecutiveFailures = 0;
            circuitState = CircuitState.CLOSED;
            return true;
        } catch (Throwable t) {
            // Catch Throwable (not just Exception) so Errors never kill workerThread silently.
            sinkErrorCount.incrementAndGet();
            droppedCount.addAndGet(batch.size());
            consecutiveFailures++;
            if (circuitState == CircuitState.HALF_OPEN || consecutiveFailures >= failureThreshold) {
                circuitState = CircuitState.OPEN;
                openUntilNanos = System.nanoTime() + openDurationNanos;
            }
            return false;
        }
    }

    private void closeAppenderSafely() {
        try {
            appender.flush();
            appender.close();
        } catch (Throwable t) {
            sinkErrorCount.incrementAndGet();
        }
    }

    LogLevel minLevel() { return minLevel; }
    CircuitState circuitState() { return circuitState; }
    long deliveredCount() { return deliveredCount.get(); }
    long droppedCount() { return droppedCount.get(); }
    long callerRunCount() { return callerRunCount.get(); }
    long sinkErrorCount() { return sinkErrorCount.get(); }
}

record LoggerConfig(
    LogLevel rootMinLevel,
    Map<String, LogLevel> loggerLevels,
    List<SinkWorker> workers
) {
    LoggerConfig {
        Objects.requireNonNull(rootMinLevel, "rootMinLevel");
        loggerLevels = (loggerLevels == null) ? Map.of() : Map.copyOf(loggerLevels);
        workers = (workers == null) ? List.of() : List.copyOf(workers);
    }

    LoggerConfig(LogLevel rootMinLevel, List<SinkWorker> workers) {
        this(rootMinLevel, Map.of(), workers);
    }

    // Hierarchical dot-delimited logger level resolution (most specific ancestor wins)
    LogLevel effectiveMinLevel(String loggerName) {
        if (loggerLevels.isEmpty()) return rootMinLevel;
        String candidate = loggerName;
        while (candidate != null && !candidate.isEmpty()) {
            LogLevel match = loggerLevels.get(candidate);
            if (match != null) return match;
            int dot = candidate.lastIndexOf('.');
            candidate = (dot > 0) ? candidate.substring(0, dot) : "";
        }
        return rootMinLevel;
    }
}

final class LogManager {
    private static final ThreadLocal<Long> THREAD_SEQ = ThreadLocal.withInitial(() -> 0L);
    private static final ThreadLocal<Boolean> IN_LOG_CALL = ThreadLocal.withInitial(() -> false);

    private final Object lifecycleLock = new Object();
    private volatile LifecycleState lifecycle = LifecycleState.RUNNING;
    private final AtomicReference<LoggerConfig> configRef;
    private final List<LogProcessor> processors;
    private final ConcurrentHashMap<String, Logger> loggers = new ConcurrentHashMap<>();
    private final ExecutorService retirementExecutor = Executors.newVirtualThreadPerTaskExecutor();

    LogManager(LoggerConfig initialConfig, List<LogProcessor> processors) {
        this.configRef = new AtomicReference<>(Objects.requireNonNull(initialConfig, "initialConfig"));
        this.processors = (processors == null) ? List.of() : List.copyOf(processors);
    }

    LogManager(LoggerConfig initialConfig) {
        this(initialConfig, List.of());
    }

    Logger getLogger(String name) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("Logger name must be non-blank");
        }
        return loggers.computeIfAbsent(name.trim(), n -> new Logger(n, this));
    }

    Logger getLogger(Class<?> clazz) {
        Objects.requireNonNull(clazz, "clazz");
        return getLogger(clazz.getName());
    }

    boolean isEnabled(String loggerName, LogLevel level) {
        if (lifecycle != LifecycleState.RUNNING || level == null) return false;
        LoggerConfig cfg = configRef.get();
        return level.isAtLeast(cfg.effectiveMinLevel(loggerName));
    }

    void log(String loggerName, LogLevel level, Supplier<String> messageSupplier, Throwable throwable) {
        if (loggerName == null || loggerName.isBlank() || level == null) return;
        if (lifecycle != LifecycleState.RUNNING) return;
        if (Boolean.TRUE.equals(IN_LOG_CALL.get())) return; // Prevent recursive StackOverflowError

        LoggerConfig cfg = configRef.get();
        if (!level.isAtLeast(cfg.effectiveMinLevel(loggerName))) {
            return; // Fast-path exit BEFORE evaluating supplier or allocating LogEvent
        }

        IN_LOG_CALL.set(true);
        try {
            String rawMsg;
            try {
                rawMsg = (messageSupplier == null) ? "null" : String.valueOf(messageSupplier.get());
            } catch (Throwable supplierErr) {
                rawMsg = "<message supplier threw " + supplierErr.getClass().getSimpleName() + ">";
            }

            long seq = THREAD_SEQ.get() + 1L;
            THREAD_SEQ.set(seq);
            String errSummary = (throwable == null)
                ? null
                : throwable.getClass().getSimpleName() + ": " + String.valueOf(throwable.getMessage());

            LogEventContext ctx = new LogEventContext(
                System.currentTimeMillis(),
                loggerName,
                level,
                Thread.currentThread().getName(),
                seq,
                rawMsg,
                MdcContext.snapshot(),
                errSummary
            );

            for (LogProcessor processor : processors) {
                if (!processor.process(ctx)) {
                    return; // Vetoed by Chain of Responsibility (e.g., duplicate flood suppressed)
                }
            }

            LogEvent event = ctx.toImmutableEvent();
            for (SinkWorker worker : cfg.workers()) {
                worker.offer(event);
            }
        } finally {
            IN_LOG_CALL.set(false);
        }
    }

    void updateConfig(LoggerConfig newConfig, Duration retireDrainDeadline) {
        Objects.requireNonNull(newConfig, "newConfig");
        Objects.requireNonNull(retireDrainDeadline, "retireDrainDeadline");
        List<SinkWorker> retired = new ArrayList<>();
        synchronized (lifecycleLock) {
            if (lifecycle != LifecycleState.RUNNING) {
                throw new IllegalStateException("Cannot update config while shutting down");
            }
            LoggerConfig oldConfig = configRef.getAndSet(newConfig);
            Set<SinkWorker> kept = Collections.newSetFromMap(new IdentityHashMap<>());
            kept.addAll(newConfig.workers());
            for (SinkWorker w : oldConfig.workers()) {
                if (!kept.contains(w)) retired.add(w);
            }
        }
        if (!retired.isEmpty()) {
            retirementExecutor.execute(() -> drainWorkers(retired, retireDrainDeadline));
        }
    }

    boolean shutdown(Duration deadline) {
        Objects.requireNonNull(deadline, "deadline");
        List<SinkWorker> toDrain;
        synchronized (lifecycleLock) {
            if (lifecycle != LifecycleState.RUNNING) {
                return lifecycle == LifecycleState.STOPPED;
            }
            lifecycle = LifecycleState.DRAINING;
            toDrain = configRef.get().workers();
        }
        long startNanos = System.nanoTime();
        boolean clean = drainWorkers(toDrain, deadline);
        retirementExecutor.shutdown();
        long elapsed = System.nanoTime() - startNanos;
        long remainingNanos = Math.max(0L, deadline.toNanos() - elapsed);
        try {
            if (!retirementExecutor.awaitTermination(remainingNanos, TimeUnit.NANOSECONDS)) {
                clean = false;
                retirementExecutor.shutdownNow();
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            clean = false;
            retirementExecutor.shutdownNow();
        }
        lifecycle = LifecycleState.STOPPED;
        return clean;
    }

    private static boolean drainWorkers(List<SinkWorker> workers, Duration deadline) {
        for (SinkWorker w : workers) w.initiateDrain();
        long deadlineNanos = System.nanoTime() + Math.max(0L, deadline.toNanos());
        boolean allClean = true;
        for (SinkWorker w : workers) {
            long remaining = deadlineNanos - System.nanoTime();
            try {
                if (!w.awaitTermination(remaining)) {
                    allClean = false;
                    w.forceInterrupt();
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                allClean = false;
                w.forceInterrupt();
            }
        }
        return allClean;
    }

    LifecycleState lifecycleState() { return lifecycle; }
}

final class Logger {
    private final String name;
    private final LogManager manager;

    Logger(String name, LogManager manager) {
        this.name = Objects.requireNonNull(name, "name");
        this.manager = Objects.requireNonNull(manager, "manager");
    }

    String name() { return name; }
    boolean isEnabled(LogLevel level) { return manager.isEnabled(name, level); }

    void trace(String msg) { manager.log(name, LogLevel.TRACE, () -> msg, null); }
    void trace(Supplier<String> msg) { manager.log(name, LogLevel.TRACE, msg, null); }
    void debug(String msg) { manager.log(name, LogLevel.DEBUG, () -> msg, null); }
    void debug(Supplier<String> msg) { manager.log(name, LogLevel.DEBUG, msg, null); }
    void info(String msg)  { manager.log(name, LogLevel.INFO, () -> msg, null); }
    void info(Supplier<String> msg)  { manager.log(name, LogLevel.INFO, msg, null); }
    void warn(String msg)  { manager.log(name, LogLevel.WARN, () -> msg, null); }
    void warn(Supplier<String> msg)  { manager.log(name, LogLevel.WARN, msg, null); }
    void error(String msg) { manager.log(name, LogLevel.ERROR, () -> msg, null); }
    void error(Supplier<String> msg) { manager.log(name, LogLevel.ERROR, msg, null); }
    void error(String msg, Throwable t) { manager.log(name, LogLevel.ERROR, () -> msg, t); }
    void fatal(String msg) { manager.log(name, LogLevel.FATAL, () -> msg, null); }
    void fatal(String msg, Throwable t) { manager.log(name, LogLevel.FATAL, () -> msg, t); }
}
