package in.systemdecoded.lld.logger;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;


public class LoggerDemo {
    static int pass = 0, fail = 0;
    static void check(String desc, boolean condition) {
        if (condition) { pass++; System.out.println("  PASS - " + desc); }
        else { fail++; System.out.println("  FAIL - " + desc); }
    }

    // Wraps a sink so its very first write() call blocks on a latch, making
    // queue backup deterministic to test instead of a timing race.
    static LogAppender stallingAppender(InMemoryFileAppender sink, CountDownLatch releaseLatch) {
        return new LogAppender() {
            boolean first = true;
            @Override public void write(LogRecord record) throws Exception {
                if (first) { first = false; releaseLatch.await(); }
                sink.write(record);
            }
        };
    }

    public static void main(String[] args) throws Exception {

        // ---- Test 1: non-blocking call latency, sync vs async, against a slow DB ----
        System.out.println("Test 1: producer-side call latency stays low despite a slow DB appender");
        {
            SimulatedDatabaseAppender slowDb = new SimulatedDatabaseAppender(50, 0); // 50ms per write, never fails
            AsyncAppenderWrapper dbWrapper = new AsyncAppenderWrapper("db", slowDb, LogLevel.DEBUG, 256, 256);
            LogManager mgr = LogManager.forTesting(
                    List.of(new ThreadContextProcessor(), new FormatterProcessor()),
                    List.of(dbWrapper));
            Logger logger = mgr.getLogger("test1");

            int n = 20;
            long start = System.nanoTime();
            for (int i = 0; i < n; i++) logger.info("async message " + i);
            long asyncElapsedMs = (System.nanoTime() - start) / 1_000_000;

            // Synchronous baseline: write straight to an equally-slow delegate
            // (a separate instance, so it doesn't contaminate the async row
            // count below) on the calling thread, no queue in between — this
            // is the "bad" design the async wrapper exists to avoid.
            SimulatedDatabaseAppender syncDb = new SimulatedDatabaseAppender(50, 0);
            long syncStart = System.nanoTime();
            for (int i = 0; i < n; i++) {
                LogRecord r = new LogRecord(i, LogLevel.INFO, "sync message " + i);
                try { syncDb.write(r); } catch (Exception ignored) {}
            }
            long syncElapsedMs = (System.nanoTime() - syncStart) / 1_000_000;

            System.out.println("  async: " + n + " calls in " + asyncElapsedMs + "ms   sync: " + n + " calls in " + syncElapsedMs + "ms");
            check("async producer calls return far faster than the 50ms/call sync baseline",
                    asyncElapsedMs < syncElapsedMs / 4);
            check("sync baseline roughly tracks n * 50ms (proves the delegate really is slow)",
                    syncElapsedMs >= n * 45L);

            dbWrapper.shutdown();
            check("every message still lands in the DB after shutdown drains the queue",
                    slowDb.rows.size() == n);
        }

        // ---- Test 2: appender isolation — a slow DB never delays Console/File ----
        System.out.println("\nTest 2: one slow appender doesn't hold back the others");
        {
            SimulatedDatabaseAppender slowDb = new SimulatedDatabaseAppender(30, 0);
            InMemoryFileAppender file = new InMemoryFileAppender();
            AsyncAppenderWrapper dbW = new AsyncAppenderWrapper("db2", slowDb, LogLevel.DEBUG, 256, 256);
            AsyncAppenderWrapper fileW = new AsyncAppenderWrapper("file2", file, LogLevel.DEBUG, 256, 256);
            LogManager mgr = LogManager.forTesting(
                    List.of(new ThreadContextProcessor(), new FormatterProcessor()),
                    List.of(dbW, fileW));
            Logger logger = mgr.getLogger("test2");

            int n = 15;
            for (int i = 0; i < n; i++) logger.info("iso message " + i);
            // Give the file appender (fast) generous time to fully drain while
            // the DB appender (30ms/write) is still working through its queue.
            Thread.sleep(150);
            check("fast File appender has already delivered all messages while DB is still slow",
                    file.lines.size() == n && dbW.getDelivered() < n);

            dbW.shutdown();
            fileW.shutdown();
            check("DB appender eventually catches up to all messages once drained",
                    slowDb.rows.size() == n);
        }

        // ---- Test 3: overflow policy — two lanes protect ERROR; a single shared lane doesn't ----
        System.out.println("\nTest 3: two-lane overflow protects ERROR under a DEBUG/INFO flood — proven against a naive single-lane design, not just asserted");
        {
            // A deliberately-paused consumer: block the appender's own write()
            // call so the queue backs up predictably instead of racing a real
            // background thread — makes the overflow behavior deterministic
            // to assert on rather than timing-dependent.
            InMemoryFileAppender goodSink = new InMemoryFileAppender();
            CountDownLatch goodLatch = new CountDownLatch(1);
            LogAppender goodStaller = stallingAppender(goodSink, goodLatch);
            AsyncAppenderWrapper wrapper = new AsyncAppenderWrapper("flood", goodStaller, LogLevel.DEBUG, 5, 5);
            LogManager goodMgr = LogManager.forTesting(
                    List.of(new ThreadContextProcessor(), new FormatterProcessor()),
                    List.of(wrapper));
            Logger goodLogger = goodMgr.getLogger("test3good");

            goodLogger.info("kick"); // picked up immediately, stalls the consumer thread
            Thread.sleep(50);
            for (int i = 0; i < 20; i++) goodLogger.info("flood-info-" + i); // way over normalLane capacity (5)
            for (int i = 0; i < 3; i++) goodLogger.error("flood-error-" + i); // well under errorLane capacity (5)
            goodLatch.countDown();
            wrapper.shutdown();

            long goodErrorsDelivered = goodSink.lines.stream().filter(l -> l.contains("flood-error-")).count();
            check("two-lane design: overflow drops excess DEBUG/INFO (dropped counter > 0)", wrapper.getDropped() > 0);
            check("two-lane design: all 3 ERROR messages still get delivered despite the INFO flood",
                    goodErrorsDelivered == 3);

            // The SAME flood, through the naive single-shared-lane design.
            InMemoryFileAppender naiveSink = new InMemoryFileAppender();
            CountDownLatch naiveLatch = new CountDownLatch(1);
            LogAppender naiveStaller = stallingAppender(naiveSink, naiveLatch);
            NaiveSingleLaneAppenderWrapper naive = new NaiveSingleLaneAppenderWrapper("flood-naive", naiveStaller, 5);
            // Dispatched directly (bypassing LogManager) since this naive class
            // isn't an AsyncAppenderWrapper — it's a standalone proof fixture.
            LogRecord kick = new LogRecord(0, LogLevel.INFO, "kick");
            naive.offer(kick);
            Thread.sleep(50);
            for (int i = 0; i < 20; i++) naive.offer(new LogRecord(i + 1, LogLevel.INFO, "flood-info-" + i));
            for (int i = 0; i < 3; i++) naive.offer(new LogRecord(i + 100, LogLevel.ERROR, "flood-error-" + i));
            naiveLatch.countDown();
            naive.shutdown();

            long naiveErrorsDelivered = naiveSink.lines.stream().filter(l -> l.contains("flood-error-")).count();
            check("naive single-lane design: at least one ERROR message is lost to the same INFO flood (proves the two-lane split isn't cosmetic)",
                    naiveErrorsDelivered < 3);
            System.out.println("  two-lane errors delivered: " + goodErrorsDelivered + "/3   naive single-lane errors delivered: " + naiveErrorsDelivered + "/3");
        }

        // ---- Test 4: duplicate suppression genuinely short-circuits the chain ----
        System.out.println("\nTest 4: duplicate suppression drops repeats before they reach any appender");
        {
            InMemoryFileAppender file = new InMemoryFileAppender();
            AsyncAppenderWrapper fileW = new AsyncAppenderWrapper("dup", file, LogLevel.DEBUG, 64, 64);
            DuplicateSuppressionProcessor dupProcessor = new DuplicateSuppressionProcessor(1000);
            LogManager mgr = LogManager.forTesting(
                    List.of(new ThreadContextProcessor(), dupProcessor, new FormatterProcessor()),
                    List.of(fileW));
            Logger logger = mgr.getLogger("test4");

            for (int i = 0; i < 10; i++) logger.info("identical retry failure"); // same message, 10x
            logger.info("a genuinely different message");
            Thread.sleep(100);
            fileW.shutdown();

            check("only the first occurrence of the repeated message reaches the appender (+1 distinct message)",
                    file.lines.size() == 2);
            check("the suppression processor's own counter agrees with what got dropped",
                    dupProcessor.getSuppressedCount() == 9);
        }

        // ---- Test 5: consumer loop survives a write() exception instead of dying silently ----
        System.out.println("\nTest 5: a failed write doesn't kill the background thread — proven against the naive unguarded loop");
        {
            int n = 6;
            SimulatedDatabaseAppender flakyDb = new SimulatedDatabaseAppender(5, 3); // fails on the 3rd call only
            AsyncAppenderWrapper dbW = new AsyncAppenderWrapper("flaky", flakyDb, LogLevel.DEBUG, 64, 64);
            LogManager mgr = LogManager.forTesting(
                    List.of(new ThreadContextProcessor(), new FormatterProcessor()),
                    List.of(dbW));
            Logger logger = mgr.getLogger("test5");
            for (int i = 0; i < n; i++) logger.info("db row " + i);
            Thread.sleep(200);
            dbW.shutdown();

            check("exactly one write failure recorded (the simulated 3rd-call fault)", dbW.getWriteFailures() == 1);
            check("every OTHER message still made it through despite the mid-stream failure",
                    flakyDb.rows.size() == n - 1);

            // The identical scenario through the naive no-try/catch loop.
            SimulatedDatabaseAppender flakyDb2 = new SimulatedDatabaseAppender(5, 3);
            NaiveSingleLaneAppenderWrapper naive = new NaiveSingleLaneAppenderWrapper("flaky-naive", flakyDb2, 64);
            for (int i = 0; i < n; i++) naive.offer(new LogRecord(i, LogLevel.INFO, "db row " + i));
            Thread.sleep(200);
            naive.shutdown();

            check("naive design: the background thread dies at the 3rd write and every message after it is silently lost",
                    flakyDb2.rows.size() < n - 1);
            System.out.println("  resilient design delivered: " + flakyDb.rows.size() + "/" + (n - 1)
                    + " (excluding the 1 simulated fault)   naive design delivered: " + flakyDb2.rows.size() + "/" + (n - 1));
        }

        // ---- Test 6: same-severity ordering is preserved per appender ----
        System.out.println("\nTest 6: within one severity, message order is preserved at each appender for a single producer");
        {
            InMemoryFileAppender file = new InMemoryFileAppender();
            AsyncAppenderWrapper fileW = new AsyncAppenderWrapper("order", file, LogLevel.DEBUG, 128, 128);
            LogManager mgr = LogManager.forTesting(
                    List.of(new ThreadContextProcessor(), new FormatterProcessor()),
                    List.of(fileW));
            Logger logger = mgr.getLogger("test6");

            int n = 50;
            for (int i = 0; i < n; i++) logger.info("seq-" + i); // all INFO => all one lane
            Thread.sleep(100);
            fileW.shutdown();

            boolean inOrder = file.lines.size() == n;
            if (inOrder) {
                for (int i = 0; i < n; i++) {
                    // Format ends with " - seq-<i>"; an exact suffix match avoids the
                    // prefix-collision a bare contains() would have (e.g. "seq-1" in "seq-10").
                    if (!file.lines.get(i).endsWith(" - seq-" + i)) { inOrder = false; break; }
                }
            }
            check("all " + n + " same-severity messages arrive in the exact order logged", inOrder);
        }

        // ---- Test 7: concurrent producers, no crashes, no lost non-overflowed messages ----
        System.out.println("\nTest 7: many concurrent producer threads, no corruption or lost messages under capacity");
        {
            InMemoryFileAppender file = new InMemoryFileAppender();
            AsyncAppenderWrapper fileW = new AsyncAppenderWrapper("concurrent", file, LogLevel.DEBUG, 20_000, 20_000);
            LogManager mgr = LogManager.forTesting(
                    List.of(new ThreadContextProcessor(), new FormatterProcessor()),
                    List.of(fileW));
            Logger logger = mgr.getLogger("test7");

            int threads = 32, perThread = 200;
            Thread[] pool = new Thread[threads];
            for (int t = 0; t < threads; t++) {
                final int id = t;
                pool[t] = new Thread(() -> {
                    for (int i = 0; i < perThread; i++) logger.info("t" + id + "-m" + i);
                });
            }
            for (Thread th : pool) th.start();
            for (Thread th : pool) th.join();
            Thread.sleep(300);
            fileW.shutdown();

            check("all " + (threads * perThread) + " messages from " + threads + " concurrent threads delivered, none lost or duplicated",
                    file.lines.size() == threads * perThread);
        }

        // ---- Test 8: per-target minimum severity ----
        System.out.println("\nTest 8: each target independently honours its own minimum severity");
        {
            InMemoryFileAppender everything = new InMemoryFileAppender();
            InMemoryFileAppender errorsOnly = new InMemoryFileAppender();
            AsyncAppenderWrapper everythingW = new AsyncAppenderWrapper("all", everything, LogLevel.DEBUG, 256, 256);
            AsyncAppenderWrapper errorsW = new AsyncAppenderWrapper("errs", errorsOnly, LogLevel.ERROR, 256, 256);
            LogManager mgr = LogManager.forTesting(
                    List.of(new ThreadContextProcessor(), new FormatterProcessor()),
                    List.of(everythingW, errorsW));
            Logger logger = mgr.getLogger("test8");

            logger.debug("d-msg");
            logger.info("i-msg");
            logger.error("e-msg");
            Thread.sleep(100);
            everythingW.shutdown();
            errorsW.shutdown();

            check("DEBUG-threshold target receives all 3 severities", everything.lines.size() == 3);
            check("ERROR-threshold target on the SAME dispatch receives only the 1 ERROR",
                    errorsOnly.lines.size() == 1 && errorsOnly.lines.get(0).contains("e-msg"));
        }

        // ---- Test 9: priority lanes intentionally REORDER across severities ----
        System.out.println("\nTest 9: a later ERROR is delivered ahead of an earlier INFO — the deliberate cross-severity ordering trade");
        {
            InMemoryFileAppender sink = new InMemoryFileAppender();
            CountDownLatch latch = new CountDownLatch(1);
            LogAppender staller = stallingAppender(sink, latch);
            AsyncAppenderWrapper w = new AsyncAppenderWrapper("reorder", staller, LogLevel.DEBUG, 16, 16);
            LogManager mgr = LogManager.forTesting(
                    List.of(new ThreadContextProcessor(), new FormatterProcessor()),
                    List.of(w));
            Logger logger = mgr.getLogger("test9");

            logger.info("kick");         // consumed immediately, stalls the consumer on its first write
            Thread.sleep(50);
            logger.info("earlier-info"); // logged FIRST, sits in the normal lane
            logger.error("later-error"); // logged SECOND, sits in the (higher-priority) error lane
            latch.countDown();
            w.shutdown();

            int errIdx = -1, infoIdx = -1;
            for (int i = 0; i < sink.lines.size(); i++) {
                if (sink.lines.get(i).contains("later-error")) errIdx = i;
                if (sink.lines.get(i).contains("earlier-info")) infoIdx = i;
            }
            check("both messages are delivered", errIdx != -1 && infoIdx != -1);
            check("the later ERROR lands BEFORE the earlier INFO — priority lanes trade total order for ERROR-first delivery, by design",
                    errIdx != -1 && infoIdx != -1 && errIdx < infoIdx);
        }

        // ---- Test 10: singleton identity + testability escape hatch ----
        System.out.println("\nTest 10: the shared LogManager is a true singleton, and forTesting() is genuinely independent");
        {
            check("getInstance() returns the same shared instance every time",
                    LogManager.getInstance() == LogManager.getInstance());
            LogManager isolated = LogManager.forTesting(
                    List.of(new ThreadContextProcessor(), new FormatterProcessor()),
                    List.of());
            check("forTesting() returns a DISTINCT instance, never the shared singleton",
                    isolated != LogManager.getInstance());
        }

        System.out.println("\n" + pass + " passed, " + fail + " failed");
        if (fail > 0) System.exit(1);
    }
}

enum LogLevel { DEBUG, INFO, ERROR } // ordinal order IS severity order: DEBUG < INFO < ERROR

// The unit that flows through the Chain of Responsibility. Mutable ONLY while
// on the producer thread inside LogManager.dispatch(); once it crosses into an
// AsyncAppenderWrapper's queue it is wrapped as an immutable LogRecord (below)
// and never touched by the producer again, so there is no shared mutable state
// between producer and consumer threads.

class LogEvent {
    final long sequence;
    final LogLevel level;
    final String loggerName;
    String threadName;      // enriched by ThreadContextProcessor (see chain)
    final long timestampMillis;
    final String rawMessage;
    String formattedText;   // filled in by the terminal FormatterProcessor

    LogEvent(long sequence, LogLevel level, String loggerName, String rawMessage) {
        this.sequence = sequence;
        this.level = level;
        this.loggerName = loggerName;
        this.timestampMillis = System.currentTimeMillis(); // creation time is a construction fact
        this.rawMessage = rawMessage;
    }
}

// Immutable snapshot handed to appenders. Once constructed it is never mutated,
// so it's safe to sit in a queue and be read by a different thread than the one
// that created it, without any further synchronization.

final class LogRecord {
    final long sequence;
    final LogLevel level;
    final String formattedText;

    LogRecord(long sequence, LogLevel level, String formattedText) {
        this.sequence = sequence;
        this.level = level;
        this.formattedText = formattedText;
    }
}

// Genuine Chain of Responsibility: each link can enrich the in-flight event AND
// decide whether it continues at all. Returning false means "stop — this event
// is dropped before it ever reaches an appender." That's a real, load-bearing
// decision a link can make (see DuplicateSuppressionProcessor), not just a
// pass-through wrapper around a single call. Per-appender severity filtering is
// DELIBERATELY NOT one of these links — see the article for why collapsing
// "should this exist at all" and "which sinks want it" into one chain is the
// wrong shape for this problem.

interface LogProcessor {
    boolean process(LogEvent event);
}

// Genuine enrichment link: stamps the PRODUCER thread's name onto the event.
// This runs on the caller's thread (the chain is synchronous in dispatch), so
// Thread.currentThread() is the thread that actually logged — capturing it here
// rather than later on the consumer thread is the whole point. A real framework
// would also copy MDC/diagnostic-context here; this is the minimal honest
// version of that job, not a no-op placeholder.
class ThreadContextProcessor implements LogProcessor {
    @Override public boolean process(LogEvent event) {
        event.threadName = Thread.currentThread().getName();
        return true;
    }
}

// Log-flood throttling: the same exact message from the same logger, repeated
// within the suppression window, is dropped after the first occurrence rather
// than hammering every appender (and the disk/DB behind them) with thousands of
// identical lines during an incident. This is a real production technique
// (Logback calls it duplicate/burst filtering), and it is the one link in this
// chain that actually exercises the "stop the chain" half of CoR.

class DuplicateSuppressionProcessor implements LogProcessor {
    private final long windowNanos;
    private final int maxKeys;
    private final ConcurrentHashMap<String, Long> lastEmittedAtNanos = new ConcurrentHashMap<>();
    private final AtomicLong suppressedCount = new AtomicLong();

    DuplicateSuppressionProcessor(long windowMillis) {
        this(windowMillis, 10_000);
    }

    DuplicateSuppressionProcessor(long windowMillis, int maxKeys) {
        this.windowNanos = TimeUnit.MILLISECONDS.toNanos(windowMillis);
        this.maxKeys = maxKeys;
    }

    @Override
    public boolean process(LogEvent event) {
        String key = event.loggerName + "\u0000" + event.rawMessage;
        long now = System.nanoTime();
        if (lastEmittedAtNanos.size() >= maxKeys && !lastEmittedAtNanos.containsKey(key)) {
            return true; // Bounded cap: fail-open rather than OOMing
        }
        boolean[] emit = {false};
        lastEmittedAtNanos.compute(key, (k, last) -> {
            if (last == null || (now - last) >= windowNanos) {
                emit[0] = true;
                return now; // Update ONLY when emitted — never silences sustained outages!
            }
            return last;
        });
        if (!emit[0]) {
            suppressedCount.incrementAndGet();
            return false;
        }
        return true;
    }

    long getSuppressedCount() { return suppressedCount.get(); }
}

// Terminal link: always continues (returns true) — its job is to produce the
// final formatted string, not to gate anything.

class FormatterProcessor implements LogProcessor {
    @Override
    public boolean process(LogEvent event) {
        event.formattedText = "[" + event.timestampMillis + "] [" + event.level + "] "
                + "[" + event.threadName + "] " + event.loggerName + " - " + event.rawMessage;
        return true;
    }
}

// The abstraction every output target adapts to. Deliberately tiny: one method
// that can fail, one that flushes. Everything about HOW writes get here
// asynchronously — queues, lanes, a dedicated thread, overflow policy — lives
// one layer up in AsyncAppenderWrapper, never in an implementation of this
// interface. That separation is what makes this a Bridge (below), not just an
// Adapter.

interface LogAppender {
    void write(LogRecord record) throws Exception;
    default void flush() {}
}

// Adapter: makes java.io's blocking println API conform to LogAppender.

class ConsoleAppender implements LogAppender {
    private final java.io.PrintStream out;
    ConsoleAppender(java.io.PrintStream out) { this.out = out; }
    @Override public void write(LogRecord record) { out.println(record.formattedText); }
}

// Adapter: makes a plain in-memory buffer look like a durable file target for
// this demo, so the article's own test process doesn't litter the filesystem.
// A real FileAppender would wrap BufferedWriter/FileChannel behind this exact
// same write(LogRecord) signature — the appender interface doesn't change.

class InMemoryFileAppender implements LogAppender {
    final List<String> lines = new CopyOnWriteArrayList<>();
    @Override public void write(LogRecord record) { lines.add(record.formattedText); }
}

// Adapter over a simulated slow, occasionally-flaky DB client — the whole
// reason the async design exists. Real JDBC round-trips are milliseconds-to-
// tens-of-milliseconds; this sleeps to make that cost visible and measurable
// in a test rather than asserting it by assumption.

class SimulatedDatabaseAppender implements LogAppender {
    final List<String> rows = new CopyOnWriteArrayList<>();
    private final long simulatedLatencyMillis;
    private final AtomicLong callCount = new AtomicLong();
    private final long failOnCallNumber; // 0 = never fail

    SimulatedDatabaseAppender(long simulatedLatencyMillis, long failOnCallNumber) {
        this.simulatedLatencyMillis = simulatedLatencyMillis;
        this.failOnCallNumber = failOnCallNumber;
    }

    @Override
    public void write(LogRecord record) throws Exception {
        long n = callCount.incrementAndGet();
        Thread.sleep(simulatedLatencyMillis); // stands in for a real network/DB round trip
        if (failOnCallNumber > 0 && n == failOnCallNumber) {
            throw new java.sql.SQLException("simulated transient DB failure on call " + n);
        }
        rows.add(record.formattedText);
    }
}

// The Bridge. This class is the "how do we dispatch" hierarchy; LogAppender
// implementations are the "where do bytes go" hierarchy. Either can change
// without touching the other: swap this for a thread-pool-backed variant, or a
// synchronous pass-through used in unit tests, and every ConsoleAppender /
// FileAppender / DatabaseAppender keeps working unmodified. That's a real axis
// of independent variation, unlike the classic Adapter role the appenders
// themselves play over heterogeneous native write APIs.
//
// Owns: one bounded queue per severity lane, a dedicated consumer thread, and
// the overflow policy. Two lanes, not one, is the load-bearing decision: a
// burst of DEBUG/INFO under overload can never crowd ERROR out of the queue,
// because ERROR lives in its own lane that the consumer always drains first.

class AsyncAppenderWrapper {
    private final LogAppender delegate;
    private final LogLevel minLevel;
    private final int errorCap;
    private final int normalCap;
    private final java.util.concurrent.locks.ReentrantLock lock = new java.util.concurrent.locks.ReentrantLock();
    private final java.util.concurrent.locks.Condition notEmpty = lock.newCondition();
    private final java.util.ArrayDeque<LogRecord> errorLane;
    private final java.util.ArrayDeque<LogRecord> normalLane;
    private final AtomicLong delivered = new AtomicLong();
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong writeFailures = new AtomicLong();
    private boolean running = true;
    private final Thread consumerThread;

    AsyncAppenderWrapper(String name, LogAppender delegate, LogLevel minLevel,
                         int errorLaneCapacity, int normalLaneCapacity) {
        this.delegate = delegate;
        this.minLevel = minLevel;
        this.errorCap = errorLaneCapacity;
        this.normalCap = normalLaneCapacity;
        this.errorLane = new java.util.ArrayDeque<>(errorLaneCapacity);
        this.normalLane = new java.util.ArrayDeque<>(normalLaneCapacity);
        this.consumerThread = new Thread(this::consumeLoop, "appender-" + name);
        this.consumerThread.setDaemon(true);
        this.consumerThread.start();
    }

    LogLevel getMinLevel() { return minLevel; }

    void offer(LogRecord record) {
        if (record.level.ordinal() < minLevel.ordinal()) return;
        boolean isError = record.level == LogLevel.ERROR;
        lock.lock();
        try {
            if (!running) return;
            java.util.ArrayDeque<LogRecord> lane = isError ? errorLane : normalLane;
            int cap = isError ? errorCap : normalCap;
            if (lane.size() >= cap) {
                if (isError) {
                    lane.pollFirst(); // Evict oldest error to preserve freshest incident signal
                    dropped.incrementAndGet();
                } else {
                    dropped.incrementAndGet();
                    return;
                }
            }
            lane.addLast(record);
            notEmpty.signal(); // Wakes consumer immediately — zero 200ms poll delay on ERROR
        } finally {
            lock.unlock();
        }
    }

    private void consumeLoop() {
        while (true) {
            LogRecord r;
            lock.lock();
            try {
                while (errorLane.isEmpty() && normalLane.isEmpty()) {
                    if (!running) return;
                    notEmpty.await();
                }
                r = !errorLane.isEmpty() ? errorLane.pollFirst() : normalLane.pollFirst();
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
                return;
            } finally {
                lock.unlock();
            }
            if (r != null) {
                try {
                    delegate.write(r);
                    delivered.incrementAndGet();
                } catch (Throwable writeError) {
                    writeFailures.incrementAndGet();
                }
            }
        }
    }

    void shutdown() {
        lock.lock();
        try {
            running = false;
            notEmpty.signalAll();
        } finally {
            lock.unlock();
        }
        try { consumerThread.join(); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
        delegate.flush();
    }

    long getDelivered() { return delivered.get(); }
    long getDropped() { return dropped.get(); }
    long getWriteFailures() { return writeFailures.get(); }
}

// The naive shape most first-draft implementations reach for: ONE shared
// bounded queue for every severity (no priority lane), and a consumer loop
// with no guard around the actual write. Exists ONLY to make two real failure
// modes empirically observable in Verification below, side by side with the
// real AsyncAppenderWrapper — not part of the actual design.
class NaiveSingleLaneAppenderWrapper {
    private final LogAppender delegate;
    private final ArrayBlockingQueue<LogRecord> queue;
    private volatile boolean running = true;
    private final Thread consumerThread;

    NaiveSingleLaneAppenderWrapper(String name, LogAppender delegate, int capacity) {
        this.delegate = delegate;
        this.queue = new ArrayBlockingQueue<>(capacity);
        this.consumerThread = new Thread(this::consumeLoop, "naive-" + name);
        this.consumerThread.setDaemon(true);
        this.consumerThread.setUncaughtExceptionHandler((t, e) -> {}); // the bug: dies with no trace, no signal, nothing
        this.consumerThread.start();
    }

    // No severity awareness at all: a flood of DEBUG/INFO and a handful of
    // ERROR compete for the exact same slots, first-come first-served.
    void offer(LogRecord record) { queue.offer(record); }

    private void consumeLoop() {
        while (running || !queue.isEmpty()) {
            LogRecord r;
            try { r = queue.poll(200, TimeUnit.MILLISECONDS); } catch (InterruptedException e) { return; }
            if (r != null) {
                try { delegate.write(r); } catch (Exception e) { throw new RuntimeException(e); } // NO recovery — propagates and kills the thread
            }
        }
    }

    void shutdown() {
        running = false;
        try { consumerThread.join(1000); } catch (InterruptedException ignored) {}
    }
}

// The Singleton — deliberately, and for a different reason than this series
// usually accepts one (see the eager-init and forTesting notes inside the class).
final class LogManager {
    // EAGER singleton: the shared, process-wide instance is built once at class
    // load and never reassigned. Eager (a plain static final) sidesteps the
    // classic double-checked-locking trap entirely — there is no lazy check to
    // get wrong, so no volatile-on-the-instance-field mistake to make. This is
    // the ONE legitimate singleton in this series: it coordinates genuinely
    // process-wide resources (a real deployment's shared file handle / DB
    // connection / background threads), where a second independent instance
    // isn't redundant, it's a bug (two consumer threads racing the same file).
    private static final LogManager INSTANCE = new LogManager(defaultChain(), defaultAppenders());

    private final List<LogProcessor> chain;
    private final List<AsyncAppenderWrapper> appenders;
    private final AtomicLong sequenceGenerator = new AtomicLong();

    private LogManager(List<LogProcessor> chain, List<AsyncAppenderWrapper> appenders) {
        this.chain = chain;
        this.appenders = appenders;
    }

    private static List<LogProcessor> defaultChain() {
        return List.of(new ThreadContextProcessor(), new DuplicateSuppressionProcessor(1000), new FormatterProcessor());
    }

    private static List<AsyncAppenderWrapper> defaultAppenders() {
        return List.of(new AsyncAppenderWrapper("default-console", new ConsoleAppender(System.out), LogLevel.INFO, 256, 4096));
    }

    // The production accessor — always the same shared instance.
    public static LogManager getInstance() { return INSTANCE; }

    // The testability escape hatch: builds a FULLY INDEPENDENT instance that is
    // NEVER assigned to the shared static field above, so tests can spin up
    // isolated managers side by side without the production path giving up its
    // one real singleton. This is how this design keeps the Singleton AND stays
    // testable, instead of treating those as mutually exclusive.
    static LogManager forTesting(List<LogProcessor> chain, List<AsyncAppenderWrapper> appenders) {
        return new LogManager(chain, appenders);
    }

    Logger getLogger(String name) { return new Logger(name, this); }

    // The whole non-blocking contract lives here. Nothing below this line does
    // network or disk I/O on the calling thread — the chain is pure in-memory
    // transformation, and dispatch to each appender is a non-blocking queue
    // offer (see AsyncAppenderWrapper.offer).
    void dispatch(LogLevel level, String loggerName, String message) {
        boolean anyAccepts = false;
        for (AsyncAppenderWrapper appender : appenders) {
            if (level.ordinal() >= appender.getMinLevel().ordinal()) {
                anyAccepts = true;
                break;
            }
        }
        if (!anyAccepts) return; // Fast-path exit before allocating LogEvent or running processors

        LogEvent event = new LogEvent(sequenceGenerator.getAndIncrement(), level, loggerName, message);
        for (LogProcessor step : chain) {
            if (!step.process(event)) return; // short-circuited — e.g. suppressed duplicate
        }
        LogRecord record = new LogRecord(event.sequence, event.level, event.formattedText);
        for (AsyncAppenderWrapper appender : appenders) {
            appender.offer(record);
        }
    }

    void shutdownAll() {
        for (AsyncAppenderWrapper appender : appenders) appender.shutdown();
    }
}

// Thin per-name handle, mirroring SLF4J/Log4j's Logger-vs-LogManager split.
// Deliberately has NO per-logger configuration (no per-package levels, no
// hierarchy) — that's real scope in a production framework, and calling it out
// as explicitly out-of-scope is more honest than half-building it.

final class Logger {
    private final String name;
    private final LogManager manager;
    Logger(String name, LogManager manager) { this.name = name; this.manager = manager; }
    void debug(String msg) { manager.dispatch(LogLevel.DEBUG, name, msg); }
    void info(String msg)  { manager.dispatch(LogLevel.INFO, name, msg); }
    void error(String msg) { manager.dispatch(LogLevel.ERROR, name, msg); }
}
