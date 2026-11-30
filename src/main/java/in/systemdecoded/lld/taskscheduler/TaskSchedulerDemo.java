package in.systemdecoded.lld.taskscheduler;

import java.time.Duration;
import java.util.Comparator;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

enum TaskState { SCHEDULED, RUNNING, COMPLETED, CANCELLED }

interface SchedulePolicy {
    // Returns next monotonic run time in nanos, or -1 for one-shot.
    long nextRunNanos(long scheduledAtNanos, long finishedAtNanos);
}

final class OneShotPolicy implements SchedulePolicy {
    @Override
    public long nextRunNanos(long scheduledAtNanos, long finishedAtNanos) {
        return -1L;
    }
}

final class FixedRatePolicy implements SchedulePolicy {
    private final long periodNanos;

    FixedRatePolicy(Duration period) {
        if (period.toNanos() <= 0) throw new IllegalArgumentException("period must be > 0");
        this.periodNanos = period.toNanos();
    }

    @Override
    public long nextRunNanos(long scheduledAtNanos, long finishedAtNanos) {
        return scheduledAtNanos + periodNanos;
    }
}

final class FixedDelayPolicy implements SchedulePolicy {
    private final long delayNanos;

    FixedDelayPolicy(Duration delay) {
        if (delay.toNanos() <= 0) throw new IllegalArgumentException("delay must be > 0");
        this.delayNanos = delay.toNanos();
    }

    @Override
    public long nextRunNanos(long scheduledAtNanos, long finishedAtNanos) {
        return finishedAtNanos + delayNanos;
    }
}

final class ScheduledTask {
    final String taskId;
    final Runnable command;
    final SchedulePolicy policy;
    final long sequenceNumber;
    long nextRunAtNanos; // Mutated ONLY under TaskScheduler.lock while not in scheduleSet
    final AtomicReference<TaskState> state = new AtomicReference<>(TaskState.SCHEDULED);

    ScheduledTask(String taskId, Runnable command, SchedulePolicy policy,
                  long nextRunAtNanos, long sequenceNumber) {
        this.taskId = taskId;
        this.command = command;
        this.policy = policy;
        this.nextRunAtNanos = nextRunAtNanos;
        this.sequenceNumber = sequenceNumber;
    }

    boolean cancel() {
        while (true) {
            TaskState cur = state.get();
            if (cur == TaskState.CANCELLED || cur == TaskState.COMPLETED) {
                return false;
            }
            if (state.compareAndSet(cur, TaskState.CANCELLED)) {
                return true;
            }
        }
    }
}

final class TaskScheduler {
    // Monotonic origin: elapsed nanos stay positive for ~292 years (immune to NTP & wrap-around)
    private final long startNanos = System.nanoTime();

    // TreeSet with unique sequenceNumber tie-break gives O(log N) add, pollFirst, AND cancel
    private final TreeSet<ScheduledTask> scheduleSet = new TreeSet<>(
            Comparator.<ScheduledTask>comparingLong(t -> t.nextRunAtNanos)
                    .thenComparingLong(t -> t.sequenceNumber)
    );
    private final Map<String, ScheduledTask> registry = new ConcurrentHashMap<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition earliestChanged = lock.newCondition();
    private final ExecutorService workers;
    private final Thread dispatcher;

    private boolean shutdown = false; // Guarded strictly by `lock`
    private long seq = 0L;

    TaskScheduler(int workerThreads) {
        if (workerThreads <= 0) throw new IllegalArgumentException("workerThreads must be > 0");
        this.workers = Executors.newFixedThreadPool(workerThreads);
        this.dispatcher = new Thread(this::dispatchLoop, "task-scheduler-dispatcher");
        this.dispatcher.setDaemon(true);
        this.dispatcher.start();
    }

    private long nowNanos() {
        return System.nanoTime() - startNanos;
    }

    String scheduleOneShot(Runnable command, Duration delay) {
        return submit(command, delay, new OneShotPolicy());
    }

    String scheduleAtFixedRate(Runnable command, Duration initialDelay, Duration period) {
        return submit(command, initialDelay, new FixedRatePolicy(period));
    }

    String scheduleWithFixedDelay(Runnable command, Duration initialDelay, Duration delay) {
        return submit(command, initialDelay, new FixedDelayPolicy(delay));
    }

    private String submit(Runnable command, Duration initialDelay, SchedulePolicy policy) {
        Objects.requireNonNull(command, "command");
        Objects.requireNonNull(initialDelay, "initialDelay");
        Objects.requireNonNull(policy, "policy");
        if (initialDelay.isNegative()) throw new IllegalArgumentException("initialDelay must be >= 0");

        String id = "TASK-" + UUID.randomUUID();
        lock.lock();
        try {
            if (shutdown) {
                throw new IllegalStateException("Scheduler is shut down");
            }
            long runAt = nowNanos() + initialDelay.toNanos();
            ScheduledTask task = new ScheduledTask(id, command, policy, runAt, seq++);
            registry.put(id, task);

            ScheduledTask prevHead = scheduleSet.isEmpty() ? null : scheduleSet.first();
            scheduleSet.add(task);
            if (prevHead == null || scheduleSet.first() == task) {
                earliestChanged.signal();
            }
            return id;
        } finally {
            lock.unlock();
        }
    }

    boolean cancel(String taskId) {
        ScheduledTask task = registry.get(taskId);
        if (task == null || !task.cancel()) {
            return false;
        }
        lock.lock();
        try {
            ScheduledTask prevHead = scheduleSet.isEmpty() ? null : scheduleSet.first();
            boolean removed = scheduleSet.remove(task); // O(log N)
            if (removed && prevHead == task) {
                earliestChanged.signal();
            }
        } finally {
            lock.unlock();
        }
        registry.remove(taskId, task);
        return true;
    }

    private void dispatchLoop() {
        while (true) {
            ScheduledTask dueTask = null;
            lock.lock();
            try {
                while (!shutdown) {
                    if (scheduleSet.isEmpty()) {
                        earliestChanged.await();
                        continue;
                    }
                    ScheduledTask head = scheduleSet.first();
                    if (head.state.get() == TaskState.CANCELLED) {
                        scheduleSet.pollFirst();
                        continue;
                    }
                    long waitNanos = head.nextRunAtNanos - nowNanos();
                    if (waitNanos <= 0L) {
                        dueTask = scheduleSet.pollFirst();
                        break;
                    }
                    earliestChanged.awaitNanos(waitNanos);
                }
                if (shutdown && dueTask == null) {
                    return;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } finally {
                lock.unlock();
            }

            if (dueTask != null) {
                final ScheduledTask task = dueTask;
                if (!task.state.compareAndSet(TaskState.SCHEDULED, TaskState.RUNNING)) {
                    continue;
                }
                try {
                    workers.submit(() -> executeTask(task));
                } catch (RejectedExecutionException rejected) {
                    task.state.set(TaskState.CANCELLED);
                    registry.remove(task.taskId, task);
                }
            }
        }
    }

    private void executeTask(ScheduledTask task) {
        long scheduledAt = task.nextRunAtNanos;
        try {
            task.command.run();
        } catch (Throwable t) {
            // Isolate failures so worker threads survive and report instead of swallowing silently
            System.err.println("[TaskScheduler] Task " + task.taskId + " failed: " + t);
        }

        long finishedAt = nowNanos();
        long nextRun = task.policy.nextRunNanos(scheduledAt, finishedAt);
        if (nextRun < 0L) {
            task.state.compareAndSet(TaskState.RUNNING, TaskState.COMPLETED);
            registry.remove(task.taskId, task);
            return;
        }

        lock.lock();
        try {
            if (shutdown || !task.state.compareAndSet(TaskState.RUNNING, TaskState.SCHEDULED)) {
                registry.remove(task.taskId, task);
                return;
            }
            task.nextRunAtNanos = nextRun;
            ScheduledTask prevHead = scheduleSet.isEmpty() ? null : scheduleSet.first();
            scheduleSet.add(task);
            if (prevHead == null || scheduleSet.first() == task) {
                earliestChanged.signal();
            }
        } finally {
            lock.unlock();
        }
    }

    void shutdown() throws InterruptedException {
        lock.lock();
        try {
            shutdown = true;
            earliestChanged.signalAll();
        } finally {
            lock.unlock();
        }
        dispatcher.join(2000);
        if (dispatcher.isAlive()) {
            dispatcher.interrupt();
        }
        workers.shutdown();
        workers.awaitTermination(2, TimeUnit.SECONDS);
    }
}
