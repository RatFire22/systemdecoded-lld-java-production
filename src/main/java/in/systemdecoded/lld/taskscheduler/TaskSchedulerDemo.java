package in.systemdecoded.lld.taskscheduler;

import java.time.Duration;
import java.util.Comparator;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

enum TaskState {
    SCHEDULED,
    RUNNING,
    COMPLETED,
    CANCELLED,
    FAILED
}

interface SchedulePolicy {
    boolean isRecurring();

    long nextRunNanos(long scheduledAtNanos, long finishedAtNanos);
}

final class OneShotPolicy implements SchedulePolicy {
    @Override
    public boolean isRecurring() {
        return false;
    }

    @Override
    public long nextRunNanos(long scheduledAtNanos, long finishedAtNanos) {
        return 0L;
    }
}

final class FixedRatePolicy implements SchedulePolicy {
    private final long periodNanos;

    FixedRatePolicy(Duration period) {
        Objects.requireNonNull(period, "period");
        if (period.isZero() || period.isNegative()) {
            throw new IllegalArgumentException("period must be > 0");
        }
        if (period.compareTo(TaskScheduler.MAX_DELAY) > 0) {
            throw new IllegalArgumentException("period exceeds max supported duration");
        }
        this.periodNanos = period.toNanos();
    }

    @Override
    public boolean isRecurring() {
        return true;
    }

    @Override
    public long nextRunNanos(long scheduledAtNanos, long finishedAtNanos) {
        return scheduledAtNanos + periodNanos;
    }
}

final class FixedDelayPolicy implements SchedulePolicy {
    private final long delayNanos;

    FixedDelayPolicy(Duration delay) {
        Objects.requireNonNull(delay, "delay");
        if (delay.isZero() || delay.isNegative()) {
            throw new IllegalArgumentException("delay must be > 0");
        }
        if (delay.compareTo(TaskScheduler.MAX_DELAY) > 0) {
            throw new IllegalArgumentException("delay exceeds max supported duration");
        }
        this.delayNanos = delay.toNanos();
    }

    @Override
    public boolean isRecurring() {
        return true;
    }

    @Override
    public long nextRunNanos(long scheduledAtNanos, long finishedAtNanos) {
        return finishedAtNanos + delayNanos;
    }
}

interface ScheduledTaskHandle {
    String getTaskId();

    TaskState getState();

    boolean cancel();

    boolean isCancelled();

    boolean isDone();

    Throwable getFailure();
}

final class ScheduledTask implements ScheduledTaskHandle {
    final String taskId;
    final Runnable command;
    final SchedulePolicy policy;
    final long sequenceNumber;
    private final TaskScheduler scheduler;

    // Mutated ONLY while removed from scheduleSet and holding TaskScheduler.lock
    volatile long nextRunAtNanos;
    volatile Throwable failure;
    final AtomicReference<TaskState> state = new AtomicReference<>(TaskState.SCHEDULED);

    ScheduledTask(
            String taskId,
            Runnable command,
            SchedulePolicy policy,
            long nextRunAtNanos,
            long sequenceNumber,
            TaskScheduler scheduler) {
        this.taskId = taskId;
        this.command = command;
        this.policy = policy;
        this.nextRunAtNanos = nextRunAtNanos;
        this.sequenceNumber = sequenceNumber;
        this.scheduler = scheduler;
    }

    boolean transitionToCancelled() {
        while (true) {
            TaskState cur = state.get();
            if (cur == TaskState.COMPLETED || cur == TaskState.CANCELLED || cur == TaskState.FAILED) {
                return false;
            }
            if (state.compareAndSet(cur, TaskState.CANCELLED)) {
                return true;
            }
        }
    }

    @Override
    public String getTaskId() {
        return taskId;
    }

    @Override
    public TaskState getState() {
        return state.get();
    }

    @Override
    public boolean cancel() {
        return scheduler.cancelTask(this);
    }

    @Override
    public boolean isCancelled() {
        return state.get() == TaskState.CANCELLED;
    }

    @Override
    public boolean isDone() {
        TaskState cur = state.get();
        return cur == TaskState.COMPLETED || cur == TaskState.CANCELLED || cur == TaskState.FAILED;
    }

    @Override
    public Throwable getFailure() {
        return failure;
    }
}

final class TaskScheduler {
    // Bound delays to <= 2^62 ns (~146 years) so pairwise (a - b) never overflows signed 64-bit math
    static final long MAX_DELAY_NANOS = Long.MAX_VALUE / 2;
    static final Duration MAX_DELAY = Duration.ofNanos(MAX_DELAY_NANOS);

    private static final Comparator<ScheduledTask> TASK_ORDER = (a, b) -> {
        int cmp = compareNanos(a.nextRunAtNanos, b.nextRunAtNanos);
        if (cmp != 0) {
            return cmp;
        }
        return Long.compare(a.sequenceNumber, b.sequenceNumber);
    };

    static int compareNanos(long a, long b) {
        long diff = a - b;
        if (diff < 0L) {
            return -1;
        }
        if (diff > 0L) {
            return 1;
        }
        return 0;
    }

    private final TreeSet<ScheduledTask> scheduleSet = new TreeSet<>(TASK_ORDER);
    private final Map<String, ScheduledTask> registry = new ConcurrentHashMap<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition earliestChanged = lock.newCondition();
    private final ExecutorService workers;
    private final Thread dispatcher;

    private boolean shutdown = false; // Guarded strictly by lock
    private long seq = 0L;            // Guarded strictly by lock

    TaskScheduler(int workerThreads) {
        if (workerThreads <= 0) {
            throw new IllegalArgumentException("workerThreads must be > 0");
        }
        this.workers = Executors.newFixedThreadPool(workerThreads);
        this.dispatcher = new Thread(this::dispatchLoop, "task-scheduler-dispatcher");
        this.dispatcher.setDaemon(true);
        this.dispatcher.start();
    }

    ScheduledTaskHandle scheduleOneShot(Runnable command, Duration delay) {
        return submit(command, delay, new OneShotPolicy());
    }

    ScheduledTaskHandle scheduleAtFixedRate(Runnable command, Duration initialDelay, Duration period) {
        return submit(command, initialDelay, new FixedRatePolicy(period));
    }

    ScheduledTaskHandle scheduleWithFixedDelay(Runnable command, Duration initialDelay, Duration delay) {
        return submit(command, initialDelay, new FixedDelayPolicy(delay));
    }

    private ScheduledTaskHandle submit(Runnable command, Duration initialDelay, SchedulePolicy policy) {
        Objects.requireNonNull(command, "command");
        Objects.requireNonNull(initialDelay, "initialDelay");
        Objects.requireNonNull(policy, "policy");
        if (initialDelay.isNegative()) {
            throw new IllegalArgumentException("initialDelay must be >= 0");
        }
        if (initialDelay.compareTo(MAX_DELAY) > 0) {
            throw new IllegalArgumentException("initialDelay exceeds max supported duration");
        }

        String id = "TASK-" + UUID.randomUUID();
        long delayNanos = initialDelay.toNanos();

        lock.lock();
        try {
            if (shutdown) {
                throw new IllegalStateException("Scheduler is shut down");
            }
            long runAt = System.nanoTime() + delayNanos;
            ScheduledTask task = new ScheduledTask(id, command, policy, runAt, seq++, this);
            registry.put(id, task);

            ScheduledTask prevHead = scheduleSet.isEmpty() ? null : scheduleSet.first();
            scheduleSet.add(task);
            if (prevHead == null || scheduleSet.first() == task) {
                earliestChanged.signal();
            }
            return task;
        } finally {
            lock.unlock();
        }
    }

    boolean cancel(String taskId) {
        if (taskId == null) {
            return false;
        }
        return cancelTask(registry.get(taskId));
    }

    boolean cancelTask(ScheduledTask task) {
        if (task == null || !task.transitionToCancelled()) {
            return false;
        }
        lock.lock();
        try {
            ScheduledTask prevHead = scheduleSet.isEmpty() ? null : scheduleSet.first();
            boolean removed = scheduleSet.remove(task);
            if (removed && prevHead == task) {
                earliestChanged.signal();
            }
        } finally {
            lock.unlock();
        }
        registry.remove(task.taskId, task);
        return true;
    }

    int getQueuedCount() {
        lock.lock();
        try {
            return scheduleSet.size();
        } finally {
            lock.unlock();
        }
    }

    boolean isShutdown() {
        lock.lock();
        try {
            return shutdown;
        } finally {
            lock.unlock();
        }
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
                    long waitNanos = head.nextRunAtNanos - System.nanoTime();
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

            final ScheduledTask task = dueTask;
            if (!task.state.compareAndSet(TaskState.SCHEDULED, TaskState.RUNNING)) {
                registry.remove(task.taskId, task);
                continue;
            }
            try {
                workers.submit(() -> executeTask(task));
            } catch (RejectedExecutionException rejected) {
                task.state.compareAndSet(TaskState.RUNNING, TaskState.CANCELLED);
                registry.remove(task.taskId, task);
            }
        }
    }

    private void executeTask(ScheduledTask task) {
        if (task.state.get() == TaskState.CANCELLED) {
            registry.remove(task.taskId, task);
            return;
        }

        long scheduledAt = task.nextRunAtNanos;
        Throwable thrown = null;
        try {
            task.command.run();
        } catch (Throwable t) {
            thrown = t;
            task.failure = t;
            System.err.println("[TaskScheduler] Task " + task.taskId + " failed: " + t);
        }

        if (thrown != null) {
            task.state.compareAndSet(TaskState.RUNNING, TaskState.FAILED);
            registry.remove(task.taskId, task);
            return;
        }

        if (!task.policy.isRecurring()) {
            task.state.compareAndSet(TaskState.RUNNING, TaskState.COMPLETED);
            registry.remove(task.taskId, task);
            return;
        }

        long finishedAt = System.nanoTime();
        long nextRun = task.policy.nextRunNanos(scheduledAt, finishedAt);

        lock.lock();
        try {
            if (shutdown) {
                task.state.compareAndSet(TaskState.RUNNING, TaskState.COMPLETED);
                registry.remove(task.taskId, task);
                return;
            }
            if (!task.state.compareAndSet(TaskState.RUNNING, TaskState.SCHEDULED)) {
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

    void shutdown() {
        lock.lock();
        try {
            if (!shutdown) {
                shutdown = true;
                for (ScheduledTask pending : scheduleSet) {
                    pending.state.compareAndSet(TaskState.SCHEDULED, TaskState.CANCELLED);
                    registry.remove(pending.taskId, pending);
                }
                scheduleSet.clear();
                earliestChanged.signalAll();
            }
        } finally {
            lock.unlock();
        }
        workers.shutdown();
    }

    void shutdownNow() {
        shutdown();
        dispatcher.interrupt();
        workers.shutdownNow();
    }

    boolean awaitTermination(Duration timeout) throws InterruptedException {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must be >= 0");
        }
        if (timeout.compareTo(MAX_DELAY) > 0) {
            throw new IllegalArgumentException("timeout exceeds max supported duration");
        }
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining > 0L) {
            dispatcher.join(TimeUnit.NANOSECONDS.toMillis(remaining), (int) (remaining % 1_000_000L));
        }
        if (dispatcher.isAlive()) {
            return false;
        }
        long workerWait = Math.max(0L, deadlineNanos - System.nanoTime());
        return workers.awaitTermination(workerWait, TimeUnit.NANOSECONDS);
    }
}
