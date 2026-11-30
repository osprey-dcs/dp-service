package com.ospreydcs.dp.service.common.mongo.migration;

import com.mongodb.ReadPreference;
import com.mongodb.client.MongoDatabase;
import com.ospreydcs.dp.service.common.exception.DpException;
import com.ospreydcs.dp.service.common.handler.QueueHandlerBase;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.IntConsumer;

/**
 * Watches the schema version marker while a service serves, and tells it to leave when the
 * schema it was started against is being migrated or has changed (issue #331).
 *
 * <p>The version is otherwise checked only at startup. A process already serving when a newer
 * build begins migrating would go on reading and writing for the whole migration, which under a
 * Kubernetes {@code RollingUpdate} is the normal case, not a mistake. The watch reads the marker
 * every {@link #SCHEMA_WATCH_INTERVAL_MILLIS}, <b>the first time immediately</b> (a claim can land
 * between the startup check and {@code READY}), and classifies what it read with
 * {@link #evaluate}. On the first leave result it stops itself and calls its leave callback on its
 * own thread; the server then cancels its calls, drains and exits, and the restart goes through
 * the startup check, which is the single authority on whether this build may serve.
 *
 * <p><b>The timings are constants, coupled across builds.</b> A newer build's migrator waits
 * {@link SchemaMigrationRunner#CLAIM_QUIET_PERIOD_MILLIS} after it claims, and that has to outlast
 * an <i>older</i> build's interval plus its drain. A newer build cannot know an older
 * deployment's configured value, so there is none.
 *
 * <p><b>The read is bounded on the client and goes to the primary.</b> It goes through a view of
 * the database built once ({@link #watchView}): {@code withTimeout} is the driver's client-side
 * operation timeout, which bounds server selection, the socket read and the server's execution
 * together. A server-side {@code maxTimeMS} alone would leave a read stuck on a dead connection
 * blocking this thread for ever, since the default socket timeout is infinite. The service's
 * database is {@code primaryPreferred}; a lagging secondary read during an election could show a
 * stale claim and send every process out at once, so the watch reads {@code primary()}, and a read
 * that fails for want of one is treated as no change.
 *
 * <p><b>A failed read changes nothing.</b> Read as "changed", a Mongo blip would restart every
 * service at once into a startup that fails while Mongo is down. It is logged, and the
 * {@code dp.schema.watch.read.age} gauge ({@link #readAgeSeconds()}) shows how long the watch has
 * been blind, including in the case it exists for: a watch that stops reading without failing.
 *
 * <p>The database to watch is registered by the runner at the end of a successful startup check
 * ({@link #register}); see that method for why a static holder.
 */
public final class SchemaWatch {

    private static final Logger logger = LogManager.getLogger();

    /** How often the marker is read while the service serves. */
    public static final long SCHEMA_WATCH_INTERVAL_MILLIS = 5_000L;

    /** The client-side bound on one read of the marker. */
    public static final long SCHEMA_WATCH_READ_TIMEOUT_MILLIS = 2_000L;

    /**
     * How long {@link #stop()} waits for a read in progress: the read timeout plus a margin, so
     * that the caller does not close the client under a read that is about to fail anyway.
     */
    public static final long SCHEMA_WATCH_STOP_WAIT_MILLIS = 3_000L;

    // After the first failure of a run of failures, which is logged with its trace.
    static final long FAILURE_LOG_INTERVAL_MILLIS = 60_000L;

    // The exit status of a fatal error, as on a handler worker and the init thread.
    private static final int EXIT_STATUS_FATAL_ERROR = 3;

    /** Reads the marker; the production source reads it through {@link #watchView}. */
    @FunctionalInterface
    public interface MarkerSource {
        SchemaVersionMarker.MarkerState read() throws DpException;
    }

    /** What one read of the marker means for a serving process. */
    public record Result(boolean leave, String reason) {

        static final Result UNCHANGED = new Result(false, "unchanged");

        static Result leave(String reason) {
            return new Result(true, reason);
        }
    }

    // ------------------------------------------------------------------
    // classification
    // ------------------------------------------------------------------

    /**
     * Classifies a marker read by a process serving at {@code targetVersion}. Anything but an
     * unclaimed marker at exactly this version with no migration started means the process can no
     * longer show that the schema matches its binary, and every such case gets the same response:
     * leave, and let the startup check decide.
     */
    public static Result evaluate(SchemaVersionMarker.MarkerState state, int targetVersion) {

        if (!state.present()) {
            return Result.leave(
                    "the schema version marker is gone: the database was replaced or the marker "
                            + "deleted");
        }
        if (state.migrating()) {
            return Result.leave(
                    "a schema migration is in progress (claimed at version " + state.version()
                            + (state.claimTargetVersion() == null
                                    ? "" : " towards " + state.claimTargetVersion())
                            + " by " + state.migratingHost()
                            + (state.migrationFailed() ? ", marked failed" : "") + ")");
        }
        if (state.applyingVersion() != null) {
            return Result.leave(
                    "schema migration version " + state.applyingVersion() + " was started and "
                            + "not recorded");
        }
        if (state.version() > targetVersion) {
            return Result.leave(
                    "the database was migrated to schema version " + state.version()
                            + ", past this build's " + targetVersion);
        }
        if (state.version() < targetVersion) {
            return Result.leave(
                    "the schema version marker reads " + state.version() + ", below this "
                            + "build's " + targetVersion + ": it was rewound or the database "
                            + "restored");
        }
        return Result.UNCHANGED;
    }

    // ------------------------------------------------------------------
    // the database the startup check verified
    // ------------------------------------------------------------------

    private static volatile MongoDatabase verifiedDatabase = null;

    /**
     * Records the database whose schema the runner just verified, for the server to watch once
     * it is ready.
     *
     * <p>Static, as {@code InitializationStatus} is: it describes the database, not a server, and
     * the Mongo clients are built inside the handlers' init, below anything the server can reach.
     * Each process runs the runner through two clients, so this is written twice; <b>the last
     * registration wins</b>, which is sound because both name the same database through clients
     * of the same configuration, and both stay open until the service is finalized.
     */
    public static void register(MongoDatabase database) {
        verifiedDatabase = database;
    }

    /** The database to watch, or null if no startup check registered one (no Mongo client). */
    public static MongoDatabase verifiedDatabase() {
        return verifiedDatabase;
    }

    /**
     * Forgets the registration. The server calls this before initializing, so that it cannot pick
     * up a database registered by an earlier server in the same JVM.
     */
    public static void clear() {
        verifiedDatabase = null;
    }

    /** The view every read of the watch goes through; see the class comment. */
    // withTimeout is @Alpha(Reason.CLIENT): a change to it surfaces as a compile error on a driver
    // upgrade, not as a silent change in behavior, which is acceptable at one call site.
    static MongoDatabase watchView(MongoDatabase database) {
        return database
                .withReadPreference(ReadPreference.primary())
                .withTimeout(SCHEMA_WATCH_READ_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
    }

    // ------------------------------------------------------------------
    // the watcher
    // ------------------------------------------------------------------

    private final MarkerSource source;
    private final int targetVersion;
    private final long intervalMillis;
    private final Consumer<String> onLeave;
    private final IntConsumer halt;
    private final ScheduledThreadPoolExecutor executor;

    // Set by a leave result or by stop(); no tick runs after it.
    private final AtomicBoolean stopped = new AtomicBoolean(false);
    // Set only by a leave result: stop() then has nothing to wait for.
    private volatile boolean left = false;
    private volatile Thread watchThread = null;

    private volatile long lastSuccessNanos;
    private long failureRunStartNanos = 0;     // watch thread only
    private long lastFailureLogNanos = 0;      // watch thread only
    private int failuresInRun = 0;             // watch thread only

    private SchemaWatch(
            String serviceName, MarkerSource source, int targetVersion, long intervalMillis,
            Consumer<String> onLeave, IntConsumer halt) {

        this.source = source;
        this.targetVersion = targetVersion;
        this.intervalMillis = intervalMillis;
        this.onLeave = onLeave;
        this.halt = halt;
        this.lastSuccessNanos = System.nanoTime();
        this.executor = new ScheduledThreadPoolExecutor(1, runnable -> {
            final Thread thread = new Thread(runnable, "dp-schema-watch-" + serviceName);
            thread.setDaemon(true);
            watchThread = thread;
            return thread;
        });
        // A delayed tick is cancelled by shutdown() rather than run, so that stop() waits only
        // for a tick already in progress.
        executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    /**
     * Starts watching {@code database} at {@code targetVersion}, the first read now.
     *
     * @param onLeave called once, on the watch thread, with the reason, on the first leave result
     */
    public static SchemaWatch start(
            String serviceName, MongoDatabase database, int targetVersion,
            Consumer<String> onLeave) {

        final MongoDatabase view = watchView(database);
        final SchemaWatch watch = new SchemaWatch(
                serviceName, () -> SchemaVersionMarker.read(view), targetVersion,
                SCHEMA_WATCH_INTERVAL_MILLIS, onLeave, status -> Runtime.getRuntime().halt(status));
        watch.schedule(0);
        return watch;
    }

    /** Test seam: a source in place of the database, a short interval and an observable halt. */
    public static SchemaWatch startForTest(
            String serviceName, MarkerSource source, int targetVersion, long intervalMillis,
            Consumer<String> onLeave, IntConsumer halt) {

        final SchemaWatch watch = new SchemaWatch(
                serviceName, source, targetVersion, intervalMillis, onLeave, halt);
        watch.schedule(0);
        return watch;
    }

    private void schedule(long delayMillis) {
        try {
            executor.schedule(this::tick, delayMillis, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException ex) {
            // stop() shut the executor down between the check and this call
        }
    }

    private void tick() {
        if (stopped.get()) {
            return;
        }
        try {
            final Result result = readOnce();
            if (result != null && result.leave()) {
                // Marked stopped first, and atomically against stop(): a leave seen after the
                // server began stopping is not acted on. No further tick is scheduled, and the
                // executor is shut down without interrupting this thread, which goes on to run
                // the server's leave.
                if (stopped.compareAndSet(false, true)) {
                    left = true;
                    executor.shutdown();
                    logger.error(
                            "the database schema is no longer the one this service was started "
                                    + "against: {}. The service is leaving.",
                            result.reason());
                    onLeave.accept(result.reason());
                }
                return;
            }
        } catch (Throwable throwable) {
            if (QueueHandlerBase.isFatal(throwable)) {
                try {
                    System.err.println("fatal error on the schema watch thread; halting");
                } finally {
                    halt.accept(EXIT_STATUS_FATAL_ERROR);
                }
                return;
            }
            try {
                logger.error("unexpected error in the schema watch; it goes on: {}", throwable, throwable);
            } catch (Throwable reportingFailure) {
                // the watch going on matters more than the report
            }
        }
        if (!stopped.get()) {
            schedule(intervalMillis);
        }
    }

    /** One read and its classification, or null if the read failed (no change, D6). */
    private Result readOnce() {
        final SchemaVersionMarker.MarkerState state;
        try {
            state = source.read();
        } catch (DpException | RuntimeException ex) {
            onReadFailure(ex);
            return null;
        }
        onReadSuccess();
        return evaluate(state, targetVersion);
    }

    private void onReadSuccess() {
        final long now = System.nanoTime();
        lastSuccessNanos = now;
        if (failuresInRun > 0) {
            logger.info(
                    "the schema watch read the marker again after {} failed read(s) over {} s",
                    failuresInRun, TimeUnit.NANOSECONDS.toSeconds(now - failureRunStartNanos));
            failuresInRun = 0;
        }
    }

    private void onReadFailure(Exception ex) {
        final long now = System.nanoTime();
        if (failuresInRun == 0) {
            failureRunStartNanos = now;
            lastFailureLogNanos = now;
            logger.warn(
                    "the schema watch could not read the schema version marker; the service goes "
                            + "on serving and the watch retries every {} ms: {}",
                    intervalMillis, ex.getMessage(), ex);
        } else if (now - lastFailureLogNanos
                >= TimeUnit.MILLISECONDS.toNanos(FAILURE_LOG_INTERVAL_MILLIS)) {
            lastFailureLogNanos = now;
            logger.warn(
                    "the schema watch has not read the schema version marker for {} s ({} failed "
                            + "read(s)); last error: {}",
                    TimeUnit.NANOSECONDS.toSeconds(now - lastSuccessNanos), failuresInRun + 1,
                    ex.getMessage(), ex);
        }
        failuresInRun++;
    }

    /**
     * Stops the watch, for a caller on another thread (the server stopping).
     *
     * <p><b>It never interrupts.</b> It can be called from the shutdown hook while the watch
     * thread is inside the server's leave, so it does nothing from the watch thread or once the
     * watch has stopped itself, and otherwise shuts the executor down without
     * {@code shutdownNow()}. It then waits up to {@link #SCHEMA_WATCH_STOP_WAIT_MILLIS} for a read
     * in progress, so that the caller does not close the client under it; the client-side read
     * timeout is what makes that wait enough. Should a read outlast it, the stop goes on
     * regardless: the thread is a daemon.
     */
    public void stop() {
        if (Thread.currentThread() == watchThread) {
            stopped.set(true);
            return;
        }
        stopped.set(true);
        if (left) {
            return;
        }
        executor.shutdown();
        try {
            if (!executor.awaitTermination(SCHEMA_WATCH_STOP_WAIT_MILLIS, TimeUnit.MILLISECONDS)) {
                logger.warn(
                        "the schema watch did not finish its read within {} ms of being stopped; "
                                + "stopping regardless",
                        SCHEMA_WATCH_STOP_WAIT_MILLIS);
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    /** True once the watch has stopped, by a leave result or by {@link #stop()}. */
    public boolean isStopped() {
        return stopped.get();
    }

    /**
     * Seconds since the last successful read (since the start, before the first), or null once
     * the watch has stopped, so that the gauge reports nothing for a watch that is not running.
     */
    public Double readAgeSeconds() {
        if (stopped.get()) {
            return null;
        }
        return (System.nanoTime() - lastSuccessNanos) / 1e9;
    }
}
