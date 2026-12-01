package com.ospreydcs.dp.service.common.server;

import com.ospreydcs.dp.service.common.config.ConfigurationManager;
import com.ospreydcs.dp.service.common.grpc.GrpcHealthService;
import com.ospreydcs.dp.service.common.grpc.GrpcHealthService.ServingStatus;
import com.ospreydcs.dp.service.common.grpc.ReadinessGate;
import com.ospreydcs.dp.service.common.handler.QueueHandlerBase;
import com.ospreydcs.dp.service.common.mongo.migration.SchemaMigrationRunner;
import com.ospreydcs.dp.service.common.mongo.migration.SchemaWatch;
import com.ospreydcs.dp.service.common.telemetry.DpMetrics;
import com.ospreydcs.dp.service.common.telemetry.DpTelemetry;
import com.mongodb.client.MongoDatabase;
import io.grpc.BindableService;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Base of every dp gRPC server: binds the port, serves the gRPC health service, and initializes
 * the service on a background thread (issue #293).
 *
 * <p><b>The port is bound before the service is initialized.</b> Initialization includes the
 * schema migrations, which on a large archive take hours. With nothing listening for that long a
 * Kubernetes probe kills the process that is migrating. So {@link #start()} binds at once, and
 * until initialization succeeds the health service reports {@code NOT_SERVING} and a
 * {@link ReadinessGate} ends every other call with {@code UNAVAILABLE}, saying why.
 *
 * <p><b>A process that cannot initialize must still exit non-zero.</b> Before #254 the failure
 * mode was a server serving from an uninitialized handler. Now it would be a process that is
 * alive, bound and {@code NOT_SERVING} for ever, which a supervisor that does not probe readiness
 * (every deployment outside Kubernetes) would never notice. {@link #run()} is the one place that
 * turns a failed initialization into an exit status; every {@code main()} calls it.
 *
 * <p>The lifecycle is one field under one lock:
 * <ul>
 *   <li>{@code INITIALIZING} → {@code READY}: the init thread, when {@link #initService_()}
 *       returns true. It opens the gate, sets health to {@code SERVING}, and logs.</li>
 *   <li>{@code INITIALIZING} → {@code FAILED}: the init thread, on a false return or anything
 *       thrown. <b>{@code FAILED} is terminal</b>: the shutdown hook leaves it, because
 *       {@code System.exit()} runs the hook and {@link #run()} reads this field to choose the
 *       exit status.</li>
 *   <li>{@code INITIALIZING} or {@code READY} → {@code STOPPING}: {@link #stopServer()}.</li>
 *   <li>{@code READY} → {@code SCHEMA_CHANGED}: the schema watch, through
 *       {@link #leaveService(String)}, when the database schema is being migrated or no longer
 *       matches this build (issue #331). <b>Terminal, like {@code FAILED}</b>: {@link #run()}
 *       reads it to drain the handler and exit with {@link #EXIT_STATUS_SCHEMA_CHANGED}, and
 *       {@link #stopServer()}, {@link #blockUntilShutdown()} and the shutdown hook leave it
 *       alone.</li>
 * </ul>
 * {@link #finiService_()} is called by the thread that stops the server only when it found
 * {@code READY}. While {@code INITIALIZING}, the handler is half built and belongs to the init
 * thread, which cleans up after itself if it finishes into {@code STOPPING}. In
 * {@code SCHEMA_CHANGED} it is {@link #run()}'s, and a stop waits for that drain.
 *
 * <p><b>Leaving service is an exit (issue #331).</b> A process that leaves closes the gate, sets
 * health {@code NOT_SERVING}, cancels every open call (an ingestion stream never ends by itself),
 * drains its handler, and exits with status 4. Its restart goes through the startup check, which
 * waits while a migration runs and decides whether this build may serve again. Staying up
 * {@code NOT_SERVING} and reopening would need a second copy of that check here, and after a
 * migration to a newer version would be alive and {@code NOT_SERVING} for ever.
 */
public abstract class GrpcServerBase {

    /** Where the process is; see the class comment for the transitions. */
    protected enum Lifecycle { NEW, INITIALIZING, READY, FAILED, STOPPING, SCHEMA_CHANGED }

    /**
     * The health service name that is {@code SERVING} from the bind until the server stops.
     *
     * <p>It exists because a Kubernetes gRPC probe succeeds only on {@code SERVING}. A gRPC
     * liveness probe with no service name would therefore kill a process for the whole of a
     * migration, which is the incident #293 was filed for. A deployment that wants a gRPC
     * liveness probe names this service; it says only that the process is up and answering.
     */
    public static final String HEALTH_SERVICE_LIVENESS = "liveness";

    /** Exit status of a process whose initialization failed. */
    public static final int EXIT_STATUS_INIT_FAILED = 1;

    /** Exit status after a fatal error, the one {@code -XX:+ExitOnOutOfMemoryError} uses. */
    public static final int EXIT_STATUS_FATAL_ERROR = 3;

    /**
     * Exit status of a process that left service because the database schema was being migrated
     * or had changed under it (issue #331). A leave cut short by a {@code SIGTERM} exits with the
     * signal's status instead (143): the signal handler holds the JVM's shutdown lock while the
     * hooks run, so the exit called after the drain blocks until the JVM halts.
     */
    public static final int EXIT_STATUS_SCHEMA_CHANGED = 4;

    // constants
    private static final int TIMEOUT_TERMINATION_SECS = 30;
    // After the termination wait, how long cancelled calls get to end (issue #331).
    private static final int TIMEOUT_CANCEL_SECS = 5;
    private static final String CFG_KEY_INCOMING_MESSAGE_SIZE_LIMIT_BYTES = "GrpcServer.incomingMessageSizeLimitBytes";
    private static final int DEFAULT_INCOMING_MESSAGE_SIZE_LIMIT_BYTES = 4_096_000;
    private static final String CFG_KEY_SERVER_KEEP_ALIVE_TIME_SECONDS = "GrpcServer.keepAliveTimeSeconds";
    private static final int DEFAULT_SERVER_KEEP_ALIVE_TIME_SECONDS = 60;
    private static final String CFG_KEY_SERVER_KEEP_ALIVE_TIMEOUT_SECONDS = "GrpcServer.keepAliveTimeoutSeconds";
    private static final int DEFAULT_SERVER_KEEP_ALIVE_TIMEOUT_SECONDS = 20;
    private static final String CFG_KEY_SERVER_PERMIT_KEEP_ALIVE_TIME_SECONDS = "GrpcServer.permitKeepAliveTimeSeconds";
    private static final int DEFAULT_SERVER_PERMIT_KEEP_ALIVE_TIME_SECONDS = 30;
    private static final String CFG_KEY_SERVER_PERMIT_KEEP_ALIVE_WITHOUT_CALLS = "GrpcServer.permitKeepAliveWithoutCalls";
    private static final boolean DEFAULT_SERVER_PERMIT_KEEP_ALIVE_WITHOUT_CALLS = true;

    // static variables
    private static final Logger LOGGER = LogManager.getLogger();

    // instance variables
    private volatile Server server;
    private final BindableService serviceImpl;
    private final ReadinessGate gate = new ReadinessGate(InitializationStatus::describe);
    private volatile GrpcHealthService healthService;
    private String healthServiceName;

    private final Object lifecycleLock = new Object();
    private Lifecycle lifecycle = Lifecycle.NEW; // guarded by lifecycleLock

    private volatile long startNanos;
    // the final initialization time, or -1 until the service is ready
    private volatile long initElapsedNanos = -1;

    private final List<AutoCloseable> gauges = new ArrayList<>(); // guarded by itself

    private volatile Thread initThread;

    // The schema watch (issue #331). Started and published under lifecycleLock only while READY,
    // taken and nulled under it by stopServer(), so a stop racing the start leaves none running.
    private volatile SchemaWatch schemaWatch; // written under lifecycleLock
    // Counted down by run() once the handler has drained after a leave; a stop in SCHEMA_CHANGED
    // waits on it, so that a SIGTERM arriving during the drain does not cut it short.
    private CountDownLatch drainComplete; // guarded by lifecycleLock

    public GrpcServerBase(BindableService serviceImpl) {
        this.serviceImpl = serviceImpl;
    }

    protected static ConfigurationManager configMgr() {
        return ConfigurationManager.getInstance();
    }

    // abstract methods

    /**
     * Initializes the service implementation and its handler. Called on the init thread, after
     * the gRPC port is bound (issue #293).
     *
     * <p>Returns a boolean rather than void so that a failure stops the process. Any
     * implementation must return the result of its {@code serviceImpl.init(...)} call rather than
     * swallowing it: a false return, like anything thrown, moves the server to {@code FAILED} and
     * ends the process with a non-zero status through {@link #run()}. An implementation that
     * logged and returned true would leave the gate open in front of an uninitialized handler,
     * the #254 defect.
     *
     * @return true if the service is ready to serve requests
     */
    protected abstract boolean initService_();
    protected abstract void finiService_();
    protected abstract int getPort_();

    /**
     * This server's short service name, used for {@code otel.service.name} and as the
     * {@code dp.service} attribute value (issue #212). Implementations return the matching
     * {@code DpMetrics.SERVICE_*} constant, so that the resource attribute a scrape carries and
     * the attribute the handler metrics carry are the same string.
     */
    protected abstract String getServiceName_();

    /**
     * Port for this server's Prometheus scrape endpoint (issue #212, D7).
     *
     * <p>Each service has its own default because {@code doc/running.md} runs all four on one
     * host; a shared default would mean the second service to start failed to bind and, per
     * {@link DpTelemetry#init}, failed to start at all.
     */
    protected abstract int getMetricsPort_();

    private static int getIncomingMessageSizeLimitBytes() {
        return configMgr().getConfigInteger(
                CFG_KEY_INCOMING_MESSAGE_SIZE_LIMIT_BYTES,
                DEFAULT_INCOMING_MESSAGE_SIZE_LIMIT_BYTES);
    }

    /**
     * Builds the health service with every status this server reports before it is ready.
     *
     * <p><b>All three statuses are set here, before any server is built</b>, so that there is no
     * moment after the bind in which a readiness probe could pass on a service that has no
     * handler. One method does it so that the order cannot be got wrong at the call site, and the
     * test can read its result without racing a bind.
     *
     * @param serviceName the full name of the gRPC service, from its descriptor
     */
    static GrpcHealthService newHealthService(String serviceName) {
        final GrpcHealthService health = new GrpcHealthService();
        health.setStatus(GrpcHealthService.SERVICE_NAME_ALL_SERVICES, ServingStatus.NOT_SERVING);
        health.setStatus(serviceName, ServingStatus.NOT_SERVING);
        health.setStatus(HEALTH_SERVICE_LIVENESS, ServingStatus.SERVING);
        return health;
    }

    /**
     * Starts the server, blocks until it stops, and ends the process with a non-zero status if
     * initialization failed. Every {@code main()} is this one call.
     *
     * <p>{@code System.exit()}, not a throw out of {@code main()}: a throw ends the process only
     * if no non-daemon thread remains, and an exit status that depends on which threads a failed
     * initialization happened to start is not a contract. The exit runs the shutdown hook, which
     * finds {@code FAILED} and has nothing left to do for the service.
     */
    public void run() throws IOException, InterruptedException {
        start();
        blockUntilShutdown();
        final Lifecycle lifecycleNow = getLifecycle();
        if (lifecycleNow == Lifecycle.FAILED) {
            closeGauges();
            DpTelemetry.shutdown();
            exitProcess(EXIT_STATUS_INIT_FAILED);
        } else if (lifecycleNow == Lifecycle.SCHEMA_CHANGED) {
            drainAfterLeaving();
            closeGauges();
            DpTelemetry.shutdown();
            exitProcess(EXIT_STATUS_SCHEMA_CHANGED);
        }
    }

    /**
     * Drains the handler after the service left, then releases any stop waiting for that. The
     * latch is counted down in a {@code finally}, so that a drain that throws cannot hold a
     * {@code SIGTERM}'s hook until its timeout.
     */
    private void drainAfterLeaving() {
        final CountDownLatch latch;
        synchronized (lifecycleLock) {
            latch = drainComplete;
        }
        try {
            finiService_();
        } catch (Throwable throwable) {
            if (QueueHandlerBase.isFatal(throwable)) {
                haltProcess(EXIT_STATUS_FATAL_ERROR);
            }
            try {
                LOGGER.error("error draining the service after leaving: {}", throwable, throwable);
            } catch (Throwable reportingFailure) {
                // the exit that follows is what matters
            }
        } finally {
            if (latch != null) {
                latch.countDown();
            }
        }
    }

    /**
     * Binds the gRPC port, then starts initialization on a background thread and returns.
     *
     * <p>Throws for what fails before that thread starts: the metrics bind and the gRPC bind. A
     * failed initialization does not throw from here; see {@link #run()}.
     */
    protected void start() throws IOException {

        // Telemetry is initialized first, and before initService_() in particular, and that
        // ordering is load-bearing: the Mongo client and the request handlers create their
        // instruments during their own init, and DpMetrics builds each instrument lazily against
        // whatever meter DpTelemetry holds at first use. Initialized afterwards, every instrument
        // created during service init would be bound to the no-op meter and would silently record
        // nothing for the life of the process.
        DpTelemetry.init(getServiceName_(), getMetricsPort_());

        startNanos = System.nanoTime();

        try {
            registerGauges();

            int port = getPort_();

            int keepAliveTimeSeconds = configMgr().getConfigInteger(
                    CFG_KEY_SERVER_KEEP_ALIVE_TIME_SECONDS,
                    DEFAULT_SERVER_KEEP_ALIVE_TIME_SECONDS
            );
            int keepAliveTimeoutSeconds = configMgr().getConfigInteger(
                    CFG_KEY_SERVER_KEEP_ALIVE_TIMEOUT_SECONDS,
                    DEFAULT_SERVER_KEEP_ALIVE_TIMEOUT_SECONDS
            );
            int permitKeepAliveTime = configMgr().getConfigInteger(
                    CFG_KEY_SERVER_PERMIT_KEEP_ALIVE_TIME_SECONDS,
                    DEFAULT_SERVER_PERMIT_KEEP_ALIVE_TIME_SECONDS
            );
            boolean permitKeepAliveWithoutCalls = configMgr().getConfigBoolean(
                    CFG_KEY_SERVER_PERMIT_KEEP_ALIVE_WITHOUT_CALLS,
                    DEFAULT_SERVER_PERMIT_KEEP_ALIVE_WITHOUT_CALLS
            );

            // The service goes behind the gate; the health service does not, since it is what
            // answers while the gate is closed.
            final ServerServiceDefinition serviceDefinition = serviceImpl.bindService();
            healthServiceName = serviceDefinition.getServiceDescriptor().getName();
            healthService = newHealthService(healthServiceName);

            final ServerBuilder<?> serverBuilder =
                    Grpc.newServerBuilderForPort(port, InsecureServerCredentials.create())
                            .addService(ServerInterceptors.intercept(serviceDefinition, gate))
                            .addService(healthService.bindService())
                            .maxInboundMessageSize(getIncomingMessageSizeLimitBytes())
                            .keepAliveTime(keepAliveTimeSeconds, TimeUnit.SECONDS)
                            .keepAliveTimeout(keepAliveTimeoutSeconds, TimeUnit.SECONDS)
                            .permitKeepAliveTime(permitKeepAliveTime, TimeUnit.SECONDS)
                            .permitKeepAliveWithoutCalls(permitKeepAliveWithoutCalls);

            // Installs gRPC's own server-side metrics (grpc.server.call.duration and friends).
            // This must happen before build(): the interceptors it adds cannot be applied to a
            // built server. The integration-test wrapper calls the same helper on its in-process
            // builder, so what the ITs exercise is the configuration production runs.
            DpTelemetry.configureServerBuilder(serverBuilder);

            server = serverBuilder.build().start();

            LOGGER.info("Server started, listening on {}; initializing the service", server.getPort());

        } catch (IOException | RuntimeException e) {
            // The metrics port is already bound, and the shutdown hook that would release it is
            // registered below, past this throw. Without this, an in-process caller that catches
            // and retries hits a metrics port its own previous attempt still holds, and reports a
            // telemetry bind error in place of the real gRPC bind failure.
            closeGauges();
            DpTelemetry.shutdown();
            throw e;
        }

        synchronized (lifecycleLock) {
            lifecycle = Lifecycle.INITIALIZING;
        }

        // Registered before initialization starts, so that a SIGTERM during a migration stops the
        // server and telemetry in order. It does not touch the migration: the claim is left to
        // the lease, and the next process takes it over (#293 D4).
        Runtime.getRuntime().addShutdownHook(new Thread() {
            @Override
            public void run() {
                // Use stderr here since the logger may have been reset by its JVM shutdown hook.
                System.err.println("*** shutting down gRPC server since JVM is shutting down");
                try {
                    stopServer();
                } catch (InterruptedException e) {
                    e.printStackTrace(System.err);
                }
                System.err.println("*** server shut down");
            }
        });

        // Not a daemon: while it runs, the process is doing its startup work.
        final Thread thread = new Thread(this::initialize, "dp-init-" + getServiceName_());
        thread.setDaemon(false);
        initThread = thread;
        thread.start();
    }

    /**
     * The init thread's body: runs {@link #initService_()} and makes the transition out of
     * {@code INITIALIZING}.
     *
     * <p><b>Nothing may escape this method, and the failure path depends on nothing that can
     * fail.</b> The whole failure signal crosses to {@link #run()} through the server
     * terminating. If logging the failure threw first (it formats an arbitrary exception and
     * allocates, the PR #318 case), this thread would end with the server bound and
     * {@code main()} parked: alive, bound and {@code NOT_SERVING} for ever. So the move to
     * {@code FAILED} and the server shutdown are in a {@code finally}, the log call is under its
     * own catch, and the thread does nothing else on that path: no telemetry shutdown, no
     * {@link #finiService_()}.
     *
     * <p>A fatal error ({@link QueueHandlerBase#isFatal}) halts the process with status 3, as it
     * does on a handler worker. An {@code OutOfMemoryError} is not local to the thread that
     * reports it, so a handoff to another thread and an orderly exit are the wrong things to
     * depend on, and one process should not report the same condition with two statuses.
     */
    private void initialize() {

        boolean initialized = false;
        boolean ready = false;
        Throwable failure = null;
        try {
            // Before initService_(), whose startup check registers the database it verified: a
            // registration left by an earlier server in this JVM must not be watched (#331).
            SchemaWatch.clear();
            initialized = initService_();
            ready = initialized && becomeReady();
        } catch (Throwable throwable) {
            failure = throwable;
        }

        if (ready) {
            // Outside the try above: the service is READY and serving, so a throw from this log
            // call must not reach the failure path, which would report a failed initialization
            // and an exit that failInitialization() then declines to make (PR #333 review).
            try {
                LOGGER.info(
                        "service ready after {} s of initialization",
                        String.format("%.1f", DpMetrics.nanosToSeconds(initElapsedNanos)));
            } catch (Throwable throwable) {
                if (QueueHandlerBase.isFatal(throwable)) {
                    haltProcess(EXIT_STATUS_FATAL_ERROR);
                }
            }
            // Also outside that try, and under its own catch: a watch that fails to start is
            // logged and the server serves unwatched, which is the behavior before #331.
            try {
                beforeSchemaWatchStart();
                startWatch();
            } catch (Throwable throwable) {
                if (QueueHandlerBase.isFatal(throwable)) {
                    haltProcess(EXIT_STATUS_FATAL_ERROR);
                }
                try {
                    LOGGER.error(
                            "the schema watch could not be started; the service serves without "
                                    + "it: {}", throwable, throwable);
                } catch (Throwable reportingFailure) {
                    // nothing more can be reported
                }
            }
            return;
        }

        if (initialized && failure == null) {
            // Initialized, but the server is stopping: the gate stays closed, and what was just
            // built is this thread's to take down, since stopServer() left it alone.
            try {
                LOGGER.info("service initialized while the server was stopping; shutting it down");
                finiService_();
            } catch (Throwable throwable) {
                if (QueueHandlerBase.isFatal(throwable)) {
                    haltProcess(EXIT_STATUS_FATAL_ERROR);
                }
            }
            return;
        }

        final boolean fatal = failure != null && QueueHandlerBase.isFatal(failure);
        try {
            if (fatal) {
                System.err.println("fatal error during service initialization; halting");
            }
            LOGGER.error(
                    "service initialization failed{}; the process will exit. See the preceding "
                            + "log entries for the cause.",
                    failure == null ? "" : ": " + failure, failure);
        } catch (Throwable reportingFailure) {
            // nothing more can be reported; what follows is what matters
        } finally {
            if (fatal) {
                haltProcess(EXIT_STATUS_FATAL_ERROR);
            } else {
                failInitialization();
            }
        }
    }

    /**
     * Opens the service, if the server is still initializing.
     *
     * <p>The move to {@code READY} is the last thing this does, and it logs nothing: anything
     * thrown from here means the server is not {@code READY}, which is what lets the caller
     * treat a throw as a failed initialization.
     *
     * @return false if the server is stopping, in which case nothing was opened
     */
    private boolean becomeReady() {
        synchronized (lifecycleLock) {
            if (lifecycle != Lifecycle.INITIALIZING) {
                return false;
            }
            // In this order: a call must not be let in before the gate's own state says so, and
            // health must not say SERVING while calls are still refused.
            gate.open();
            healthService.setStatus(
                    GrpcHealthService.SERVICE_NAME_ALL_SERVICES, ServingStatus.SERVING);
            healthService.setStatus(healthServiceName, ServingStatus.SERVING);
            initElapsedNanos = System.nanoTime() - startNanos;
            lifecycle = Lifecycle.READY;
        }
        return true;
    }

    /**
     * Starts the schema watch and publishes it, under the lifecycle lock and only while
     * {@code READY}, so that a {@link #stopServer()} that ran first leaves no watch behind it
     * reading through a client that is being finalized.
     */
    private void startWatch() {
        synchronized (lifecycleLock) {
            if (lifecycle != Lifecycle.READY) {
                return;
            }
            final SchemaWatch watch = startSchemaWatch(this::leaveService);
            schemaWatch = watch;
            if (watch != null) {
                LOGGER.info(
                        "watching the schema version marker every {} ms",
                        SchemaWatch.SCHEMA_WATCH_INTERVAL_MILLIS);
            }
        }
    }

    /**
     * Called on the init thread after the server became ready and before the schema watch is
     * started. A no-op; the test overrides it to run a stop in exactly that gap.
     */
    protected void beforeSchemaWatchStart() {
    }

    /**
     * Starts the schema watch on the database the startup check registered, or returns null if
     * none was (a service with no Mongo client). Overridable for the test only, which supplies a
     * watch reading a fake marker; production code must not override it.
     *
     * @param onLeave the call to make, on the watch thread, when the watch decides to leave
     */
    protected SchemaWatch startSchemaWatch(Consumer<String> onLeave) {
        final MongoDatabase database = SchemaWatch.verifiedDatabase();
        if (database == null) {
            return null;
        }
        return SchemaWatch.start(
                getServiceName_(), database, SchemaMigrationRunner.SCHEMA_VERSION, onLeave);
    }

    /**
     * Takes the service out of service because the database schema is being migrated or no
     * longer matches this build (issue #331). Called on the schema watch thread, which has
     * already stopped scheduling reads.
     *
     * <p>From {@code READY} only; a server already stopping is on its way down. It moves to
     * {@code SCHEMA_CHANGED}, closes the gate, sets every health name {@code NOT_SERVING} and
     * completes every health {@code Watch}, then cancels every open call with
     * {@code shutdownNow()}, which releases {@link #run()} to drain and exit. Health goes first
     * only so that a probe arriving during the drain reads {@code NOT_SERVING}; there is no pause
     * for a load balancer. {@code shutdownNow()}, not {@code shutdown()}: the latter waits for
     * open calls, and an ingestion stream never ends by itself.
     *
     * <p>The same shape as {@link #failInitialization()}: the reporting is under its own catch and
     * the shutdown, which is what the exit depends on, is in a {@code finally}.
     */
    void leaveService(String reason) {
        final Server toShutDown;
        synchronized (lifecycleLock) {
            if (lifecycle != Lifecycle.READY) {
                return;
            }
            lifecycle = Lifecycle.SCHEMA_CHANGED;
            drainComplete = new CountDownLatch(1);
            toShutDown = server;
        }
        try {
            InitializationStatus.setSchemaChanged();
            gate.close();
            final GrpcHealthService health = healthService;
            if (health != null) {
                health.enterTerminalState();
            }
            LOGGER.error(
                    "leaving service: {}. Open calls are cancelled, the handler drains, and the "
                            + "process exits with status {}; restarted, it waits for the "
                            + "migration and serves again only if the schema matches this build.",
                    reason, EXIT_STATUS_SCHEMA_CHANGED);
        } catch (Throwable throwable) {
            if (QueueHandlerBase.isFatal(throwable)) {
                haltProcess(EXIT_STATUS_FATAL_ERROR);
            }
            // A step above may not have run (the gate or health left part-way): say so if the
            // log can. The shutdown below is what matters, so a throw here is dropped.
            try {
                LOGGER.error("leaving service ({}) did not complete every step", reason, throwable);
            } catch (Throwable ignored) {
                // nothing more can be reported
            }
        } finally {
            toShutDown.shutdownNow();
        }
    }

    /**
     * Moves to {@code FAILED} and stops the server, which is what releases {@link #run()}. If the
     * server is already stopping the JVM is on its way down: the state stays {@code STOPPING},
     * and nothing here may call {@code System.exit()}, which blocks for ever when called during
     * shutdown.
     *
     * <p><b>{@code shutdownNow()}, not {@code shutdown()}.</b> {@code shutdown()} waits for open
     * calls, and a health {@code Watch} stays open until its client cancels: with one connected,
     * the server never terminated and {@link #run()} never reached its exit (measured, PR #333
     * review). A client watching for the service to become ready is the one most likely to be
     * connected here. Nothing is lost by cancelling: the gate never opened, so the only calls
     * that can be in flight are health calls.
     */
    private void failInitialization() {
        final Server toShutDown;
        synchronized (lifecycleLock) {
            if (lifecycle != Lifecycle.INITIALIZING) {
                return;
            }
            lifecycle = Lifecycle.FAILED;
            toShutDown = server;
        }
        toShutDown.shutdownNow();
    }

    /**
     * Stops the server. Called by the shutdown hook, and directly by tests.
     *
     * <p>Safe in every state, including while the service is still initializing: then the handler
     * is half built and belongs to the init thread, so {@link #finiService_()} is not called here.
     * The JVM halts when the hooks finish, whatever the init thread is doing, and a migration it
     * was running is left to the lease.
     *
     * <p>The schema watch is stopped first, before the client it reads through is finalized. In
     * {@code SCHEMA_CHANGED} the state is left alone and {@link #finiService_()} is not called:
     * {@link #run()} is draining, and this waits for that drain before closing telemetry, so that
     * a {@code SIGTERM} arriving mid-drain neither cuts it short (the JVM halts when the hooks
     * return) nor sends its measurements into a closed provider (issue #331).
     *
     * <p><b>Calls still open after the termination wait are cancelled</b> (issue #331). An
     * ingestion stream never ends by itself, and while its producer streams the handler's queue
     * never empties, so the drain that follows could not finish its work before
     * {@code QueueHandlerBase.fini()} interrupted it.
     */
    protected void stopServer() throws InterruptedException {

        final Lifecycle found;
        final SchemaWatch watch;
        final CountDownLatch drain;
        synchronized (lifecycleLock) {
            found = lifecycle;
            if (found == Lifecycle.INITIALIZING || found == Lifecycle.READY) {
                lifecycle = Lifecycle.STOPPING;
            }
            watch = schemaWatch;
            schemaWatch = null;
            drain = drainComplete;
        }

        // First, so that a draining process leaves the load balancer's endpoints while it still
        // has a handler to drain into. This sets every name NOT_SERVING, "liveness" included; a
        // stopping process has no use for a liveness probe. It also completes every health Watch,
        // which would otherwise hold the shutdown below for its whole timeout. Ahead of the
        // watch's stop, which can wait up to SCHEMA_WATCH_STOP_WAIT_MILLIS for a read in
        // progress: health would read SERVING for that long after the signal.
        final GrpcHealthService health = healthService;
        if (health != null) {
            health.enterTerminalState();
        }

        // After releasing the lock: stop() waits for a read in progress, and a leave result from
        // that read takes the lock in leaveService(), where it finds STOPPING and does nothing.
        if (watch != null) {
            watch.stop();
        }

        final Server toStop = server;
        if (toStop != null) {
            final boolean terminated = toStop.shutdown()
                    .awaitTermination(terminationTimeoutMillis(), TimeUnit.MILLISECONDS);
            if (!terminated) {
                LOGGER.warn(
                        "calls still open {} ms after the server began stopping; cancelling them "
                                + "so that the handler can drain",
                        terminationTimeoutMillis());
                toStop.shutdownNow();
                if (!toStop.awaitTermination(TIMEOUT_CANCEL_SECS, TimeUnit.SECONDS)) {
                    LOGGER.warn(
                            "the server had not terminated {} s after its calls were cancelled",
                            TIMEOUT_CANCEL_SECS);
                }
            }
        }

        // Drain the handler before shutting telemetry down. The gRPC server terminating is NOT
        // when in-flight work finishes: finiService_() is where QueueHandlerBase.fini() runs
        // executorService.awaitTermination(), and the jobs still draining there record
        // dp.handler.*, dp.query.* and dp.ingest.* as they complete. Shutting the SDK down first
        // sent every one of those measurements -- and the workers.max gauge close -- into a closed
        // provider, losing exactly the tail of work an operator investigating a shutdown wants.
        // This is also the only place the handler is stopped on a shutdown: it has no hook of its
        // own (#293), so it stops after the server has drained, not beside it.
        if (found == Lifecycle.READY) {
            finiService_();
        } else if (found == Lifecycle.SCHEMA_CHANGED && drain != null) {
            if (!drain.await(TIMEOUT_TERMINATION_SECS, TimeUnit.SECONDS)) {
                LOGGER.warn(
                        "the drain after leaving service had not finished {} s into the stop",
                        TIMEOUT_TERMINATION_SECS);
            }
        }

        closeGauges();
        DpTelemetry.shutdown();
    }

    /**
     * How long a stop waits for open calls before cancelling them. Overridable for the test only,
     * so that the cancellation can be observed without a 30 s wait.
     */
    protected long terminationTimeoutMillis() {
        return TimeUnit.SECONDS.toMillis(TIMEOUT_TERMINATION_SECS);
    }

    /**
     * Await termination on the main thread since the grpc library uses daemon threads.
     *
     * <p>Returns when the server has terminated: after {@link #stopServer()}, or after a failed
     * initialization shut it down. {@code finiService_()} is called by {@code stopServer()}, so
     * that the handler drain happens before telemetry shuts down; it is called here only for a
     * server that terminated while {@code READY} without {@code stopServer()} having run. Not in
     * {@code SCHEMA_CHANGED}, where {@link #run()} drains.
     */
    protected void blockUntilShutdown() throws InterruptedException {
        final Server toAwait = server;
        if (toAwait != null) {
            toAwait.awaitTermination();
        }
        final boolean wasReady;
        synchronized (lifecycleLock) {
            wasReady = lifecycle == Lifecycle.READY;
            if (wasReady) {
                lifecycle = Lifecycle.STOPPING;
            }
        }
        if (wasReady) {
            finiService_();
        }
    }

    /**
     * Ends the process. Overridable so a test can observe the call without ending the test JVM;
     * production code must not override it.
     */
    protected void exitProcess(int status) {
        System.exit(status);
    }

    /**
     * Ends the process after a fatal error on the init thread. {@code halt}, not
     * {@code System.exit}, for the reason {@code QueueHandlerBase.exitOnFatalError()} gives: the
     * JVM cannot be assumed to be working, and {@code -XX:+ExitOnOutOfMemoryError} skips the
     * hooks as well. Overridable for the test only.
     */
    protected void haltProcess(int status) {
        Runtime.getRuntime().halt(status);
    }

    protected Lifecycle getLifecycle() {
        synchronized (lifecycleLock) {
            return lifecycle;
        }
    }

    /** The thread running initialization, or null before {@link #start()}; for the test. */
    Thread getInitThread() {
        return initThread;
    }

    /** The health service, or null before {@link #start()}; for the test. */
    GrpcHealthService getHealthService() {
        return healthService;
    }

    /** The running schema watch, or null; for the test. */
    SchemaWatch getSchemaWatch() {
        return schemaWatch;
    }

    /**
     * True once the gRPC server has terminated: every transport is closed, so no call is open.
     * False before {@link #start()}; for the test.
     */
    boolean isServerTerminated() {
        final Server current = server;
        return current != null && current.isTerminated();
    }

    /** True once the gate is open. */
    protected boolean isGateOpen() {
        return gate.isOpen();
    }

    /** The port the server is listening on, which differs from the configured one when that is 0. */
    protected int getBoundPort() {
        return server.getPort();
    }

    // The gauges are registered after DpTelemetry.init() and before the server is built, and
    // closed before DpTelemetry.shutdown().
    private void registerGauges() {
        final String serviceName = getServiceName_();
        synchronized (gauges) {
            gauges.add(DpMetrics.registerServiceReady(
                    serviceName, () -> getLifecycle() == Lifecycle.READY));
            gauges.add(DpMetrics.registerServiceInitElapsed(serviceName, this::initElapsedSeconds));
            gauges.add(DpMetrics.registerSchemaMigrationActive(
                    serviceName,
                    () -> InitializationStatus.current().phase()
                            == InitializationStatus.Phase.MIGRATING));
            gauges.add(DpMetrics.registerSchemaMigrationTakeoverEnabled(
                    serviceName, () -> InitializationStatus.current().takeoverEnabled()));
            gauges.add(DpMetrics.registerSchemaWatchReadAge(serviceName, () -> {
                final SchemaWatch watch = schemaWatch;
                return watch == null ? null : watch.readAgeSeconds();
            }));
        }
    }

    private double initElapsedSeconds() {
        final long finalNanos = initElapsedNanos;
        return DpMetrics.nanosToSeconds(finalNanos >= 0 ? finalNanos : System.nanoTime() - startNanos);
    }

    private void closeGauges() {
        synchronized (gauges) {
            for (AutoCloseable gauge : gauges) {
                try {
                    gauge.close();
                } catch (Exception ex) {
                    LOGGER.warn("error closing an initialization gauge: {}", ex.getMessage(), ex);
                }
            }
            gauges.clear();
        }
    }

}
