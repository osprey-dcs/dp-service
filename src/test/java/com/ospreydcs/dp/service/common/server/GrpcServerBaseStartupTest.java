package com.ospreydcs.dp.service.common.server;

import com.ospreydcs.dp.grpc.v1.query.DpQueryServiceGrpc;
import com.ospreydcs.dp.grpc.v1.query.QueryDataRequest;
import com.ospreydcs.dp.grpc.v1.query.QueryDataResponse;
import com.ospreydcs.dp.service.common.grpc.GrpcHealthService;
import com.ospreydcs.dp.service.common.grpc.GrpcHealthService.ServingStatus;
import com.ospreydcs.dp.service.common.mongo.migration.SchemaVersionMarker.MarkerState;
import com.ospreydcs.dp.service.common.mongo.migration.SchemaWatch;
import com.ospreydcs.dp.service.common.telemetry.DpMetrics;
import com.ospreydcs.dp.service.common.telemetry.DpTelemetry;
import io.grpc.CallOptions;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.net.ServerSocket;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Drives the real {@link GrpcServerBase#start()} (issue #293): the port is bound before the
 * service is initialized, the gate and the health service say so until it is, a failed
 * initialization ends the process non-zero, and a stop during initialization is safe.
 *
 * <p>The server under test is a subclass whose {@code initService_()} blocks on a latch and then
 * returns, or throws, what the test told it to. No migration is involved; the wait policy is
 * covered in {@code SchemaMigrationLeaseTest}.
 *
 * <p><b>The cases split by how telemetry is set up</b>, because {@code DpTelemetry.init()} does
 * nothing once {@code initForTest()} has run. The cases that read a gauge install an in-memory
 * reader, and {@code start()} then binds no metrics port. The cases that assert the ports are
 * released install nothing, so that {@code start()} binds a real metrics port. Asserting port
 * release after {@code initForTest()} would pass without a metrics port ever having been bound.
 */
public class GrpcServerBaseStartupTest {

    private static final String SERVICE_FULL_NAME = DpQueryServiceGrpc.SERVICE_NAME;

    private InMemoryMetricReader metricReader;
    private OpenTelemetrySdk telemetrySdk;
    private TestServer server;
    private ManagedChannel channel;

    /** Answers the methods the test calls; a call that arrives here passed the gate. */
    private static class TestService extends DpQueryServiceGrpc.DpQueryServiceImplBase {

        final AtomicInteger calls = new AtomicInteger();
        final CountDownLatch streamOpen = new CountDownLatch(1);
        final CountDownLatch streamCancelled = new CountDownLatch(1);

        /** Holds the stream open until the client or the server ends it, as ingestion does. */
        @Override
        public void queryDataStream(
                QueryDataRequest request, StreamObserver<QueryDataResponse> observer) {
            // gRPC runs this on the server's executor, and the server terminating does not wait
            // for it: it says that the call was cancelled, never when. A test that needs the
            // cancellation ordered against the drain reads TestServer.terminatedAtFini.
            ((ServerCallStreamObserver<QueryDataResponse>) observer)
                    .setOnCancelHandler(streamCancelled::countDown);
            observer.onNext(QueryDataResponse.getDefaultInstance());
            streamOpen.countDown();
        }

        @Override
        public void queryData(QueryDataRequest request, StreamObserver<QueryDataResponse> observer) {
            calls.incrementAndGet();
            observer.onNext(QueryDataResponse.getDefaultInstance());
            observer.onCompleted();
        }
    }

    /** An exception that cannot be printed, as an arbitrary failure's {@code toString()} may not be. */
    private static class UnprintableException extends RuntimeException {

        @Override
        public String toString() {
            throw new IllegalStateException("deliberate failure in toString()");
        }

        @Override
        public String getMessage() {
            throw new IllegalStateException("deliberate failure in getMessage()");
        }
    }

    private static class TestServer extends GrpcServerBase {

        final TestService service;
        final int metricsPort;

        final CountDownLatch initEntered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        volatile boolean initResult = true;
        volatile Throwable initFailure = null;

        final AtomicInteger finiCalls = new AtomicInteger();
        final AtomicReference<String> finiThread = new AtomicReference<>();
        final AtomicReference<Integer> exitStatus = new AtomicReference<>();
        final CountDownLatch exited = new CountDownLatch(1);
        final AtomicReference<Integer> haltStatus = new AtomicReference<>();
        final CountDownLatch halted = new CountDownLatch(1);

        // the schema watch: null starts the production one, which finds no database registered
        volatile AtomicReference<MarkerState> marker = null;
        final AtomicInteger watchStarts = new AtomicInteger();
        volatile SchemaWatch startedWatch;
        volatile long terminationTimeoutMillis = 30_000L;
        volatile Runnable beforeWatchStart = null;

        // what happened, in order
        final ConcurrentLinkedQueue<String> events = new ConcurrentLinkedQueue<>();
        // when set, finiService_() blocks on it
        volatile CountDownLatch finiRelease = null;
        final CountDownLatch finiEntered = new CountDownLatch(1);
        // whether the gRPC server had terminated, so that no call was open, when the drain began
        final AtomicReference<Boolean> terminatedAtFini = new AtomicReference<>();

        TestServer(TestService service, int metricsPort) {
            super(service);
            this.service = service;
            this.metricsPort = metricsPort;
        }

        @Override
        protected SchemaWatch startSchemaWatch(Consumer<String> onLeave) {
            watchStarts.incrementAndGet();
            final AtomicReference<MarkerState> source = marker;
            if (source == null) {
                return super.startSchemaWatch(onLeave);
            }
            final SchemaWatch watch = SchemaWatch.startForTest(
                    DpMetrics.SERVICE_QUERY, source::get, 5, 20L, onLeave, haltStatus::set);
            startedWatch = watch;
            return watch;
        }

        @Override
        protected void beforeSchemaWatchStart() {
            final Runnable hook = beforeWatchStart;
            if (hook != null) {
                hook.run();
            }
        }

        @Override
        protected long terminationTimeoutMillis() {
            return terminationTimeoutMillis;
        }

        @Override
        protected boolean initService_() {
            initEntered.countDown();
            try {
                assertTrue("the test never released initService_()", release.await(60, TimeUnit.SECONDS));
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return false;
            }
            final Throwable failure = initFailure;
            if (failure instanceof Error error) {
                throw error;
            }
            if (failure instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            return initResult;
        }

        @Override
        protected void finiService_() {
            finiCalls.incrementAndGet();
            finiThread.set(Thread.currentThread().getName());
            terminatedAtFini.compareAndSet(null, isServerTerminated());
            events.add("fini-start");
            finiEntered.countDown();
            final CountDownLatch release = finiRelease;
            if (release != null) {
                try {
                    assertTrue(release.await(60, TimeUnit.SECONDS));
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }
            events.add("fini-end");
        }

        @Override
        protected int getPort_() {
            return 0; // ephemeral; read back through getBoundPort()
        }

        @Override
        protected String getServiceName_() {
            return DpMetrics.SERVICE_QUERY;
        }

        @Override
        protected int getMetricsPort_() {
            return metricsPort;
        }

        @Override
        protected void exitProcess(int status) {
            events.add("exit:" + status);
            exitStatus.set(status);
            exited.countDown();
        }

        @Override
        protected void haltProcess(int status) {
            haltStatus.set(status);
            halted.countDown();
        }

        void awaitInitThread() throws InterruptedException {
            getInitThread().join(TimeUnit.SECONDS.toMillis(30));
            assertFalse("the init thread did not end", getInitThread().isAlive());
        }
    }

    @Before
    public void setUp() {
        InitializationStatus.resetForTest();
    }

    @After
    public void tearDown() throws Exception {
        if (channel != null) {
            channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
        }
        if (server != null) {
            server.release.countDown();
            server.stopServer();
        }
        DpTelemetry.resetForTest();
        if (telemetrySdk != null) {
            telemetrySdk.close();
        }
        InitializationStatus.resetForTest();
        SchemaWatch.clear();
    }

    private void installMetricReader() {
        metricReader = InMemoryMetricReader.create();
        telemetrySdk = OpenTelemetrySdk.builder()
                .setMeterProvider(SdkMeterProvider.builder().registerMetricReader(metricReader).build())
                .build();
        DpTelemetry.initForTest(telemetrySdk);
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static void assertPortFree(String what, int port) {
        try (ServerSocket socket = new ServerSocket(port)) {
            assertTrue(socket.isBound());
        } catch (IOException ex) {
            fail(what + " port " + port + " is still bound: " + ex.getMessage());
        }
    }

    private TestServer startServer(int metricsPort) throws Exception {
        server = new TestServer(new TestService(), metricsPort);
        server.start();
        assertTrue(server.initEntered.await(30, TimeUnit.SECONDS));
        channel = Grpc.newChannelBuilder(
                "localhost:" + server.getBoundPort(), InsecureChannelCredentials.create()).build();
        return server;
    }

    /** Runs {@code run()}, which blocks until the server stops, on a thread of its own. */
    private Thread runInBackground(TestServer testServer) {
        final Thread thread = new Thread(() -> {
            try {
                testServer.run();
            } catch (IOException | InterruptedException ex) {
                throw new IllegalStateException(ex);
            }
        }, "test-main");
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private ServingStatus health(String serviceName) {
        return ClientCalls.blockingUnaryCall(
                channel, GrpcHealthService.CHECK_METHOD,
                CallOptions.DEFAULT.withDeadlineAfter(30, TimeUnit.SECONDS), serviceName);
    }

    /** Opens a health Watch of the server as a whole and returns once its first status arrived. */
    private BlockingQueue<Object> openWatch() throws InterruptedException {
        final BlockingQueue<Object> received = new LinkedBlockingQueue<>();
        ClientCalls.asyncServerStreamingCall(
                channel.newCall(GrpcHealthService.WATCH_METHOD, CallOptions.DEFAULT),
                GrpcHealthService.SERVICE_NAME_ALL_SERVICES,
                new StreamObserver<ServingStatus>() {
                    @Override
                    public void onNext(ServingStatus status) {
                        received.add(status);
                    }

                    @Override
                    public void onError(Throwable throwable) {
                        received.add(throwable);
                    }

                    @Override
                    public void onCompleted() {
                        received.add("completed");
                    }
                });
        assertNotNull("the Watch never answered", received.poll(30, TimeUnit.SECONDS));
        return received;
    }

    private void callService() {
        DpQueryServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(30, TimeUnit.SECONDS)
                .queryData(QueryDataRequest.getDefaultInstance());
    }

    /** The value of a gauge's single point, or null if it reported none. */
    private Number gaugeValue(String metricName) {
        for (MetricData metric : metricReader.collectAllMetrics()) {
            if (!metric.getName().equals(metricName)) {
                continue;
            }
            if (!metric.getLongGaugeData().getPoints().isEmpty()) {
                final var points = List.copyOf(metric.getLongGaugeData().getPoints());
                assertEquals(1, points.size());
                assertEquals(
                        "the gauge must carry dp.service and nothing else",
                        1, points.get(0).getAttributes().size());
                assertEquals(
                        DpMetrics.SERVICE_QUERY,
                        points.get(0).getAttributes().get(DpMetrics.ATTR_SERVICE));
                return points.get(0).getValue();
            }
            if (!metric.getDoubleGaugeData().getPoints().isEmpty()) {
                final var points = List.copyOf(metric.getDoubleGaugeData().getPoints());
                assertEquals(1, points.size());
                return points.get(0).getValue();
            }
        }
        return null;
    }

    // ------------------------------------------------------------------
    // bind order, gate, health, gauges
    // ------------------------------------------------------------------

    @Test
    public void testPortIsBoundAndTheServiceRefusesCallsUntilInitializationSucceeds() throws Exception {

        installMetricReader();
        startServer(freePort());

        // while initService_() is blocked
        assertEquals(GrpcServerBase.Lifecycle.INITIALIZING, server.getLifecycle());
        assertEquals(ServingStatus.NOT_SERVING, health(""));
        assertEquals(ServingStatus.NOT_SERVING, health(SERVICE_FULL_NAME));
        assertEquals(
                "liveness must pass during initialization, or a gRPC liveness probe kills the "
                        + "process that is migrating",
                ServingStatus.SERVING, health(GrpcServerBase.HEALTH_SERVICE_LIVENESS));

        try {
            callService();
            fail("a service that has not initialized must refuse the call");
        } catch (StatusRuntimeException ex) {
            assertEquals(Status.Code.UNAVAILABLE, ex.getStatus().getCode());
            assertEquals("service is initializing", ex.getStatus().getDescription());
        }

        InitializationStatus.setMigrating(4, 5);
        try {
            callService();
            fail("a service that has not initialized must refuse the call");
        } catch (StatusRuntimeException ex) {
            assertEquals(
                    "service is initializing: applying schema migration version 4 (target 5)",
                    ex.getStatus().getDescription());
        }
        assertEquals(1L, gaugeValue(DpMetrics.METRIC_SCHEMA_MIGRATION_ACTIVE));

        InitializationStatus.setWaiting();
        try {
            callService();
            fail("a service that has not initialized must refuse the call");
        } catch (StatusRuntimeException ex) {
            assertEquals(
                    "service is initializing: waiting for a schema migration running in another "
                            + "process",
                    ex.getStatus().getDescription());
        }
        assertEquals(0L, gaugeValue(DpMetrics.METRIC_SCHEMA_MIGRATION_ACTIVE));
        InitializationStatus.setStarting();

        assertEquals("no call may reach the service", 0, server.service.calls.get());
        assertEquals(0L, gaugeValue(DpMetrics.METRIC_SERVICE_READY));
        final double elapsedEarly = gaugeValue(DpMetrics.METRIC_SERVICE_INIT_ELAPSED).doubleValue();
        Thread.sleep(50);
        assertTrue(
                "init.elapsed must climb while the service is initializing",
                gaugeValue(DpMetrics.METRIC_SERVICE_INIT_ELAPSED).doubleValue() > elapsedEarly);

        // after it returns true
        server.release.countDown();
        server.awaitInitThread();

        assertEquals(GrpcServerBase.Lifecycle.READY, server.getLifecycle());
        assertTrue(server.isGateOpen());
        assertEquals(ServingStatus.SERVING, health(""));
        assertEquals(ServingStatus.SERVING, health(SERVICE_FULL_NAME));
        assertEquals(ServingStatus.SERVING, health(GrpcServerBase.HEALTH_SERVICE_LIVENESS));
        callService();
        assertEquals(1, server.service.calls.get());
        assertEquals(1L, gaugeValue(DpMetrics.METRIC_SERVICE_READY));

        final double elapsedFinal = gaugeValue(DpMetrics.METRIC_SERVICE_INIT_ELAPSED).doubleValue();
        Thread.sleep(50);
        assertEquals(
                "init.elapsed is the final initialization time once the service is ready",
                elapsedFinal, gaugeValue(DpMetrics.METRIC_SERVICE_INIT_ELAPSED).doubleValue(), 0.0);

        // a stop from READY drains the handler, on the stopping thread
        server.stopServer();
        assertEquals(1, server.finiCalls.get());
        assertEquals(Thread.currentThread().getName(), server.finiThread.get());
    }

    @Test
    public void testTakeoverEnabledGaugeReportsNothingUntilTheCheckHasRun() throws Exception {

        installMetricReader();
        startServer(freePort());

        assertNull(
                "not yet known must not read as refused",
                gaugeValue(DpMetrics.METRIC_SCHEMA_MIGRATION_TAKEOVER_ENABLED));

        InitializationStatus.setTakeoverEnabled(true);
        assertEquals(1L, gaugeValue(DpMetrics.METRIC_SCHEMA_MIGRATION_TAKEOVER_ENABLED));

        InitializationStatus.setTakeoverEnabled(false);
        assertEquals(0L, gaugeValue(DpMetrics.METRIC_SCHEMA_MIGRATION_TAKEOVER_ENABLED));

        // a change of phase must not lose it
        InitializationStatus.setWaiting();
        InitializationStatus.setStarting();
        assertEquals(0L, gaugeValue(DpMetrics.METRIC_SCHEMA_MIGRATION_TAKEOVER_ENABLED));
    }

    @Test
    public void testHealthServiceAsBuiltReportsNotServingBeforeAnyServerExists() throws Exception {

        // Were the statuses set after the bind, a readiness probe could pass on a service with
        // no handler. This reads the health service the production method returns, so no bind
        // is raced.
        final GrpcHealthService health = GrpcServerBase.newHealthService(SERVICE_FULL_NAME);

        final String name = InProcessServerBuilder.generateName();
        final Server healthOnly = InProcessServerBuilder.forName(name).directExecutor()
                .addService(health.bindService()).build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        try {
            assertEquals(ServingStatus.NOT_SERVING, health(""));
            assertEquals(ServingStatus.NOT_SERVING, health(SERVICE_FULL_NAME));
            assertEquals(ServingStatus.SERVING, health(GrpcServerBase.HEALTH_SERVICE_LIVENESS));
        } finally {
            healthOnly.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    // ------------------------------------------------------------------
    // a failed initialization exits non-zero
    // ------------------------------------------------------------------

    /** Starts through run() with real telemetry, fails initialization, and returns the ports used. */
    private void assertFailedInitializationExits(boolean result, Throwable failure) throws Exception {
        assertFailedInitializationExits(result, failure, false);
    }

    private void assertFailedInitializationExits(
            boolean result, Throwable failure, boolean withOpenWatch) throws Exception {

        final int metricsPort = freePort();
        server = new TestServer(new TestService(), metricsPort);
        server.initResult = result;
        server.initFailure = failure;

        final Thread main = runInBackground(server);
        assertTrue(server.initEntered.await(30, TimeUnit.SECONDS));
        final int grpcPort = server.getBoundPort();
        assertTrue("start() must have bound a real metrics port", DpTelemetry.isInitialized());
        try (ServerSocket socket = new ServerSocket(metricsPort)) {
            fail("the metrics port should be bound while the server runs");
        } catch (IOException expected) {
            // bound, as it must be for the release below to mean anything
        }

        if (withOpenWatch) {
            channel = Grpc.newChannelBuilder(
                    "localhost:" + grpcPort, InsecureChannelCredentials.create()).build();
            openWatch();
        }

        server.release.countDown();

        assertTrue(
                "a failed initialization must end the process",
                server.exited.await(30, TimeUnit.SECONDS));
        assertEquals(Integer.valueOf(GrpcServerBase.EXIT_STATUS_INIT_FAILED), server.exitStatus.get());
        main.join(TimeUnit.SECONDS.toMillis(30));
        assertFalse(main.isAlive());

        assertEquals(GrpcServerBase.Lifecycle.FAILED, server.getLifecycle());
        assertFalse(server.isGateOpen());
        assertEquals(
                "the init thread must not take the handler down on the failure path",
                0, server.finiCalls.get());
        assertPortFree("gRPC", grpcPort);
        assertPortFree("metrics", metricsPort);

        // System.exit() runs the shutdown hook. It must leave FAILED alone, since run() chose the
        // exit status from it, and has nothing left to do for the service.
        server.stopServer();
        assertEquals(GrpcServerBase.Lifecycle.FAILED, server.getLifecycle());
        assertEquals(0, server.finiCalls.get());
        assertNull(server.haltStatus.get());
    }

    @Test
    public void testFalseReturnFromInitializationExitsNonZero() throws Exception {
        assertFailedInitializationExits(false, null);
    }

    @Test
    public void testExceptionFromInitializationExitsNonZero() throws Exception {
        assertFailedInitializationExits(true, new IllegalStateException("deliberate test failure"));
    }

    @Test
    public void testFailureThatCannotBeLoggedStillExitsNonZero() throws Exception {
        // The failure reaches main() only through the server terminating. If reporting it could
        // prevent that, the process would stay alive, bound and NOT_SERVING for ever.
        assertFailedInitializationExits(true, new UnprintableException());
    }

    @Test
    public void testFailedInitializationExitsWhileAHealthWatchIsOpen() throws Exception {
        // A Watch stays open until its client cancels, and a graceful server shutdown waits for
        // open calls. With one connected the server never terminated, so run() never reached the
        // exit: alive and NOT_SERVING for ever, with the client most likely to be watching a
        // service that is starting (PR #333 review). The client here never cancels.
        assertFailedInitializationExits(false, null, true);
    }

    @Test
    public void testFatalErrorFromInitializationHalts() throws Exception {

        installMetricReader();
        server = new TestServer(new TestService(), freePort());
        server.initFailure = new OutOfMemoryError("deliberate test error");
        server.start();
        server.release.countDown();

        assertTrue(server.halted.await(30, TimeUnit.SECONDS));
        assertEquals(Integer.valueOf(GrpcServerBase.EXIT_STATUS_FATAL_ERROR), server.haltStatus.get());
        server.awaitInitThread();
        assertNull("a fatal error halts; it does not take the exit path", server.exitStatus.get());
        assertFalse(server.isGateOpen());
    }

    // ------------------------------------------------------------------
    // stopping
    // ------------------------------------------------------------------

    @Test
    public void testStopDoesNotWaitForAnOpenHealthWatch() throws Exception {

        installMetricReader();
        startServer(freePort());
        server.release.countDown();
        server.awaitInitThread();
        assertEquals(GrpcServerBase.Lifecycle.READY, server.getLifecycle());

        final BlockingQueue<Object> watch = openWatch();

        // Left open, the Watch held the server's shutdown for the whole 30 s termination
        // timeout, which is also Kubernetes' default grace period: the handler drain that
        // follows would not have run before the SIGKILL (PR #333 review).
        final long startNanos = System.nanoTime();
        server.stopServer();
        final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

        assertTrue(
                "stopServer() took " + elapsedMillis + " ms with a health Watch open",
                elapsedMillis < 10_000);
        assertEquals(1, server.finiCalls.get());
        assertEquals(ServingStatus.NOT_SERVING, watch.poll(10, TimeUnit.SECONDS));
        assertEquals("completed", watch.poll(10, TimeUnit.SECONDS));
    }

    @Test
    public void testStopDuringInitializationLeavesTheHandlerToTheInitThread() throws Exception {

        installMetricReader();
        startServer(freePort());

        server.stopServer();
        assertEquals(GrpcServerBase.Lifecycle.STOPPING, server.getLifecycle());
        assertEquals(
                "a half-built handler belongs to the init thread, not to the thread stopping the "
                        + "server",
                0, server.finiCalls.get());

        // initialization then succeeds: the gate stays closed, and the init thread takes down
        // what it built
        server.release.countDown();
        server.awaitInitThread();

        assertFalse(server.isGateOpen());
        assertEquals(GrpcServerBase.Lifecycle.STOPPING, server.getLifecycle());
        assertEquals(1, server.finiCalls.get());
        assertEquals("dp-init-" + DpMetrics.SERVICE_QUERY, server.finiThread.get());
        assertNull(server.exitStatus.get());
    }

    @Test
    public void testFailureAfterAStopDoesNotCallExit() throws Exception {

        installMetricReader();
        startServer(freePort());
        server.initResult = false;

        server.stopServer();
        server.release.countDown();
        server.awaitInitThread();

        // System.exit() blocks for ever when called during shutdown, which is where a real stop is
        assertNull(server.exitStatus.get());
        assertEquals(GrpcServerBase.Lifecycle.STOPPING, server.getLifecycle());
        assertEquals(0, server.finiCalls.get());
        assertNotNull(server.getInitThread());
    }

    // ------------------------------------------------------------------
    // leaving service when the schema changes (#331)
    // ------------------------------------------------------------------

    private static MarkerState currentMarker() {
        return new MarkerState(
                true, 5, false, null, null, null, 0L, null, 0, false, null, null, null, null);
    }

    private static MarkerState claimedMarker() {
        return new MarkerState(
                true, 5, true, Instant.now(), "newer-build-host", "token", 0L, null, 0, false,
                null, null, 6, null);
    }

    /** Starts through run() with a fake marker, and returns once the server is READY. */
    private Thread startWatchedServer(AtomicReference<MarkerState> marker) throws Exception {
        server = new TestServer(new TestService(), freePort());
        server.marker = marker;
        final Thread main = runInBackground(server);
        assertTrue(server.initEntered.await(30, TimeUnit.SECONDS));
        channel = Grpc.newChannelBuilder(
                "localhost:" + server.getBoundPort(), InsecureChannelCredentials.create()).build();
        server.release.countDown();
        server.awaitInitThread();
        assertEquals(GrpcServerBase.Lifecycle.READY, server.getLifecycle());
        return main;
    }

    /** Opens a server-streaming call that stays open; returns what its client receives. */
    private BlockingQueue<Object> openStream() throws InterruptedException {
        final BlockingQueue<Object> received = new LinkedBlockingQueue<>();
        DpQueryServiceGrpc.newStub(channel).queryDataStream(
                QueryDataRequest.getDefaultInstance(), new StreamObserver<>() {
                    @Override
                    public void onNext(QueryDataResponse response) {
                    }

                    @Override
                    public void onError(Throwable throwable) {
                        received.add(throwable);
                    }

                    @Override
                    public void onCompleted() {
                        received.add("completed");
                    }
                });
        assertTrue(server.service.streamOpen.await(30, TimeUnit.SECONDS));
        return received;
    }

    @Test
    public void testLeaveCancelsOpenCallsDrainsAndExitsWithStatusFour() throws Exception {

        installMetricReader();
        final AtomicReference<MarkerState> marker = new AtomicReference<>(currentMarker());
        final Thread main = startWatchedServer(marker);
        assertNotNull("a READY server with a marker source runs a watch", server.getSchemaWatch());
        assertNotNull(
                "the read-age gauge reports while the watch runs",
                gaugeValue(DpMetrics.METRIC_SCHEMA_WATCH_READ_AGE));

        final BlockingQueue<Object> watch = openWatch();
        final BlockingQueue<Object> stream = openStream();

        final long startNanos = System.nanoTime();
        marker.set(claimedMarker());

        assertTrue("a leave must end the process", server.exited.await(30, TimeUnit.SECONDS));
        assertEquals(
                Integer.valueOf(GrpcServerBase.EXIT_STATUS_SCHEMA_CHANGED), server.exitStatus.get());
        final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        assertTrue(
                "an open stream and a health Watch must not hold the exit: " + elapsedMillis + " ms",
                elapsedMillis < 10_000);
        main.join(TimeUnit.SECONDS.toMillis(30));
        assertFalse(main.isAlive());

        // the open stream was cancelled
        assertTrue(server.service.streamCancelled.await(10, TimeUnit.SECONDS));
        final Object streamEnd = stream.poll(10, TimeUnit.SECONDS);
        assertTrue("the client's stream must end in an error: " + streamEnd,
                streamEnd instanceof StatusRuntimeException);

        // health went NOT_SERVING on all three names, the Watch saw it, and the gate is closed
        final GrpcHealthService health = server.getHealthService();
        assertEquals(ServingStatus.NOT_SERVING, health.getStatus(""));
        assertEquals(ServingStatus.NOT_SERVING, health.getStatus(SERVICE_FULL_NAME));
        assertEquals(
                ServingStatus.NOT_SERVING, health.getStatus(GrpcServerBase.HEALTH_SERVICE_LIVENESS));
        assertEquals(ServingStatus.NOT_SERVING, watch.poll(10, TimeUnit.SECONDS));
        assertFalse(server.isGateOpen());
        assertEquals(
                InitializationStatus.Phase.SCHEMA_CHANGED, InitializationStatus.current().phase());
        try {
            callService();
            fail("a new call must be refused");
        } catch (StatusRuntimeException ex) {
            assertEquals(Status.Code.UNAVAILABLE, ex.getStatus().getCode());
        }

        // drained once, by run(), before the exit
        assertEquals(1, server.finiCalls.get());
        assertEquals("test-main", server.finiThread.get());
        assertEquals(
                "the calls must have ended before the drain", Boolean.TRUE,
                server.terminatedAtFini.get());
        assertEquals(List.of("fini-start", "fini-end", "exit:4"), List.copyOf(server.events));
        assertEquals(GrpcServerBase.Lifecycle.SCHEMA_CHANGED, server.getLifecycle());
        assertTrue(server.startedWatch.isStopped());

        // System.exit() runs the shutdown hook: it must leave SCHEMA_CHANGED and not drain again
        server.stopServer();
        assertEquals(GrpcServerBase.Lifecycle.SCHEMA_CHANGED, server.getLifecycle());
        assertEquals(1, server.finiCalls.get());
        assertNull(server.haltStatus.get());
    }

    @Test
    public void testStopDuringTheDrainWaitsForItBeforeShuttingTelemetryDown() throws Exception {

        // A SIGTERM arriving while run() drains: the JVM halts when the hooks return, so a hook
        // that did not wait would cut the drain short, and one that shut telemetry down first
        // would send the drain's measurements into a closed provider.
        installMetricReader();
        final AtomicReference<MarkerState> marker = new AtomicReference<>(currentMarker());
        startWatchedServer(marker);
        server.finiRelease = new CountDownLatch(1);

        marker.set(claimedMarker());
        assertTrue(server.finiEntered.await(30, TimeUnit.SECONDS));

        final CountDownLatch stopped = new CountDownLatch(1);
        final Thread hook = new Thread(() -> {
            try {
                server.stopServer();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            server.events.add("stop-returned");
            stopped.countDown();
        }, "test-hook");
        hook.setDaemon(true);
        hook.start();

        assertFalse("the stop must wait for the drain", stopped.await(500, TimeUnit.MILLISECONDS));
        assertTrue("telemetry must outlive the drain", DpTelemetry.isInitialized());
        assertEquals(1, server.finiCalls.get());

        server.finiRelease.countDown();
        assertTrue(stopped.await(30, TimeUnit.SECONDS));
        assertTrue(server.exited.await(30, TimeUnit.SECONDS));

        final List<String> events = List.copyOf(server.events);
        assertTrue(events.toString(), events.indexOf("fini-end") < events.indexOf("stop-returned"));
        assertEquals("the stop must not drain a second time", 1, server.finiCalls.get());
        assertFalse(DpTelemetry.isInitialized());
        assertEquals(GrpcServerBase.Lifecycle.SCHEMA_CHANGED, server.getLifecycle());
    }

    @Test
    public void testLeaveAfterTheStopHasBegunDoesNothing() throws Exception {

        installMetricReader();
        startWatchedServer(new AtomicReference<>(currentMarker()));

        server.stopServer();
        assertEquals(GrpcServerBase.Lifecycle.STOPPING, server.getLifecycle());
        assertNull("the stop takes the watch", server.getSchemaWatch());
        assertTrue(server.startedWatch.isStopped());

        server.leaveService("a leave result read just before the stop");
        assertEquals(GrpcServerBase.Lifecycle.STOPPING, server.getLifecycle());
        assertNull(server.exitStatus.get());
        assertEquals(1, server.finiCalls.get());
    }

    @Test
    public void testStopThatWinsTheRaceWithTheWatchStartLeavesNoWatchRunning() throws Exception {

        installMetricReader();
        server = new TestServer(new TestService(), freePort());
        server.marker = new AtomicReference<>(currentMarker());
        // the stop runs after the server became READY and before the watch starts
        server.beforeWatchStart = () -> {
            try {
                server.stopServer();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        };
        server.start();
        server.release.countDown();
        server.awaitInitThread();

        assertEquals(GrpcServerBase.Lifecycle.STOPPING, server.getLifecycle());
        assertEquals("no watch may start after the stop", 0, server.watchStarts.get());
        assertNull(server.getSchemaWatch());
    }

    @Test
    public void testServerWithNoRegisteredDatabaseStartsNoWatch() throws Exception {

        installMetricReader();
        // left by an earlier server in this JVM; start() must not pick it up
        try (com.mongodb.client.MongoClient client =
                     com.mongodb.client.MongoClients.create("mongodb://localhost:1")) {
            SchemaWatch.register(client.getDatabase("left-behind"));
            startServer(freePort());
            server.release.countDown();
            server.awaitInitThread();
        }

        assertEquals(GrpcServerBase.Lifecycle.READY, server.getLifecycle());
        assertEquals("the production start was asked", 1, server.watchStarts.get());
        assertNull(server.getSchemaWatch());
        assertNull(
                "the gauge reports nothing with no watch",
                gaugeValue(DpMetrics.METRIC_SCHEMA_WATCH_READ_AGE));
    }

    @Test
    public void testStopCancelsACallStillOpenAfterTheTerminationWaitBeforeDraining()
            throws Exception {

        // An ingestion stream never ends by itself; while its producer streams the handler's
        // queue never empties, and the drain could not finish its work.
        installMetricReader();
        startServer(freePort());
        server.terminationTimeoutMillis = 300L;
        server.release.countDown();
        server.awaitInitThread();
        final BlockingQueue<Object> stream = openStream();

        final long startNanos = System.nanoTime();
        server.stopServer();
        final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

        assertTrue(server.service.streamCancelled.await(10, TimeUnit.SECONDS));
        assertTrue("waited " + elapsedMillis + " ms", elapsedMillis >= 300L);
        assertTrue(stream.poll(10, TimeUnit.SECONDS) instanceof StatusRuntimeException);
        // The stream never ends by itself, so a server that had terminated when the drain began
        // had cancelled it. Not the order of the service's cancel callback against the drain:
        // that callback runs on the server's executor and can be delivered after termination.
        assertEquals(
                "the call must be cancelled before the drain", Boolean.TRUE,
                server.terminatedAtFini.get());
    }
}
