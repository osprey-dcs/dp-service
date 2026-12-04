package com.ospreydcs.dp.service.ingestionstream.handler;

import com.ospreydcs.dp.grpc.v1.common.ExceptionalResult;
import com.ospreydcs.dp.grpc.v1.ingestion.DpIngestionServiceGrpc;
import com.ospreydcs.dp.grpc.v1.ingestion.SubscribeDataRequest;
import com.ospreydcs.dp.grpc.v1.ingestion.SubscribeDataResponse;
import com.ospreydcs.dp.grpc.v1.ingestionstream.SubscribeDataEventRequest;
import com.ospreydcs.dp.grpc.v1.ingestionstream.SubscribeDataEventResponse;
import com.ospreydcs.dp.service.common.grpc.FakeServerCallStreamObserver;
import com.ospreydcs.dp.service.ingest.service.IngestionServiceImpl;
import com.ospreydcs.dp.service.ingest.utility.IngestionServiceClientUtility;
import com.ospreydcs.dp.service.ingestionstream.handler.job.EventMonitorSubscribeDataResponseJob;
import com.ospreydcs.dp.service.ingestionstream.handler.model.EventMonitorSubscribeDataResponseObserver;
import com.ospreydcs.dp.service.ingestionstream.handler.monitor.EventMonitor;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * How a {@code subscribeDataEvent} subscription ends when something fails without being
 * classified (issue #320): the monitor's shutdown that does not complete the call, a throw while
 * handling one message of the internal {@code subscribeData} stream, and an internal stream that
 * ends before its first response.
 *
 * <p>The handler's channel points at a port nothing listens on, so the internal call fails with
 * {@code UNAVAILABLE}, which is what the ingestion service's readiness gate (#293) and, since
 * #320, a failed {@code SubscribeDataJob} send.
 */
@RunWith(JUnit4.class)
public class EventMonitorFailureTest {

    private ManagedChannel deadChannel;
    private IngestionStreamHandler handler;
    private final List<EventMonitor> monitors = new ArrayList<>();

    @Before
    public void setUp() {
        deadChannel = Grpc.newChannelBuilderForAddress("localhost", 1, InsecureChannelCredentials.create())
                .build();
        handler = new IngestionStreamHandler(deadChannel);
        assertTrue(handler.init());
    }

    @After
    public void tearDown() {
        monitors.forEach(EventMonitor::requestShutdown);
        handler.fini();
        deadChannel.shutdownNow();
    }

    private EventMonitor newMonitor(
            FakeServerCallStreamObserver<SubscribeDataEventResponse> observer, RuntimeException fromHandling) {
        final EventMonitor monitor = new EventMonitor(
                SubscribeDataEventRequest.NewSubscription.getDefaultInstance(),
                observer,
                handler,
                new IngestionServiceClientUtility.IngestionServiceGrpcClient(deadChannel)) {
            @Override
            public void handleSubscribeDataResponse(SubscribeDataResponse response) {
                if (fromHandling != null) {
                    throw fromHandling;
                }
                super.handleSubscribeDataResponse(response);
            }
        };
        monitors.add(monitor);
        return monitor;
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(what + " did not happen within 10 s", condition.getAsBoolean());
    }

    // ---- the shutdown that leaves the call for a status ----

    @Test
    public void testShutdownWithoutCompletingLeavesTheCallOpenAndSilencesTheMonitor() {
        final FakeServerCallStreamObserver<SubscribeDataEventResponse> observer = new FakeServerCallStreamObserver<>();
        final EventMonitor monitor = newMonitor(observer, null);

        monitor.shutdownWithoutCompleting();
        assertFalse("the call is left for the status", observer.completed);

        // every send is gated on the flag the shutdown set
        monitor.handleError("an error after the shutdown");
        monitor.handleReject("a reject after the shutdown");
        assertTrue("a send was made after the shutdown", observer.messages.isEmpty());

        // the manager's own shutdown later must not complete a call the status has closed
        monitor.requestShutdown();
        assertFalse(observer.completed);
    }

    @Test
    public void testRequestShutdownStillCompletesTheCallAndWinsOverALaterFailure() {
        final FakeServerCallStreamObserver<SubscribeDataEventResponse> observer = new FakeServerCallStreamObserver<>();
        final EventMonitor monitor = newMonitor(observer, null);

        monitor.requestShutdown();
        assertTrue(observer.completed);
        monitor.shutdownWithoutCompleting();
        assertTrue(observer.completed);
        assertNull(observer.error);
    }

    @Test
    public void testManagerTerminatesWithoutCompletingAndRemovesTheMonitor() {
        final FakeServerCallStreamObserver<SubscribeDataEventResponse> observer = new FakeServerCallStreamObserver<>();
        final EventMonitor monitor = newMonitor(observer, null);
        final EventMonitorManager manager = new EventMonitorManager(handler);
        manager.addEventMonitor(monitor);
        assertEquals(1, manager.monitorCount());

        manager.terminateMonitorWithoutCompleting(monitor);

        assertEquals(0, manager.monitorCount());
        assertFalse(observer.completed);
    }

    /**
     * During the manager's own shutdown the removal is skipped, and the monitor must be shut down
     * all the same: otherwise the status closes the call with the flag unset.
     */
    @Test
    public void testManagerThatIsShuttingDownStillSilencesTheMonitor() {
        final FakeServerCallStreamObserver<SubscribeDataEventResponse> observer = new FakeServerCallStreamObserver<>();
        final EventMonitor monitor = newMonitor(observer, null);
        final EventMonitorManager manager = new EventMonitorManager(handler);
        manager.shutdown();

        manager.terminateMonitorWithoutCompleting(monitor);

        monitor.handleError("an error after the shutdown");
        assertTrue(observer.messages.isEmpty());
        assertFalse(observer.completed);
    }

    // ---- a throw while handling one message ends the subscription ----

    /**
     * Before #320 the message was dropped and the subscription went on, with a gap in the event
     * data that the client could not see.
     */
    @Test
    public void testThrowWhileHandlingAMessageEndsTheSubscriptionWithInternal() throws Exception {
        final FakeServerCallStreamObserver<SubscribeDataEventResponse> observer = new FakeServerCallStreamObserver<>();
        final EventMonitor monitor =
                newMonitor(observer, new IllegalStateException("simulated failure handling a message"));

        handler.addJob(new EventMonitorSubscribeDataResponseJob(monitor, SubscribeDataResponse.getDefaultInstance()));

        await("the status", () -> observer.error != null);
        final Status status = Status.fromThrowable(observer.error);
        assertEquals(Status.Code.INTERNAL, status.getCode());
        assertTrue(status.getDescription(), status.getDescription().startsWith(
                "internal error in EventMonitorSubscribeDataResponseJob: "));
        assertFalse("the call must end with the status, not with OK", observer.completed);

        // the monitor was shut down first, so nothing follows the status
        monitor.handleError("an error after the failure");
        monitor.requestShutdown();
        assertTrue(observer.messages.isEmpty());
        assertFalse(observer.completed);
    }

    // ---- the internal stream ends before its first response (D10) ----

    private void assertAckWaitIsReleasedBy(java.util.function.Consumer<EventMonitorSubscribeDataResponseObserver> end) {
        final EventMonitor monitor = newMonitor(new FakeServerCallStreamObserver<>(), null);
        final EventMonitorSubscribeDataResponseObserver internalObserver =
                new EventMonitorSubscribeDataResponseObserver(monitor, handler);

        end.accept(internalObserver);

        final long startNanos = System.nanoTime();
        assertTrue("the latch must be released, not timed out", internalObserver.awaitAckLatch());
        final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        assertTrue("awaitAckLatch() took " + elapsedMillis + " ms", elapsedMillis < 1_000);
        assertTrue(internalObserver.isError());
        assertFalse(internalObserver.getErrorMessage().isBlank());
    }

    @Test
    public void testStatusOnTheInternalStreamReleasesTheAckWait() {
        assertAckWaitIsReleasedBy(observer -> observer.onError(Status.INTERNAL.asRuntimeException()));
    }

    @Test
    public void testCompletionOfTheInternalStreamReleasesTheAckWait() {
        assertAckWaitIsReleasedBy(EventMonitorSubscribeDataResponseObserver::onCompleted);
    }

    /**
     * End to end: the internal {@code subscribeData} call fails at once, and the client is told
     * once, by the reject of the job that was waiting for the acknowledgment, and its stream
     * ended. The internal observer enqueues no error job while that wait is pending: when it did
     * (until the PR #341 review), the two ran at once on two workers and the client was sent a
     * reject and an error, which this test showed on every run made by itself and on none made
     * with the rest of the class. This does not pin the released latch: without it the client is
     * still answered once and promptly, by the queued job, while the first worker waits out the
     * minute. The two tests above pin the latch.
     */
    @Test
    public void testSubscriptionWhoseInternalCallFailsIsRejectedPromptly() throws Exception {
        final FakeServerCallStreamObserver<SubscribeDataEventResponse> observer = new FakeServerCallStreamObserver<>();

        final long startNanos = System.nanoTime();
        handler.handleSubscribeDataEvent(
                SubscribeDataEventRequest.newBuilder()
                        .setNewSubscription(SubscribeDataEventRequest.NewSubscription.getDefaultInstance())
                        .build(),
                observer);

        await("the end of the client's stream", () -> observer.completed);
        final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        assertTrue("took " + elapsedMillis + " ms", elapsedMillis < 10_000);
        assertEquals("the client is told once", 1, observer.messages.size());
        assertTrue(observer.messages.get(0).hasExceptionalResult());
        assertEquals(
                "the waiting job's reject, not the error of a queued job",
                ExceptionalResult.ExceptionalResultStatus.RESULT_STATUS_REJECT,
                observer.messages.get(0).getExceptionalResult().getExceptionalResultStatus());
        assertNull(observer.error);
    }

    /**
     * The internal call is answered, with a reject: what the ingestion service sends for a PV it
     * does not hold, and the usual way a subscription fails. The same rule as above, on the third
     * callback: the waiting job sends the reject and {@code onNext()} enqueues no job for that
     * first response. It did until the second PR #341 review, and 29 of 30 such subscriptions
     * were sent a reject and then an error. Several subscriptions here, because one alone could
     * pass by luck.
     */
    @Test
    public void testSubscriptionWhoseInternalCallIsRejectedIsToldOnce() throws Exception {
        final String rejectMessage = "PV names not found in archive: [junk]";
        final String serverName = InProcessServerBuilder.generateName();
        final Server ingestionService = InProcessServerBuilder.forName(serverName)
                .addService(new DpIngestionServiceGrpc.DpIngestionServiceImplBase() {
                    @Override
                    public StreamObserver<SubscribeDataRequest> subscribeData(
                            StreamObserver<SubscribeDataResponse> responseObserver) {
                        return new StreamObserver<>() {
                            @Override
                            public void onNext(SubscribeDataRequest request) {
                                // as SubscribeDataJob does: the reject, and the call left open
                                IngestionServiceImpl.sendSubscribeDataResponseReject(rejectMessage, responseObserver);
                            }

                            @Override
                            public void onError(Throwable throwable) {
                            }

                            @Override
                            public void onCompleted() {
                                responseObserver.onCompleted();
                            }
                        };
                    }
                })
                .build()
                .start();
        final ManagedChannel channel = InProcessChannelBuilder.forName(serverName).build();
        final IngestionStreamHandler rejectedHandler = new IngestionStreamHandler(channel);
        assertTrue(rejectedHandler.init());
        try {
            // One at a time, so that a worker is idle to take a second reporter's job at once.
            // Started together, the subscriptions occupy the workers, that job waits in the queue
            // until the reject has shut the monitor down, and the test passes without the fix.
            for (int i = 0; i < 10; i++) {
                final FakeServerCallStreamObserver<SubscribeDataEventResponse> observer =
                        new FakeServerCallStreamObserver<>();
                rejectedHandler.handleSubscribeDataEvent(
                        SubscribeDataEventRequest.newBuilder()
                                .setNewSubscription(SubscribeDataEventRequest.NewSubscription.getDefaultInstance())
                                .build(),
                        observer);
                await("the end of the client's stream", () -> observer.completed);
                // a second reporter's send comes within a few milliseconds of the first
                Thread.sleep(100);
                assertEquals("subscription " + i + ": the client is told once", 1, observer.messages.size());
                final ExceptionalResult result = observer.messages.get(0).getExceptionalResult();
                assertEquals(
                        ExceptionalResult.ExceptionalResultStatus.RESULT_STATUS_REJECT,
                        result.getExceptionalResultStatus());
                assertEquals(rejectMessage, result.getMessage());
                assertNull(observer.error);
            }
        } finally {
            rejectedHandler.fini();
            channel.shutdownNow();
            ingestionService.shutdownNow();
        }
    }
}
