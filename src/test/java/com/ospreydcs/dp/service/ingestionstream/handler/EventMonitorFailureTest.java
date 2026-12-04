package com.ospreydcs.dp.service.ingestionstream.handler;

import com.ospreydcs.dp.grpc.v1.ingestion.SubscribeDataResponse;
import com.ospreydcs.dp.grpc.v1.ingestionstream.SubscribeDataEventRequest;
import com.ospreydcs.dp.grpc.v1.ingestionstream.SubscribeDataEventResponse;
import com.ospreydcs.dp.service.common.grpc.FakeServerCallStreamObserver;
import com.ospreydcs.dp.service.ingest.utility.IngestionServiceClientUtility;
import com.ospreydcs.dp.service.ingestionstream.handler.job.EventMonitorSubscribeDataResponseJob;
import com.ospreydcs.dp.service.ingestionstream.handler.model.EventMonitorSubscribeDataResponseObserver;
import com.ospreydcs.dp.service.ingestionstream.handler.monitor.EventMonitor;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Status;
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
     * once and its stream ended. Two paths now answer, the job's reject and the queued error job,
     * and the second must find the monitor shut down. This does not pin the released latch: the
     * client was answered promptly before that too, by the queued job on another worker, while
     * the first worker waited out the minute. The two tests above pin the latch.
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
        assertNull(observer.error);
    }
}
