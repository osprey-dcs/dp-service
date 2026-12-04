package com.ospreydcs.dp.service.common.handler;

import com.ospreydcs.dp.grpc.v1.query.DpQueryServiceGrpc;
import com.ospreydcs.dp.grpc.v1.query.QueryDataRequest;
import com.ospreydcs.dp.grpc.v1.query.QueryDataResponse;
import com.ospreydcs.dp.service.common.handler.JobFailureResponder.Outcome;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.InsecureServerCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * What a caller receives when {@link JobFailureResponder} ends its call (issue #320), against a
 * real Netty server and the generated query stubs. Both sides are asserted in each case: the
 * responder's {@link Outcome} and what reached the client.
 *
 * <p>A Netty server on a loopback port, not the in-process transport, because two of the cases
 * are about the metadata size limit a real transport enforces, and because what gRPC does with a
 * second close is a property of the real call.
 *
 * <p>The "job" is a function run on a thread that is not the gRPC thread, as a worker's would be:
 * it puts the call in some state and then hands a throwable to the responder.
 */
@RunWith(JUnit4.class)
public class JobFailureResponderTest {

    private Server server;
    private ManagedChannel channel;
    private final ExecutorService worker = Executors.newSingleThreadExecutor();

    /** What the worker does with the call; set by each test before it calls. */
    private volatile Function<StreamObserver<QueryDataResponse>, Outcome> script;

    /** Whether the streaming method registers a cancel handler, which gRPC allows only there. */
    private volatile boolean registerCancelHandler = false;
    private final AtomicReference<Outcome> outcome = new AtomicReference<>();
    private final CountDownLatch scriptDone = new CountDownLatch(1);

    /** What the bidi request observer was told, for the server-side close case. */
    private final List<String> requestObserverCalls = Collections.synchronizedList(new ArrayList<>());

    private static class ObserverJob extends HandlerJob {
        private final StreamObserver<?> observer;

        ObserverJob(StreamObserver<?> observer) {
            this.observer = observer;
        }

        @Override
        protected StreamObserver<?> responseObserver() {
            return observer;
        }

        @Override
        public void execute() {
        }
    }

    private void runScript(StreamObserver<QueryDataResponse> responseObserver) {
        worker.execute(() -> {
            try {
                outcome.set(script.apply(responseObserver));
            } finally {
                scriptDone.countDown();
            }
        });
    }

    @Before
    public void setUp() throws Exception {
        server = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
                .addService(new DpQueryServiceGrpc.DpQueryServiceImplBase() {
                    @Override
                    public void queryData(
                            QueryDataRequest request, StreamObserver<QueryDataResponse> responseObserver) {
                        runScript(responseObserver);
                    }

                    @Override
                    public void queryDataStream(
                            QueryDataRequest request, StreamObserver<QueryDataResponse> responseObserver) {
                        if (registerCancelHandler) {
                            ((ServerCallStreamObserver<QueryDataResponse>) responseObserver)
                                    .setOnCancelHandler(() -> { });
                        }
                        runScript(responseObserver);
                    }

                    @Override
                    public StreamObserver<QueryDataRequest> queryDataBidiStream(
                            StreamObserver<QueryDataResponse> responseObserver) {
                        return new StreamObserver<>() {
                            @Override
                            public void onNext(QueryDataRequest request) {
                                runScript(responseObserver);
                            }

                            @Override
                            public void onError(Throwable throwable) {
                                requestObserverCalls.add("onError");
                            }

                            @Override
                            public void onCompleted() {
                                requestObserverCalls.add("onCompleted");
                            }
                        };
                    }
                })
                .build()
                .start();
        channel = Grpc.newChannelBuilderForAddress(
                "localhost", server.getPort(), InsecureChannelCredentials.create()).build();
    }

    @After
    public void tearDown() throws Exception {
        channel.shutdownNow();
        server.shutdownNow();
        worker.shutdownNow();
        assertTrue(server.awaitTermination(10, TimeUnit.SECONDS));
    }

    private static Outcome fail(StreamObserver<?> observer, String message) {
        return JobFailureResponder.respond(new ObserverJob(observer), new IllegalStateException(message));
    }

    private Outcome awaitOutcome() throws InterruptedException {
        assertTrue("the scripted job did not finish", scriptDone.await(10, TimeUnit.SECONDS));
        return outcome.get();
    }

    /** Collects a streamed call's messages and its end. */
    private static class Collector implements StreamObserver<QueryDataResponse> {
        final List<QueryDataResponse> messages = Collections.synchronizedList(new ArrayList<>());
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final AtomicBoolean completed = new AtomicBoolean();
        final CountDownLatch done = new CountDownLatch(1);

        @Override
        public void onNext(QueryDataResponse response) {
            messages.add(response);
        }

        @Override
        public void onError(Throwable throwable) {
            error.set(throwable);
            done.countDown();
        }

        @Override
        public void onCompleted() {
            completed.set(true);
            done.countDown();
        }

        void await() throws InterruptedException {
            assertTrue("the call did not end", done.await(10, TimeUnit.SECONDS));
        }

        Status status() {
            return Status.fromThrowable(error.get());
        }
    }

    private StatusRuntimeException callUnaryExpectingStatus() {
        try {
            DpQueryServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(10, TimeUnit.SECONDS)
                    .queryData(QueryDataRequest.getDefaultInstance());
        } catch (StatusRuntimeException ex) {
            return ex;
        }
        throw new AssertionError("the call returned a response; a status error was expected");
    }

    // ---- the response states of the plan's finding 3 ----

    @Test
    public void testUnaryCallWithNothingSentIsEndedWithInternal() throws Exception {
        script = observer -> fail(observer, "lookup blew up");
        final StatusRuntimeException status = callUnaryExpectingStatus();
        assertEquals(Outcome.ANSWERED, awaitOutcome());
        assertEquals(Status.Code.INTERNAL, status.getStatus().getCode());
        assertEquals(
                "internal error in ObserverJob: java.lang.IllegalStateException: lookup blew up",
                status.getStatus().getDescription());
    }

    @Test
    public void testUnaryCallAlreadyAnsweredKeepsItsResponse() throws Exception {
        script = observer -> {
            observer.onNext(QueryDataResponse.getDefaultInstance());
            observer.onCompleted();
            return fail(observer, "threw after answering");
        };
        final QueryDataResponse response = DpQueryServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(10, TimeUnit.SECONDS)
                .queryData(QueryDataRequest.getDefaultInstance());
        assertNotNull(response);
        assertEquals(Outcome.ALREADY_CLOSED, awaitOutcome());
    }

    @Test
    public void testUnaryCallWithResponseSentButNotCompletedIsEndedWithInternal() throws Exception {
        script = observer -> {
            observer.onNext(QueryDataResponse.getDefaultInstance());
            return fail(observer, "threw before completing");
        };
        final StatusRuntimeException status = callUnaryExpectingStatus();
        assertEquals(Outcome.ANSWERED, awaitOutcome());
        assertEquals(Status.Code.INTERNAL, status.getStatus().getCode());
    }

    @Test
    public void testStreamWithOneMessageSentGetsTheMessageThenInternal() throws Exception {
        script = observer -> {
            observer.onNext(QueryDataResponse.getDefaultInstance());
            return fail(observer, "threw mid-stream");
        };
        final Collector collector = new Collector();
        DpQueryServiceGrpc.newStub(channel).queryDataStream(QueryDataRequest.getDefaultInstance(), collector);
        collector.await();
        assertEquals(Outcome.ANSWERED, awaitOutcome());
        assertEquals(1, collector.messages.size());
        assertEquals(Status.Code.INTERNAL, collector.status().getCode());
    }

    @Test
    public void testCompletedStreamStaysComplete() throws Exception {
        script = observer -> {
            observer.onNext(QueryDataResponse.getDefaultInstance());
            observer.onCompleted();
            return fail(observer, "threw after completing");
        };
        final Collector collector = new Collector();
        DpQueryServiceGrpc.newStub(channel).queryDataStream(QueryDataRequest.getDefaultInstance(), collector);
        collector.await();
        assertEquals(Outcome.ALREADY_CLOSED, awaitOutcome());
        assertTrue("the stream must end normally", collector.completed.get());
        assertEquals(1, collector.messages.size());
    }

    /**
     * {@code onError()} on a cancelled call returns normally, with or without a cancel handler,
     * where {@code onNext()} would throw on the call without one (#326). So the responder needs
     * no cancellation check.
     */
    private void assertCancelledStreamIsNotAProblem(boolean withCancelHandler) throws Exception {
        final CountDownLatch clientCancelled = new CountDownLatch(1);
        registerCancelHandler = withCancelHandler;
        script = observer -> {
            final ServerCallStreamObserver<QueryDataResponse> call =
                    (ServerCallStreamObserver<QueryDataResponse>) observer;
            try {
                assertTrue(clientCancelled.await(10, TimeUnit.SECONDS));
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!call.isCancelled() && System.nanoTime() < deadline) {
                    Thread.sleep(5);
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            assertTrue("the server never saw the cancellation", call.isCancelled());
            return fail(observer, "threw after the client had gone");
        };
        final Collector collector = new Collector();
        final io.grpc.Context.CancellableContext context = io.grpc.Context.current().withCancellation();
        context.run(() -> DpQueryServiceGrpc.newStub(channel)
                .queryDataStream(QueryDataRequest.getDefaultInstance(), collector));
        // give the call a moment to reach the server before cancelling it
        Thread.sleep(200);
        context.cancel(null);
        clientCancelled.countDown();
        assertEquals(Outcome.ANSWERED, awaitOutcome());
        collector.await();
        assertEquals(Status.Code.CANCELLED, collector.status().getCode());
        assertTrue(collector.messages.isEmpty());
    }

    @Test
    public void testCancelledStreamWithoutACancelHandler() throws Exception {
        assertCancelledStreamIsNotAProblem(false);
    }

    @Test
    public void testCancelledStreamWithACancelHandler() throws Exception {
        assertCancelledStreamIsNotAProblem(true);
    }

    // ---- the job has no caller, or was discarded ----

    @Test
    public void testJobWithNoCallerIsNotAnswered() {
        assertEquals(Outcome.NO_CALLER, fail(null, "nobody to tell"));
        assertEquals(Outcome.NO_CALLER, JobFailureResponder.respondDiscarded(new ObserverJob(null)));
    }

    @Test
    public void testDiscardedJobIsEndedWithUnavailable() throws Exception {
        script = observer -> JobFailureResponder.respondDiscarded(new ObserverJob(observer));
        final StatusRuntimeException status = callUnaryExpectingStatus();
        assertEquals(Outcome.ANSWERED, awaitOutcome());
        assertEquals(Status.Code.UNAVAILABLE, status.getStatus().getCode());
        assertEquals(JobFailureResponder.DISCARDED_DESCRIPTION, status.getStatus().getDescription());
    }

    // ---- the description ----

    @Test
    public void testThrowableWhoseToStringThrowsGetsTheFallbackDescription() throws Exception {
        final RuntimeException unprintable = new RuntimeException("unprintable") {
            @Override
            public String toString() {
                throw new IllegalArgumentException("toString failed");
            }
        };
        script = observer -> JobFailureResponder.respond(new ObserverJob(observer), unprintable);
        final StatusRuntimeException status = callUnaryExpectingStatus();
        assertEquals(Outcome.ANSWERED, awaitOutcome());
        assertEquals(Status.Code.INTERNAL, status.getStatus().getCode());
        assertEquals(JobFailureResponder.FALLBACK_DESCRIPTION, status.getStatus().getDescription());
    }

    @Test
    public void testConnectionStringInTheDescriptionIsRedacted() {
        final String description = JobFailureResponder.describe(
                "SomeJob", new IllegalStateException("could not reach mongodb://admin:hunter2@db:27017/dp"));
        assertFalse(description, description.contains("hunter2"));
        assertFalse(description, description.contains("admin"));
        assertTrue(description, description.startsWith("internal error in SomeJob: "));
    }

    private void assertOversizedMessageArrivesCut(String unit) throws Exception {
        final String message = unit.repeat(100_000);
        script = observer -> fail(observer, message);
        final StatusRuntimeException status = callUnaryExpectingStatus();
        assertEquals(Outcome.ANSWERED, awaitOutcome());
        assertEquals(Status.Code.INTERNAL, status.getStatus().getCode());
        final String description = status.getStatus().getDescription();
        assertNotNull(description);
        final int bytes = description.getBytes(StandardCharsets.UTF_8).length;
        assertTrue("description is " + bytes + " bytes",
                bytes <= JobFailureResponder.MAX_DESCRIPTION_UTF8_BYTES
                        && bytes > JobFailureResponder.MAX_DESCRIPTION_UTF8_BYTES - 4);
        assertTrue("the cut must not split a character", description.endsWith(unit));
    }

    @Test
    public void testOversizedAsciiMessageArrivesCut() throws Exception {
        assertOversizedMessageArrivesCut("x");
    }

    /** The euro sign is three bytes of UTF-8 and nine in the percent-encoded trailer. */
    @Test
    public void testOversizedMultibyteMessageArrivesCut() throws Exception {
        assertOversizedMessageArrivesCut("€");
    }

    @Test
    public void testTruncationNeverSplitsACodePoint() {
        assertEquals("ab", JobFailureResponder.truncateUtf8("abc", 2));
        assertEquals("abc", JobFailureResponder.truncateUtf8("abc", 3));
        assertEquals("a", JobFailureResponder.truncateUtf8("a€", 3));
        assertEquals("a€", JobFailureResponder.truncateUtf8("a€", 4));
        // a surrogate pair is four bytes and two chars, and is kept or dropped whole
        final String pair = new String(Character.toChars(0x1F600));
        assertEquals("", JobFailureResponder.truncateUtf8(pair, 3));
        assertEquals(pair, JobFailureResponder.truncateUtf8(pair, 4));
    }

    // ---- why the cut exists, and why the bidi cursor needs its own close ----

    /** What the client sees when the server ends a call with this description, uncut. */
    private Status statusForUncutDescription(String description) throws Exception {
        script = observer -> {
            observer.onError(Status.INTERNAL.withDescription(description).asRuntimeException());
            return Outcome.ANSWERED;
        };
        final StatusRuntimeException status = callUnaryExpectingStatus();
        awaitOutcome();
        return status.getStatus();
    }

    /**
     * The reason for the cut, measured (grpc 1.65.1): a description over the client's metadata
     * limit does not arrive. The client's transport resets the stream and reports
     * "RST_STREAM closed stream. HTTP/2 error code: PROTOCOL_ERROR", so the caller learns nothing
     * of what failed. If this starts passing a long description through, the limit has changed
     * and {@code MAX_DESCRIPTION_UTF8_BYTES} can be reconsidered.
     */
    @Test
    public void testUncutOversizedDescriptionDoesNotReachTheClient() throws Exception {
        final Status status = statusForUncutDescription("x".repeat(100_000));
        assertFalse(String.valueOf(status.getDescription()),
                String.valueOf(status.getDescription()).startsWith("xxx"));
    }

    /**
     * Why the bound is in bytes: 1,024 euro signs are 1,024 characters and 9,216 bytes in the
     * percent-encoded trailer, over the 8 KiB limit, and are lost the same way.
     */
    @Test
    public void testDescriptionCutAtCharactersInsteadOfBytesDoesNotReachTheClient() throws Exception {
        final Status status = statusForUncutDescription("\u20ac".repeat(1024));
        assertFalse(String.valueOf(status.getDescription()),
                String.valueOf(status.getDescription()).startsWith("\u20ac"));
    }

    /**
     * When the server ends a bidi call and the client has not half-closed, the request observer
     * is told nothing (grpc 1.65.1). {@code queryDataBidiStream} closes its Mongo cursor from that
     * observer's callbacks, so a job that fails there must close the cursor itself:
     * {@code QueryDataJob.releaseOnFailure()}.
     */
    @Test
    public void testServerSideCloseOfABidiCallDoesNotReachTheRequestObserver() throws Exception {
        script = observer -> fail(observer, "threw on the first send");
        final Collector collector = new Collector();
        final StreamObserver<QueryDataRequest> requests =
                DpQueryServiceGrpc.newStub(channel).queryDataBidiStream(collector);
        requests.onNext(QueryDataRequest.getDefaultInstance());
        // the client does not half-close
        collector.await();
        assertEquals(Outcome.ANSWERED, awaitOutcome());
        assertEquals(Status.Code.INTERNAL, collector.status().getCode());
        Thread.sleep(500);
        assertTrue("request observer was called: " + requestObserverCalls, requestObserverCalls.isEmpty());
    }
}
