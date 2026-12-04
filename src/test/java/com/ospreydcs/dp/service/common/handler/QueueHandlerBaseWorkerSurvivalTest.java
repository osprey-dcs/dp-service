package com.ospreydcs.dp.service.common.handler;

import com.ospreydcs.dp.service.common.telemetry.DpMetrics;
import com.ospreydcs.dp.service.common.grpc.FakeServerCallStreamObserver;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * A job that throws must not cost the handler a worker (issue #314).
 *
 * <p>The workers are long-running {@code Runnable}s submitted once to a fixed pool. When one ends,
 * the pool does start a replacement <em>thread</em>, but that thread waits on the pool's own
 * (empty) task queue rather than on the handler's {@code requestQueue}, so it never runs a job. A
 * handler that loses every worker this way keeps accepting requests and executes none of them.
 */
@RunWith(JUnit4.class)
public class QueueHandlerBaseWorkerSurvivalTest {

    private static final int NUM_WORKERS = 1;

    private TestHandler handler;

    private static class TestHandler extends QueueHandlerBase {
        @Override protected boolean init_() { return true; }
        @Override protected boolean fini_() { return true; }
        @Override protected int getNumWorkers_() { return NUM_WORKERS; }
        @Override protected String getServiceName_() { return DpMetrics.SERVICE_QUERY; }

        final List<Throwable> fatalErrors = new CopyOnWriteArrayList<>();

        void submit(HandlerJob job) {
            enqueueJob(job, 1);
        }

        /** Records the call instead of halting, so the test JVM survives to assert on it. */
        @Override
        protected void exitOnFatalError(Throwable error) {
            fatalErrors.add(error);
        }
    }

    private static class ThrowingJob extends HandlerJob {

        @Override
        protected io.grpc.stub.StreamObserver<?> responseObserver() {
            return null; // a test job with no caller
        }
        private final Throwable toThrow;
        final CountDownLatch started = new CountDownLatch(1);

        ThrowingJob(Throwable toThrow) {
            this.toThrow = toThrow;
        }

        @Override
        public void execute() {
            started.countDown();
            if (toThrow instanceof Error error) {
                throw error;
            }
            throw (RuntimeException) toThrow;
        }
    }

    private static class MarkerJob extends HandlerJob {

        @Override
        protected io.grpc.stub.StreamObserver<?> responseObserver() {
            return null; // a test job with no caller
        }
        final CountDownLatch started = new CountDownLatch(1);

        @Override
        public void execute() {
            started.countDown();
        }
    }

    @Before
    public void setUp() {
        handler = new TestHandler();
        assertTrue(handler.init());
    }

    @After
    public void tearDown() {
        handler.fini();
    }

    /** With one worker, the next job runs only if that worker survived the throw. */
    private void assertNextJobRunsAfter(Throwable thrown) throws InterruptedException {
        final ThrowingJob throwing = new ThrowingJob(thrown);
        handler.submit(throwing);
        assertTrue("throwing job did not start", throwing.started.await(10, TimeUnit.SECONDS));

        final MarkerJob next = new MarkerJob();
        handler.submit(next);
        assertTrue("the handler's only worker died with " + thrown.getClass().getSimpleName()
                        + ": the next job was queued but never executed",
                next.started.await(5, TimeUnit.SECONDS));
    }

    @Test
    public void testWorkerSurvivesARuntimeException() throws InterruptedException {
        assertNextJobRunsAfter(new IllegalStateException("simulated job failure"));
    }

    /**
     * The #314 mechanism, with a plain {@code Error} standing in for the {@code OutOfMemoryError}
     * of the incident: {@code executeJob} caught only {@code Exception}, so this ended the worker.
     */
    @Test
    public void testWorkerSurvivesAnError() throws InterruptedException {
        assertNextJobRunsAfter(new Error("simulated non-fatal Error"));
        assertTrue("a plain Error must not end the process", handler.fatalErrors.isEmpty());
    }

    /**
     * A stack overflow is local to the job's thread and unwound by the time it is caught, so it is
     * handled like any other escaped throwable rather than as a reason to exit.
     */
    @Test
    public void testStackOverflowDoesNotExitTheProcess() throws InterruptedException {
        assertNextJobRunsAfter(new StackOverflowError("simulated"));
        assertTrue("StackOverflowError must not end the process", handler.fatalErrors.isEmpty());
    }

    /**
     * The incident itself: an {@code OutOfMemoryError} out of a job ends the process through the
     * exit hook. The marker job that follows is a barrier -- with one worker it starts only after
     * the throwing job has been fully handled, so the hook has been called by then. (It runs at
     * all only because this handler's hook returns; the production hook halts.)
     */
    @Test
    public void testOutOfMemoryErrorExitsTheProcess() throws InterruptedException {
        final OutOfMemoryError oom = new OutOfMemoryError("simulated");
        assertNextJobRunsAfter(oom);
        assertEquals(1, handler.fatalErrors.size());
        assertSame(oom, handler.fatalErrors.get(0));
    }

    /** A throwable whose {@code toString()} itself throws, to fail the worker's reporting step. */
    private static class UnprintableException extends RuntimeException {
        private final RuntimeException fromToString;
        private final Error errorFromToString;

        UnprintableException(RuntimeException fromToString, Error errorFromToString) {
            super("unprintable");
            this.fromToString = fromToString;
            this.errorFromToString = errorFromToString;
        }

        @Override
        public String toString() {
            if (errorFromToString != null) {
                throw errorFromToString;
            }
            throw fromToString;
        }
    }

    /**
     * Reporting the failure must not cost the worker either (PR #318 review): a throw out of the
     * logging in the worker's catch escaped {@code run()} and ended the worker, the #314 failure
     * one step later.
     */
    @Test
    public void testWorkerSurvivesAThrowWhileReportingAFailure() throws InterruptedException {
        assertNextJobRunsAfter(
                new UnprintableException(new IllegalStateException("toString failed"), null));
        assertTrue("a non-fatal reporting failure must not end the process", handler.fatalErrors.isEmpty());
    }

    /**
     * An {@code OutOfMemoryError} raised while reporting a non-fatal failure is itself fatal: it
     * must reach the exit hook, not escape the worker without exiting.
     */
    @Test
    public void testOutOfMemoryWhileReportingAFailureExitsTheProcess() throws InterruptedException {
        final OutOfMemoryError oom = new OutOfMemoryError("simulated, while reporting");
        assertNextJobRunsAfter(new UnprintableException(null, oom));
        assertEquals(1, handler.fatalErrors.size());
        assertSame(oom, handler.fatalErrors.get(0));
    }

    /**
     * A throw while reporting a fatal error must not escape either. In production the exit hook
     * halts, so this matters for the test hook only, but the handler should not depend on that.
     */
    @Test
    public void testThrowWhileReportingAFatalErrorStillCallsTheExitHookOnce() throws InterruptedException {
        final OutOfMemoryError oom = new OutOfMemoryError("simulated") {
            @Override
            public String toString() {
                throw new IllegalStateException("toString failed");
            }
        };
        assertNextJobRunsAfter(oom);
        assertEquals(1, handler.fatalErrors.size());
        assertSame(oom, handler.fatalErrors.get(0));
    }

    @Test
    public void testFatalErrorClassification() {
        assertTrue(QueueHandlerBase.isFatal(new OutOfMemoryError()));
        assertTrue(QueueHandlerBase.isFatal(new InternalError()));
        assertFalse(QueueHandlerBase.isFatal(new StackOverflowError()));
        assertFalse(QueueHandlerBase.isFatal(new NoClassDefFoundError()));
        assertFalse(QueueHandlerBase.isFatal(new Error()));
        assertFalse(QueueHandlerBase.isFatal(new IllegalStateException()));
    }

    // ---- issue #320: the caller of a job that throws is answered ----

    /** A job with a caller, which records the order of the worker's two steps. */
    private static class CallerJob extends HandlerJob {
        final FakeServerCallStreamObserver<Object> observer = new FakeServerCallStreamObserver<>();
        final List<String> steps = new CopyOnWriteArrayList<>();
        private final Throwable toThrow;
        Throwable fromRelease = null;

        CallerJob(Throwable toThrow) {
            this.toThrow = toThrow;
        }

        @Override
        protected StreamObserver<?> responseObserver() {
            return new StreamObserver<Object>() {
                @Override public void onNext(Object value) { observer.onNext(value); }
                @Override public void onCompleted() { observer.onCompleted(); }
                @Override public void onError(Throwable t) {
                    steps.add("status");
                    observer.onError(t);
                }
            };
        }

        @Override
        protected void releaseOnFailure() {
            steps.add("release");
            if (fromRelease instanceof Error error) {
                throw error;
            }
            if (fromRelease != null) {
                throw (RuntimeException) fromRelease;
            }
        }

        @Override
        public void execute() {
            if (toThrow instanceof Error error) {
                throw error;
            }
            throw (RuntimeException) toThrow;
        }
    }

    /** With one worker, a marker job starts only once the job before it has been fully handled. */
    private void runAndAwaitHandling(HandlerJob job) throws InterruptedException {
        handler.submit(job);
        final MarkerJob next = new MarkerJob();
        handler.submit(next);
        assertTrue("the worker did not take the next job", next.started.await(10, TimeUnit.SECONDS));
    }

    @Test
    public void testCallerOfAJobThatThrowsIsSentInternalAfterTheRelease() throws InterruptedException {
        final CallerJob job = new CallerJob(new IllegalStateException("simulated job failure"));
        runAndAwaitHandling(job);
        assertEquals(
                "release comes first: a subscription's monitor is silenced before its call is closed",
                List.of("release", "status"), job.steps);
        final Status status = Status.fromThrowable(job.observer.error);
        assertEquals(Status.Code.INTERNAL, status.getCode());
        assertEquals(
                "internal error in CallerJob: java.lang.IllegalStateException: simulated job failure",
                status.getDescription());
    }

    @Test
    public void testCallerIsStillAnsweredWhenTheReleaseThrows() throws InterruptedException {
        final CallerJob job = new CallerJob(new IllegalStateException("simulated job failure"));
        job.fromRelease = new IllegalArgumentException("simulated release failure");
        runAndAwaitHandling(job);
        assertEquals(List.of("release", "status"), job.steps);
        assertEquals(Status.Code.INTERNAL, Status.fromThrowable(job.observer.error).getCode());
    }

    @Test
    public void testWorkerSurvivesAnObserverThatThrowsFromOnError() throws InterruptedException {
        final HandlerJob job = new HandlerJob() {
            @Override
            protected StreamObserver<?> responseObserver() {
                return new StreamObserver<Object>() {
                    @Override public void onNext(Object value) { }
                    @Override public void onCompleted() { }
                    @Override public void onError(Throwable t) {
                        throw new UnsupportedOperationException("simulated onError failure");
                    }
                };
            }

            @Override
            public void execute() {
                throw new IllegalStateException("simulated job failure");
            }
        };
        runAndAwaitHandling(job);
        assertTrue(handler.fatalErrors.isEmpty());
    }

    /** The process is about to halt: answering would allocate on an exhausted heap and delay it. */
    @Test
    public void testCallerOfAJobThatThrowsAFatalErrorIsNotAnswered() throws InterruptedException {
        final CallerJob job = new CallerJob(new OutOfMemoryError("simulated"));
        runAndAwaitHandling(job);
        assertEquals(1, handler.fatalErrors.size());
        assertTrue("a fatal error must go straight to the exit: " + job.steps, job.steps.isEmpty());
    }

    /**
     * A job discarded on an interrupted enqueue never runs, so nothing but the enqueue path can
     * release what was registered for it or tell its caller. The interrupt comes only during
     * shutdown, hence {@code UNAVAILABLE}.
     */
    @Test
    public void testDiscardedJobIsReleasedAndItsCallerSentUnavailable() throws InterruptedException {
        discardAndAssertUnavailable(new CallerJob(new IllegalStateException("never runs")));
        assertTrue(handler.fatalErrors.isEmpty());
    }

    /**
     * The discard path guards its steps against {@code Throwable}, as the worker does (PR #341
     * review). It caught {@code RuntimeException} only, so an {@code Error} from the release hook
     * skipped the status.
     */
    @Test
    public void testDiscardedJobWhoseReleaseThrowsAnErrorIsStillSentUnavailable() throws InterruptedException {
        final CallerJob discarded = new CallerJob(new IllegalStateException("never runs"));
        discarded.fromRelease = new AssertionError("simulated failure releasing");
        discardAndAssertUnavailable(discarded);
        assertTrue(handler.fatalErrors.isEmpty());
    }

    /** A fatal error from a discard step ends the process, as on a worker. */
    @Test
    public void testFatalErrorWhileDiscardingGoesToTheExitHook() throws InterruptedException {
        final CallerJob discarded = new CallerJob(new IllegalStateException("never runs"));
        discarded.fromRelease = new OutOfMemoryError("simulated");
        discardAndAssertUnavailable(discarded);
        assertEquals(1, handler.fatalErrors.size());
    }

    private void discardAndAssertUnavailable(CallerJob discarded) throws InterruptedException {
        // occupy the only worker, then fill the queue's single slot, so a third enqueue blocks
        final CountDownLatch release = new CountDownLatch(1);
        final CountDownLatch running = new CountDownLatch(1);
        final HandlerJob blocker = new HandlerJob() {
            @Override
            protected StreamObserver<?> responseObserver() {
                return null; // a test job with no caller
            }

            @Override
            public void execute() {
                running.countDown();
                try {
                    release.await(30, TimeUnit.SECONDS);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        handler.submit(blocker);
        assertTrue(running.await(10, TimeUnit.SECONDS));
        handler.submit(new MarkerJob());

        final boolean[] interruptRestored = new boolean[1];
        final Thread enqueuer = new Thread(() -> {
            handler.submit(discarded);
            interruptRestored[0] = Thread.currentThread().isInterrupted();
        }, "test-enqueuer");
        enqueuer.start();
        Thread.sleep(200);
        enqueuer.interrupt();
        enqueuer.join(10_000);
        release.countDown();

        assertFalse("the enqueue did not return", enqueuer.isAlive());
        assertTrue("the interrupt flag must be restored for the caller", interruptRestored[0]);
        assertEquals(List.of("release", "status"), discarded.steps);
        final Status status = Status.fromThrowable(discarded.observer.error);
        assertEquals(Status.Code.UNAVAILABLE, status.getCode());
        assertEquals(JobFailureResponder.DISCARDED_DESCRIPTION, status.getDescription());
    }
}
