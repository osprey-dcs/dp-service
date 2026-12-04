package com.ospreydcs.dp.service.common.handler;

import com.ospreydcs.dp.service.common.telemetry.DpMetrics;
import org.junit.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Covers the two things about a handler's start and stop that the background initialization of
 * issue #293 depends on: {@code fini()} is safe on a handler that has not finished {@code init()},
 * and {@code init()} registers no JVM shutdown hook. And the drain of issue #331: the workers
 * empty the queue before they exit, within the same bound.
 */
public class QueueHandlerBaseLifecycleTest {

    private static final String INIT_DONE = "HANDLER_INIT_DONE";
    private static final String FINI_RAN = "HANDLER_FINI_RAN";

    private static class TestHandler extends QueueHandlerBase {

        final CountDownLatch initEntered = new CountDownLatch(1);
        final CountDownLatch releaseInit = new CountDownLatch(1);
        private final boolean blockInInit;

        TestHandler(boolean blockInInit) {
            this.blockInInit = blockInInit;
        }

        @Override
        protected boolean init_() {
            initEntered.countDown();
            if (blockInInit) {
                try {
                    releaseInit.await(60, TimeUnit.SECONDS);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            return true;
        }

        @Override
        protected boolean fini_() {
            System.out.println(FINI_RAN);
            return true;
        }

        @Override
        protected int getNumWorkers_() {
            return 1;
        }

        @Override
        protected String getServiceName_() {
            return DpMetrics.SERVICE_QUERY;
        }
    }

    /** A job that runs when released, and counts its runs. */
    private static class TestJob extends HandlerJob {

        @Override
        protected io.grpc.stub.StreamObserver<?> responseObserver() {
            return null; // a test job with no caller
        }

        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release;
        final AtomicInteger runs = new AtomicInteger();

        TestJob(CountDownLatch release) {
            this.release = release;
        }

        @Override
        public void execute() {
            started.countDown();
            if (release != null) {
                try {
                    release.await(60, TimeUnit.SECONDS);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            runs.incrementAndGet();
        }
    }

    private static Thread finiInBackground(TestHandler handler) {
        final Thread thread = new Thread(handler::fini, "test-fini");
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    @Test
    public void testJobQueuedWhenFiniIsCalledIsRun() throws Exception {

        // Ingestion acknowledges on enqueue, so a queued job is an acknowledged request. Before
        // #331 an idle worker tested the shutdown flag before polling and the job was abandoned.
        final TestHandler handler = new TestHandler(false);
        assertTrue(handler.init());
        final CountDownLatch release = new CountDownLatch(1);
        final TestJob running = new TestJob(release);
        handler.enqueueJob(running, 1);
        assertTrue(running.started.await(30, TimeUnit.SECONDS));
        final TestJob queued = new TestJob(null);
        handler.enqueueJob(queued, 2);

        final Thread fini = finiInBackground(handler);
        while (!handler.getShutdownRequested()) {
            Thread.sleep(5);
        }
        release.countDown();
        fini.join(TimeUnit.SECONDS.toMillis(30));

        assertFalse(fini.isAlive());
        assertEquals(1, running.runs.get());
        assertEquals("the job queued when fini() was called must run", 1, queued.runs.get());
    }

    @Test
    public void testThreadBlockedInEnqueueWhenFiniIsCalledReturnsAndItsJobIsRun() throws Exception {

        final TestHandler handler = new TestHandler(false);
        assertTrue(handler.init());
        final CountDownLatch release = new CountDownLatch(1);
        final TestJob running = new TestJob(release);
        handler.enqueueJob(running, 1);
        assertTrue(running.started.await(30, TimeUnit.SECONDS));
        final TestJob queued = new TestJob(null);
        handler.enqueueJob(queued, 2);

        // the queue holds one job, so this blocks in put()
        final TestJob blocked = new TestJob(null);
        final AtomicBoolean returned = new AtomicBoolean();
        final Thread producer = new Thread(() -> {
            handler.enqueueJob(blocked, 3);
            returned.set(true);
        }, "test-producer");
        producer.setDaemon(true);
        producer.start();
        Thread.sleep(100);
        assertFalse(returned.get());

        final Thread fini = finiInBackground(handler);
        while (!handler.getShutdownRequested()) {
            Thread.sleep(5);
        }
        release.countDown();
        fini.join(TimeUnit.SECONDS.toMillis(30));
        producer.join(TimeUnit.SECONDS.toMillis(10));

        assertTrue("the blocked enqueue must return", returned.get());
        assertEquals(1, queued.runs.get());
        assertEquals("the blocked thread's job must run", 1, blocked.runs.get());
    }

    @Test
    public void testIdleTeardownIsStillBoundedByThePollTimeout() throws Exception {

        final TestHandler handler = new TestHandler(false);
        assertTrue(handler.init());
        Thread.sleep(50);
        final long startNanos = System.nanoTime();
        assertTrue(handler.fini());
        final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        assertTrue(
                "an idle handler's fini() took " + elapsedMillis + " ms; the poll timeout is "
                        + QueueHandlerBase.POLL_TIMEOUT_MILLIS + " ms (see CLAUDE.md, the CI "
                        + "section: this bounds every integration test's teardown)",
                elapsedMillis < 10 * QueueHandlerBase.POLL_TIMEOUT_MILLIS);
    }

    @Test
    public void testProducerThatKeepsEnqueuingHoldsTheDrainOnlyUntilFinisFirstWait()
            throws Exception {

        // The bound is unchanged: a queue that never empties holds the workers until fini()'s
        // first wait, after which they are interrupted.
        final TestHandler handler = new TestHandler(false);
        assertTrue(handler.init());
        final AtomicBoolean producing = new AtomicBoolean(true);
        final Thread producer = new Thread(() -> {
            int id = 0;
            while (producing.get() && !Thread.currentThread().isInterrupted()) {
                handler.enqueueJob(new HandlerJob() {
                    @Override
                    protected io.grpc.stub.StreamObserver<?> responseObserver() {
                        return null; // a test job with no caller
                    }

                    @Override
                    public void execute() {
                        try {
                            Thread.sleep(20);
                        } catch (InterruptedException ex) {
                            Thread.currentThread().interrupt();
                        }
                    }
                }, id++);
            }
        }, "test-producer");
        producer.setDaemon(true);
        producer.start();
        Thread.sleep(100);

        final long startNanos = System.nanoTime();
        assertTrue(handler.fini());
        final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        producing.set(false);
        producer.interrupt();

        final long firstWaitMillis = TimeUnit.SECONDS.toMillis(QueueHandlerBase.TIMEOUT_SECONDS);
        assertTrue(
                "the producer held the drain for " + elapsedMillis + " ms",
                elapsedMillis >= firstWaitMillis - 500 && elapsedMillis < firstWaitMillis + 5_000);
    }

    @Test
    public void testFiniOnAHandlerStillInsideInitDoesNotThrow() throws Exception {

        // init_() is where a handler with a Mongo client runs the schema migrations, and the
        // worker pool is created only after it returns. Before #293, fini() at this point threw
        // NullPointerException, which on the shutdown hook's thread skipped everything after it.
        final TestHandler handler = new TestHandler(true);
        final Thread initThread = new Thread(handler::init, "test-init");
        initThread.start();
        try {
            assertTrue(handler.initEntered.await(30, TimeUnit.SECONDS));
            assertTrue(handler.fini());
            assertTrue(handler.getShutdownRequested());
        } finally {
            handler.releaseInit.countDown();
            initThread.join(TimeUnit.SECONDS.toMillis(30));
        }
        assertFalse(initThread.isAlive());
    }

    /** Run in a JVM of its own: initializes a handler and exits without calling {@code fini()}. */
    public static class ExitWithoutFini {
        public static void main(String[] args) {
            final TestHandler handler = new TestHandler(false);
            if (!handler.init()) {
                System.exit(2);
            }
            System.out.println(INIT_DONE);
            System.exit(0);
        }
    }

    @Test
    public void testInitRegistersNoShutdownHook() throws Exception {

        // A hook cannot be listed from inside the JVM, so this watches what one would do: in a
        // JVM that exits without calling fini(), a handler with a hook of its own runs fini()
        // on the way out. The server stops the handler now, after it has drained (#293 D11).
        final String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
        final Process process = new ProcessBuilder(
                java, "-cp", System.getProperty("java.class.path"), ExitWithoutFini.class.getName())
                .redirectErrorStream(true)
                .start();
        final String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertTrue("the child JVM did not exit", process.waitFor(60, TimeUnit.SECONDS));

        assertEquals("child JVM output: " + output, 0, process.exitValue());
        assertTrue("child JVM output: " + output, output.contains(INIT_DONE));
        assertFalse(
                "fini() ran at JVM exit, so init() registered a shutdown hook: " + output,
                output.contains(FINI_RAN));
    }
}
