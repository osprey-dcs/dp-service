package com.ospreydcs.dp.service.common.mongo.migration;

import com.mongodb.ReadPreference;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.ospreydcs.dp.service.common.exception.DpException;
import com.ospreydcs.dp.service.common.mongo.migration.SchemaVersionMarker.MarkerState;
import org.junit.After;
import org.junit.Test;

import java.time.Instant;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Covers the schema watch (issue #331): what each marker state means to a serving process, and the
 * watcher's threading: an immediate first read, no read after a leave, no interrupt of the thread
 * running the leave, survival of a throw, a failed read that changes nothing, and the read age.
 *
 * <p>No database is read. The watcher takes a fake source, and the view the production watch
 * reads through is asserted separately.
 */
public class SchemaWatchTest {

    private static final int TARGET = 5;

    private SchemaWatch watch;

    @After
    public void tearDown() {
        if (watch != null) {
            watch.stop();
        }
    }

    private static MarkerState marker(int version, boolean migrating, boolean failed,
                                      Integer claimTarget, Integer applying) {
        return new MarkerState(
                true, version, migrating, migrating ? Instant.now() : null,
                migrating ? "other-host" : null, migrating ? "token" : null, 0L, null, 0,
                failed, failed ? version + 1 : null, failed ? "failed" : null,
                claimTarget, applying);
    }

    private static MarkerState current() {
        return marker(TARGET, false, false, null, null);
    }

    // ------------------------------------------------------------------
    // classification (D1)
    // ------------------------------------------------------------------

    @Test
    public void testEvaluateClassifiesEveryMarkerState() {

        assertFalse(SchemaWatch.evaluate(current(), TARGET).leave());

        assertTrue("a claim", SchemaWatch.evaluate(
                marker(TARGET, true, false, TARGET + 1, null), TARGET).leave());
        assertTrue("a claim marked failed", SchemaWatch.evaluate(
                marker(TARGET, true, true, TARGET + 1, TARGET + 1), TARGET).leave());
        assertTrue("a claim below the target", SchemaWatch.evaluate(
                marker(TARGET - 1, true, false, null, null), TARGET).leave());
        assertTrue("a migration started and not recorded, unclaimed", SchemaWatch.evaluate(
                marker(TARGET, false, false, null, TARGET + 1), TARGET).leave());
        assertTrue("migrated past this build", SchemaWatch.evaluate(
                marker(TARGET + 1, false, false, null, null), TARGET).leave());
        assertTrue("rewound or restored", SchemaWatch.evaluate(
                marker(TARGET - 1, false, false, null, null), TARGET).leave());
        assertTrue("absent", SchemaWatch.evaluate(MarkerState.absent(), TARGET).leave());

        final String reason = SchemaWatch.evaluate(
                marker(TARGET, false, false, null, TARGET + 1), TARGET).reason();
        assertTrue(reason, reason.contains("version " + (TARGET + 1) + " was started"));
    }

    // ------------------------------------------------------------------
    // the watcher
    // ------------------------------------------------------------------

    @Test
    public void testFirstReadIsImmediate() throws Exception {

        final CountDownLatch read = new CountDownLatch(1);
        watch = SchemaWatch.startForTest("test", () -> {
            read.countDown();
            return current();
        }, TARGET, 60_000L, reason -> { }, status -> { });

        assertTrue(
                "the first read must not wait an interval: a claim can land between the startup "
                        + "check and READY",
                read.await(5, TimeUnit.SECONDS));
    }

    @Test
    public void testWatcherLeavesOnceAndReadsNoMore() throws Exception {

        final AtomicInteger reads = new AtomicInteger();
        final BlockingQueue<String> left = new LinkedBlockingQueue<>();
        final AtomicReference<String> leaveThread = new AtomicReference<>();
        watch = SchemaWatch.startForTest("test", () -> {
            return reads.incrementAndGet() < 3 ? current() : marker(TARGET, true, false, TARGET + 1, null);
        }, TARGET, 20L, reason -> {
            leaveThread.set(Thread.currentThread().getName());
            left.add(reason);
        }, status -> { });

        final String reason = left.poll(10, TimeUnit.SECONDS);
        assertNotNull(reason);
        assertTrue(reason, reason.contains("in progress"));
        assertEquals("dp-schema-watch-test", leaveThread.get());
        assertTrue(watch.isStopped());

        Thread.sleep(200);
        assertEquals("no read after the leave", 3, reads.get());
        assertNull("one leave only", left.poll());
        assertNull("the gauge reports nothing once the watch has stopped", watch.readAgeSeconds());
    }

    @Test
    public void testStopDoesNotInterruptTheThreadRunningTheLeave() throws Exception {

        final CountDownLatch inLeave = new CountDownLatch(1);
        final CountDownLatch finishLeave = new CountDownLatch(1);
        final AtomicBoolean interrupted = new AtomicBoolean();
        final AtomicBoolean completed = new AtomicBoolean();
        final AtomicReference<SchemaWatch> self = new AtomicReference<>();
        watch = SchemaWatch.startForTest(
                "test", () -> MarkerState.absent(), TARGET, 20L, reason -> {
                    // stop() from the watch thread itself: a no-op
                    while (self.get() == null) {
                        Thread.onSpinWait();
                    }
                    self.get().stop();
                    inLeave.countDown();
                    try {
                        // the shutdown hook's stop(), from another thread, arrives here
                        finishLeave.await(10, TimeUnit.SECONDS);
                        Thread.sleep(100);
                    } catch (InterruptedException ex) {
                        interrupted.set(true);
                        return;
                    }
                    interrupted.set(Thread.currentThread().isInterrupted());
                    completed.set(true);
                }, status -> { });
        self.set(watch);

        assertTrue(inLeave.await(10, TimeUnit.SECONDS));
        final long started = System.nanoTime();
        watch.stop();
        assertTrue(
                "a stop after the watch left itself has nothing to wait for",
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) < 1_000);
        finishLeave.countDown();

        final long deadline = System.currentTimeMillis() + 10_000;
        while (!completed.get() && !interrupted.get() && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        assertFalse("the thread running the leave must not be interrupted", interrupted.get());
        assertTrue(completed.get());
    }

    @Test
    public void testThrowInsideATickDoesNotEndTheWatcher() throws Exception {

        final AtomicInteger reads = new AtomicInteger();
        watch = SchemaWatch.startForTest("test", () -> {
            if (reads.incrementAndGet() == 1) {
                throw new AssertionError("deliberate non-fatal error");
            }
            return current();
        }, TARGET, 20L, reason -> { }, status -> { });

        final long deadline = System.currentTimeMillis() + 10_000;
        while (reads.get() < 3 && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        assertTrue("the watch went on after the throw: " + reads.get(), reads.get() >= 3);
        assertFalse(watch.isStopped());
    }

    @Test
    public void testFatalErrorHalts() throws Exception {

        final BlockingQueue<Integer> halted = new LinkedBlockingQueue<>();
        watch = SchemaWatch.startForTest("test", () -> {
            throw new OutOfMemoryError("deliberate test error");
        }, TARGET, 20L, reason -> { }, halted::add);

        assertEquals(Integer.valueOf(3), halted.poll(10, TimeUnit.SECONDS));
    }

    @Test
    public void testFailedReadsChangeNothingAndTheReadAgeGrows() throws Exception {

        final AtomicInteger reads = new AtomicInteger();
        final AtomicBoolean left = new AtomicBoolean();
        watch = SchemaWatch.startForTest("test", () -> {
            if (reads.incrementAndGet() == 1) {
                return current();
            }
            throw new DpException("simulated outage");
        }, TARGET, 20L, reason -> left.set(true), status -> { });

        final long deadline = System.currentTimeMillis() + 10_000;
        while (reads.get() < 10 && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        final double early = watch.readAgeSeconds();
        Thread.sleep(200);
        assertTrue(
                "the read age must grow while reads fail",
                watch.readAgeSeconds() >= early + 0.15);
        assertFalse("a failed read is not a reason to leave", left.get());
        assertFalse(watch.isStopped());
    }

    @Test
    public void testReadThatBlocksLetsTheReadAgeGrowAndTheStopIsBounded() throws Exception {

        // The case the gauge exists for: a watch that stops reading without failing.
        final CountDownLatch blocked = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicInteger reads = new AtomicInteger();
        watch = SchemaWatch.startForTest("test", () -> {
            if (reads.incrementAndGet() == 1) {
                return current();
            }
            blocked.countDown();
            try {
                release.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            return current();
        }, TARGET, 20L, reason -> { }, status -> { });

        assertTrue(blocked.await(10, TimeUnit.SECONDS));
        final double early = watch.readAgeSeconds();
        Thread.sleep(300);
        assertTrue(watch.readAgeSeconds() >= early + 0.25);

        final long started = System.nanoTime();
        watch.stop();
        final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        assertTrue(
                "a stop must not wait past its bound for a read that hangs: " + elapsedMillis,
                elapsedMillis < SchemaWatch.SCHEMA_WATCH_STOP_WAIT_MILLIS + 2_000);
        assertTrue(
                "and it must wait for a read in progress",
                elapsedMillis >= SchemaWatch.SCHEMA_WATCH_STOP_WAIT_MILLIS - 100);
        release.countDown();
    }

    @Test
    public void testWatchReadsThroughThePrimaryWithAClientSideTimeout() {

        // No connection is made: building a client and a view does not touch the server.
        try (MongoClient client = MongoClients.create("mongodb://localhost:1")) {
            final MongoDatabase database =
                    client.getDatabase("dp-test").withReadPreference(ReadPreference.primaryPreferred());
            final MongoDatabase view = SchemaWatch.watchView(database);
            assertEquals(ReadPreference.primary(), view.getReadPreference());
            assertEquals(
                    Long.valueOf(SchemaWatch.SCHEMA_WATCH_READ_TIMEOUT_MILLIS),
                    view.getTimeout(TimeUnit.MILLISECONDS));
        }
    }

    @Test
    public void testRegistrationLastWinsAndClears() {

        try (MongoClient client = MongoClients.create("mongodb://localhost:1")) {
            final MongoDatabase first = client.getDatabase("first");
            final MongoDatabase second = client.getDatabase("second");
            SchemaWatch.register(first);
            SchemaWatch.register(second);
            assertTrue(SchemaWatch.verifiedDatabase() == second);
            SchemaWatch.clear();
            assertNull(SchemaWatch.verifiedDatabase());
        }
    }
}
