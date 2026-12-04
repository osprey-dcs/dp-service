package com.ospreydcs.dp.service.ingest.handler.mongo;

import com.ospreydcs.dp.grpc.v1.common.DataColumn;
import com.ospreydcs.dp.grpc.v1.common.DataFrame;
import com.ospreydcs.dp.grpc.v1.ingestion.IngestDataRequest;
import com.ospreydcs.dp.grpc.v1.ingestion.SubscribeDataResponse;
import com.ospreydcs.dp.service.common.grpc.FakeServerCallStreamObserver;
import com.ospreydcs.dp.service.ingest.model.SourceMonitor;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The {@code subscribeData} monitor's shutdown that leaves the call open for a status (issue
 * #320, {@code HandlerJob.releaseOnFailure()}).
 *
 * <p>Publishing runs on every ingestion worker that handles a request naming a subscribed PV, so
 * a monitor whose call has been closed with a status must already be refusing sends: a send on a
 * closed call throws in the publishing worker's own, unrelated, job.
 */
@RunWith(JUnit4.class)
public class SourceMonitorFailureTest {

    private static final String PV = "pv-1";

    private final FakeServerCallStreamObserver<SubscribeDataResponse> observer = new FakeServerCallStreamObserver<>();
    private final SourceMonitor monitor = new SourceMonitor(null, List.of(PV), observer);
    private final SourceMonitorManager manager = new SourceMonitorManager();

    private void ingestForSubscribedPv() {
        manager.publishDataSubscriptions(
                IngestDataRequest.newBuilder()
                        .setIngestionDataFrame(DataFrame.newBuilder()
                                .addDataColumns(DataColumn.newBuilder().setName(PV)))
                        .build(),
                "provider");
    }

    @Test
    public void testTerminatedMonitorIsRemovedSilencedAndLeftUncompleted() {
        manager.addMonitor(monitor);
        ingestForSubscribedPv();
        assertEquals("the fixture must publish while subscribed", 1, observer.messages.size());

        manager.terminateMonitorWithoutCompleting(monitor);
        assertFalse("the call is left for the status", observer.completed);

        // a later ingestion request naming the PV publishes nothing to it
        ingestForSubscribedPv();
        // nor does a publisher that had already copied the subscriber list
        monitor.publishDataBucket(PV, null);
        monitor.handleError("an error after the shutdown");
        assertEquals(1, observer.messages.size());

        // the manager's own shutdown later must not complete a call the status has closed
        monitor.requestShutdown();
        manager.fini();
        assertFalse(observer.completed);
    }

    @Test
    public void testRequestShutdownStillCompletesTheCallAndWinsOverALaterFailure() {
        monitor.requestShutdown();
        assertTrue(observer.completed);
        monitor.shutdownWithoutCompleting();
        assertTrue(observer.completed);
        assertNull(observer.error);
    }

    /**
     * {@code terminateMonitor()} returns early while the manager is shutting down. The variant
     * for a failure must shut the monitor down all the same, or the status would close the call
     * with the flag unset.
     */
    @Test
    public void testManagerThatIsShuttingDownStillSilencesTheMonitor() {
        manager.fini();

        manager.terminateMonitorWithoutCompleting(monitor);

        assertTrue(monitor.shutdownRequested.get());
        assertFalse(observer.completed);
    }
}
