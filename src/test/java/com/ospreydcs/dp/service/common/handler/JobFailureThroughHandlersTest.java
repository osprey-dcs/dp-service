package com.ospreydcs.dp.service.common.handler;

import com.mongodb.client.MongoCursor;
import com.ospreydcs.dp.grpc.v1.annotation.ExportDataRequest;
import com.ospreydcs.dp.grpc.v1.annotation.ExportDataResponse;
import com.ospreydcs.dp.grpc.v1.annotation.GetDataSetRequest;
import com.ospreydcs.dp.grpc.v1.annotation.GetDataSetResponse;
import com.ospreydcs.dp.grpc.v1.common.Timestamp;
import com.ospreydcs.dp.grpc.v1.ingestion.SubscribeDataRequest;
import com.ospreydcs.dp.grpc.v1.ingestion.SubscribeDataResponse;
import com.ospreydcs.dp.grpc.v1.query.PvNameList;
import com.ospreydcs.dp.grpc.v1.query.PvSelector;
import com.ospreydcs.dp.grpc.v1.query.QueryBucketsRequest;
import com.ospreydcs.dp.grpc.v1.query.QueryBucketsResponse;
import com.ospreydcs.dp.grpc.v1.query.QueryDataRequest;
import com.ospreydcs.dp.grpc.v1.query.QueryDataResponse;
import com.ospreydcs.dp.grpc.v1.query.QuerySpec;
import com.ospreydcs.dp.grpc.v1.common.TimeRange;
import com.ospreydcs.dp.service.annotation.handler.model.HandlerExportDataRequest;
import com.ospreydcs.dp.service.annotation.handler.mongo.MongoAnnotationHandler;
import com.ospreydcs.dp.service.annotation.handler.mongo.client.MongoAnnotationClientInterface;
import com.ospreydcs.dp.service.common.bson.bucket.BucketDocument;
import com.ospreydcs.dp.service.common.grpc.FakeServerCallStreamObserver;
import com.ospreydcs.dp.service.common.telemetry.DpMetrics;
import com.ospreydcs.dp.service.common.telemetry.DpTelemetry;
import com.ospreydcs.dp.service.ingest.handler.mongo.MongoIngestionHandler;
import com.ospreydcs.dp.service.ingest.handler.mongo.client.MongoIngestionClientInterface;
import com.ospreydcs.dp.service.ingest.model.SourceMonitor;
import com.ospreydcs.dp.service.query.handler.mongo.MongoQueryHandler;
import com.ospreydcs.dp.service.query.handler.mongo.client.MongoQueryClientInterface;
import io.grpc.Status;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.data.LongPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import org.bson.types.ObjectId;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * A caller whose job throws is answered with {@code INTERNAL}, through each real handler (issue
 * #320).
 *
 * <p>Each case builds the production handler over a database client that throws an unchecked
 * exception, which is how every hang recorded in CLAUDE.md began: a lookup that threw
 * {@code RuntimeException} (#235), an {@code ObjectId} constructor (#248), a {@code cursor()}
 * with no catch (#271). Before #320 the worker logged the throw and the caller's observer was
 * never touched, so each of these waited out its deadline; the Java client's is 60 seconds.
 *
 * <p>What a real gRPC call does with the status is {@link JobFailureResponderTest}'s subject.
 * Here the observer is a fake, and the assertion is that the status was sent, promptly.
 */
@RunWith(JUnit4.class)
public class JobFailureThroughHandlersTest {

    /** Far inside the 60 s a client waits, far outside the milliseconds the status takes. */
    private static final long ANSWER_DEADLINE_SECONDS = 10;

    private static final String SIMULATED = "simulated client failure";

    private InMemoryMetricReader metricReader;
    private OpenTelemetrySdk telemetrySdk;
    private final List<QueueHandlerBase> handlers = new ArrayList<>();

    /** A database client on which every call but {@code init()} and {@code fini()} throws. */
    private static <T> T failingClient(Class<T> type) {
        return mock(type, invocation -> {
            final String name = invocation.getMethod().getName();
            if (name.equals("init") || name.equals("fini")) {
                return true;
            }
            throw new IllegalStateException(SIMULATED + " in " + name);
        });
    }

    private <H extends QueueHandlerBase> H started(H handler) {
        assertTrue(handler.init());
        handlers.add(handler);
        return handler;
    }

    @Before
    public void setUp() {
        DpTelemetry.resetForTest();
        metricReader = InMemoryMetricReader.create();
        telemetrySdk = OpenTelemetrySdk.builder()
                .setMeterProvider(SdkMeterProvider.builder().registerMetricReader(metricReader).build())
                .build();
        DpTelemetry.initForTest(telemetrySdk);
    }

    @After
    public void tearDown() {
        handlers.forEach(QueueHandlerBase::fini);
        DpTelemetry.resetForTest();
        telemetrySdk.close();
    }

    private static Status awaitStatus(FakeServerCallStreamObserver<?> observer) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(ANSWER_DEADLINE_SECONDS);
        while (observer.error == null && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertNotNull(
                "the caller was not answered within " + ANSWER_DEADLINE_SECONDS + " s: its call would "
                        + "stay open until the client's own timeout (the hang #320 removes)",
                observer.error);
        return Status.fromThrowable(observer.error);
    }

    private static void assertInternalNaming(Status status, String jobName) {
        assertEquals(Status.Code.INTERNAL, status.getCode());
        assertTrue(status.getDescription(),
                status.getDescription().startsWith("internal error in " + jobName + ": "));
        assertTrue(status.getDescription(), status.getDescription().contains(SIMULATED));
    }

    @Test
    public void testAnnotationJobThatThrowsIsAnsweredWithInternal() throws Exception {
        final MongoAnnotationHandler handler = started(new MongoAnnotationHandler(
                failingClient(MongoAnnotationClientInterface.class),
                failingClient(MongoQueryClientInterface.class)));
        final FakeServerCallStreamObserver<GetDataSetResponse> observer = new FakeServerCallStreamObserver<>();

        handler.handleGetDataSet(
                GetDataSetRequest.newBuilder().setDataSetId(new ObjectId().toHexString()).build(), observer);

        assertInternalNaming(awaitStatus(observer), "GetDataSetJob");
        assertTrue("nothing else was sent", observer.messages.isEmpty());
        assertFalse(observer.completed);
    }

    @Test
    public void testExportJobThatThrowsIsAnsweredWithInternal() throws Exception {
        final MongoAnnotationHandler handler = started(new MongoAnnotationHandler(
                failingClient(MongoAnnotationClientInterface.class),
                failingClient(MongoQueryClientInterface.class)));
        final FakeServerCallStreamObserver<ExportDataResponse> observer = new FakeServerCallStreamObserver<>();

        handler.handleExportData(new HandlerExportDataRequest(
                ExportDataRequest.newBuilder()
                        .setDataSetId(new ObjectId().toHexString())
                        .setOutputFormat(ExportDataRequest.ExportOutputFormat.EXPORT_FORMAT_CSV)
                        .build(),
                observer));

        assertInternalNaming(awaitStatus(observer), "ExportDataJobCsv");
    }

    private long queryRequestsWithOutcome(String outcome) {
        final MetricData metric = metricReader.collectAllMetrics().stream()
                .filter(m -> m.getName().equals(DpMetrics.METRIC_QUERY_REQUESTS))
                .findFirst().orElse(null);
        if (metric == null) {
            return 0;
        }
        return metric.getLongSumData().getPoints().stream()
                .filter(point -> outcome.equals(point.getAttributes().get(DpMetrics.ATTR_OUTCOME)))
                .mapToLong(LongPointData::getValue)
                .sum();
    }

    /**
     * The query job's own catch still classifies the request before it rethrows: answering the
     * caller must not change what the dp metrics record, nor record it twice.
     */
    @Test
    public void testQueryV2JobThatThrowsIsAnsweredWithInternalAndCountedOnceAsAnError() throws Exception {
        final MongoQueryHandler handler =
                started(new MongoQueryHandler(failingClient(MongoQueryClientInterface.class)));
        final FakeServerCallStreamObserver<QueryBucketsResponse> observer = new FakeServerCallStreamObserver<>();

        handler.handleQueryBuckets(
                QueryBucketsRequest.newBuilder()
                        .setQuerySpec(QuerySpec.newBuilder()
                                .setTimeRange(TimeRange.newBuilder()
                                        .setBeginTime(Timestamp.newBuilder().setEpochSeconds(100))
                                        .setEndTime(Timestamp.newBuilder().setEpochSeconds(200)))
                                .setPvSelector(PvSelector.newBuilder()
                                        .setPvNameList(PvNameList.newBuilder().addPvNames("pv-1"))))
                        .build(),
                observer);

        assertInternalNaming(awaitStatus(observer), "QueryV2Job");

        // the telemetry is completed in the job's finally, before the worker answers
        assertEquals(1, queryRequestsWithOutcome(DpMetrics.OUTCOME_ERROR));
        assertEquals(0, queryRequestsWithOutcome(DpMetrics.OUTCOME_SUCCESS));
    }

    /**
     * {@code queryDataBidiStream} keeps its cursor across calls and closes it from the request
     * observer's callbacks, which a call the server ends never makes
     * ({@code testServerSideCloseOfABidiCallDoesNotReachTheRequestObserver}). So the job closes it.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testBidiJobThatThrowsAfterItsCursorWasAssignedClosesTheCursor() throws Exception {
        final MongoCursor<BucketDocument> cursor = mock(MongoCursor.class);
        doThrow(new IllegalStateException(SIMULATED + " in hasNext")).when(cursor).hasNext();
        final MongoQueryClientInterface client = mock(MongoQueryClientInterface.class);
        doReturn(true).when(client).init();
        doReturn(true).when(client).fini();
        doReturn(cursor).when(client).executeQueryData(any());
        final MongoQueryHandler handler = started(new MongoQueryHandler(client));
        final FakeServerCallStreamObserver<QueryDataResponse> observer = new FakeServerCallStreamObserver<>();

        handler.handleQueryDataBidiStream(QueryDataRequest.QuerySpec.getDefaultInstance(), observer);

        assertInternalNaming(awaitStatus(observer), "QueryDataJob");
        verify(cursor).close();
    }

    /** A job can fail before any cursor exists; the close must then do nothing, not throw. */
    @Test
    public void testBidiJobThatThrowsBeforeAnyCursorIsStillAnswered() throws Exception {
        final MongoQueryHandler handler =
                started(new MongoQueryHandler(failingClient(MongoQueryClientInterface.class)));
        final FakeServerCallStreamObserver<QueryDataResponse> observer = new FakeServerCallStreamObserver<>();

        final var resultCursor =
                handler.handleQueryDataBidiStream(QueryDataRequest.QuerySpec.getDefaultInstance(), observer);

        assertInternalNaming(awaitStatus(observer), "QueryDataJob");
        resultCursor.close(); // what a later client cancel does; must not throw either
    }

    /**
     * The handler registers a {@code SourceMonitor} before it enqueues the job. A job that throws
     * must leave it shut down, and must not complete the call: the status is how it ends.
     */
    @Test
    public void testSubscribeDataJobThatThrowsIsAnsweredAndItsMonitorIsShutDown() throws Exception {
        final MongoIngestionHandler handler = started(new MongoIngestionHandler(
                failingClient(MongoIngestionClientInterface.class),
                failingClient(MongoQueryClientInterface.class)));
        final FakeServerCallStreamObserver<SubscribeDataResponse> observer = new FakeServerCallStreamObserver<>();

        final SourceMonitor monitor = handler.handleSubscribeData(
                SubscribeDataRequest.newBuilder()
                        .setNewSubscription(SubscribeDataRequest.NewSubscription.newBuilder().addPvNames("pv-1"))
                        .build(),
                observer);

        assertInternalNaming(awaitStatus(observer), "SubscribeDataJob");
        assertTrue("the monitor must be shut down", monitor.shutdownRequested.get());
        assertFalse("the call must not be completed with OK", observer.completed);

        // what the handler does when the client then cancels or closes: nothing more is sent
        handler.terminateSourceMonitor(monitor);
        assertFalse(observer.completed);
        assertTrue(observer.messages.isEmpty());
    }
}
