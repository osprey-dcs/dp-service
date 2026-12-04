package com.ospreydcs.dp.service.ingestionstream.handler.model;

import com.ospreydcs.dp.grpc.v1.ingestion.SubscribeDataResponse;
import com.ospreydcs.dp.service.ingestionstream.handler.IngestionStreamHandler;
import com.ospreydcs.dp.service.ingestionstream.handler.job.EventMonitorSubscribeDataResponseJob;
import com.ospreydcs.dp.service.ingestionstream.handler.monitor.EventMonitor;
import io.grpc.stub.StreamObserver;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class EventMonitorSubscribeDataResponseObserver implements StreamObserver<SubscribeDataResponse> {

    // static variables
    private static final Logger logger = LogManager.getLogger();

    // instance variables
    private final EventMonitor eventMonitor;
    private final IngestionStreamHandler handler;
    private final CountDownLatch ackLatch = new CountDownLatch(1);
    private final List<String> errorMessageList = Collections.synchronizedList(new ArrayList<>());
    private final AtomicBoolean isError = new AtomicBoolean(false);


    public EventMonitorSubscribeDataResponseObserver(
            final EventMonitor eventMonitor,
            final IngestionStreamHandler handler
    ) {
        this.eventMonitor = eventMonitor;
        this.handler = handler;
    }

    public boolean awaitAckLatch() {
        boolean await = true;
        try {
            await = ackLatch.await(1, TimeUnit.MINUTES);
            if (!await) {
                final String errorMsg = "timed out waiting for ackLatch";
                System.err.println(errorMsg);
                isError.set(true);
                errorMessageList.add(errorMsg);
            }
        } catch (InterruptedException e) {
            final String errorMsg = "InterruptedException waiting for ackLatch";
            System.err.println(errorMsg);
            isError.set(true);
            errorMessageList.add(errorMsg);
        }
        return await;
    }

    public boolean isError() {
        return isError.get();
    }

    public String getErrorMessage() {
        if (!errorMessageList.isEmpty()) {
            return errorMessageList.get(0);
        } else {
            return "";
        }
    }

    @Override
    public void onNext(
            SubscribeDataResponse subscribeDataResponse
    ) {
        logger.debug(
                "received SubscribeDataResponse type: {} id: {}",
                subscribeDataResponse.getResultCase().name(),
                this.hashCode());

        switch (subscribeDataResponse.getResultCase()) {
            case EXCEPTIONALRESULT -> {
                final String errorMsg = subscribeDataResponse.getExceptionalResult().getMessage();
                if (releaseAckWaitIfPending(errorMsg)) {
                    // The first response is the ingestion service's reject or error. The waiting
                    // job reports it, and no job is enqueued for it; see releaseAckWaitIfPending().
                    return;
                }
                isError.set(true);
                errorMessageList.add(errorMsg);
            }
            case ACKRESULT -> {
            }
            case SUBSCRIBEDATARESULT -> {
            }
            case RESULT_NOT_SET -> {
            }
        }

        // decrement ackLatch for initial response
        ackLatch.countDown();

        // dispatch response to subscription manager for handling
        final EventMonitorSubscribeDataResponseJob job =
                new EventMonitorSubscribeDataResponseJob(eventMonitor, subscribeDataResponse);
        handler.addJob(job);
    }

    /**
     * Hands a failure of the subscription to the job waiting for the acknowledgment, if one still
     * is, and returns whether it did (issue #320, D10). Called for the three ways the stream can
     * fail before it is established: a first response that is an exceptional result (the
     * ingestion service's reject for a PV it does not hold, the usual case), a status, and
     * completion.
     *
     * <p><b>Exactly one party reports such a failure to the subscriber.</b> While the first
     * response is still awaited, {@code SubscribeDataEventJob} is blocked in
     * {@link #awaitAckLatch()} on a worker: the error is recorded and the latch released, and
     * that job sends the reject. The caller enqueues no job when this returns true. With one
     * enqueued, the two ran at once on two workers: both passed the monitor's send gate before
     * either set its shutdown flag, and the subscriber was sent a reject and an error for one
     * failure, or an {@code onNext()} reached a call the other had completed. {@code onError()}
     * and {@code onCompleted()} enqueued one until the first PR #341 review, and {@code onNext()}
     * for an exceptional first response until the second, where 29 of 30 rejected subscriptions
     * were answered twice. Before #320 only {@code onNext()} counted the latch down, so a stream
     * that ended before its first response held the waiting worker for the full minute.
     *
     * <p>After the first response nobody is waiting, and the caller enqueues its job as before.
     * gRPC delivers one call's callbacks one at a time, so the latch count read here cannot
     * change under it except by the wait timing out, and a waiter that timed out has already
     * sent its own reject and shut the monitor down.
     */
    private boolean releaseAckWaitIfPending(String errorMsg) {
        if (ackLatch.getCount() == 0) {
            return false;
        }
        isError.set(true);
        errorMessageList.add(errorMsg);
        ackLatch.countDown();
        return true;
    }

    @Override
    public void onError(Throwable throwable) {
        logger.error(
                "onError unexpected grpc error for id: {} msg: {}",
                this.hashCode(),
                throwable.getMessage(),
                throwable);
        if (releaseAckWaitIfPending("unexpected grpc error in subscribeData() response stream")) {
            return;
        }
        final EventMonitorSubscribeDataResponseJob job =
                new EventMonitorSubscribeDataResponseJob(eventMonitor, true, false);
        handler.addJob(job);
    }

    @Override
    public void onCompleted() {
        logger.debug(
                "onCompleted() response stream closed for id: {}",
                this.hashCode());
        if (releaseAckWaitIfPending("subscribeData() response stream unexpectedly closed")) {
            return;
        }
        final EventMonitorSubscribeDataResponseJob job =
                new EventMonitorSubscribeDataResponseJob(eventMonitor, false, true);
        handler.addJob(job);
    }
}
