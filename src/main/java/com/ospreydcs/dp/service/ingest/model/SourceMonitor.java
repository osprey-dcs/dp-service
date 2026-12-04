package com.ospreydcs.dp.service.ingest.model;

import com.ospreydcs.dp.grpc.v1.common.*;
import com.ospreydcs.dp.grpc.v1.ingestion.SubscribeDataResponse;
import com.ospreydcs.dp.service.ingest.handler.interfaces.IngestionHandlerInterface;
import com.ospreydcs.dp.service.ingest.service.IngestionServiceImpl;
import com.ospreydcs.dp.service.ingestionstream.service.IngestionStreamServiceImpl;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * This class handles an individual subscription made via the subscribeData() API method.  The PV names for the
 * subscription are contained in pvNames.  The responseObserver is used for sending messages in the API response stream.
 * Methods are provided for publishing a DataBucket in the response stream, handling rejects and errors, and requesting
 * shutdown.
 *
 */
public class SourceMonitor {

    // static variables
    private static final Logger logger = LogManager.getLogger();

    // instance variables
    private final IngestionHandlerInterface handler;
    public final List<String> pvNames;
    public final StreamObserver<SubscribeDataResponse> responseObserver;
    public final AtomicBoolean shutdownRequested = new AtomicBoolean(false);

    public SourceMonitor(
            IngestionHandlerInterface handler,
            List<String> pvNames,
            StreamObserver<SubscribeDataResponse> responseObserver
    ) {
        this.handler = handler;
        this.pvNames = pvNames;
        this.responseObserver = responseObserver;
    }

    public void publishDataBucket(
            final String pvName,
            DataBucket dataBucket
    ) {
        if (!safeToSendResponse()) {
            return;
        }

        logger.debug(
                "publishing DataBucket for id: {} pv: {}",
                responseObserver.hashCode(),
                pvName);
        IngestionServiceImpl.sendSubscribeDataResponse(dataBucket, responseObserver);
    }

    public void handleReject(String errorMsg) {

        logger.debug(
                "handleReject id: {} msg: {}",
                responseObserver.hashCode(),
                errorMsg);

        if (!safeToSendResponse()) {
            return;
        }

        // dispatch error message but don't close response stream with onCompleted()
        IngestionServiceImpl.sendSubscribeDataResponseReject(errorMsg, responseObserver);
    }

    public void handleError(String errorMsg) {

        logger.debug(
                "handleError id: {} msg: {}",
                responseObserver.hashCode(),
                errorMsg);

        if (!safeToSendResponse()) {
            return;
        }

        // dispatch error message but don't close response stream with onCompleted()
        IngestionServiceImpl.sendSubscribeDataResponseError(errorMsg, responseObserver);
    }

    private boolean safeToSendResponse() {
        if (shutdownRequested.get()) {
            return false;
        }
        
        ServerCallStreamObserver<SubscribeDataResponse> serverCallStreamObserver =
                (ServerCallStreamObserver<SubscribeDataResponse>) responseObserver;
        return !serverCallStreamObserver.isCancelled();
    }

    /**
     * Shuts the monitor down and completes the subscriber's call, unless it is cancelled.
     */
    public void requestShutdown() {
        shutdown(true);
    }

    /**
     * Shuts the monitor down and leaves the subscriber's call open, for a caller that is about to
     * end that call with a status (issue #320, {@code HandlerJob.releaseOnFailure()}).
     * {@link #requestShutdown()} would complete it with OK, and the client would see a
     * subscription that ended normally.
     *
     * <p>The two share one compare-and-set on {@code shutdownRequested}, so whichever is called
     * first is the only one to act: a {@code requestShutdown()} after this one does not complete
     * the call, and no {@code onCompleted()} reaches a call a status has closed. Every send is
     * gated on the same flag ({@code safeToSendResponse()}), so after this returns no publisher
     * starts a send. One that had already passed the gate can still reach the call
     * (osprey-dcs/dp-service#340).
     */
    public void shutdownWithoutCompleting() {
        shutdown(false);
    }

    private void shutdown(boolean completeCall) {

        logger.debug("shutdown id: {} completeCall: {}", responseObserver.hashCode(), completeCall);

        // use AtomicBoolean flag to control cancel, we only need one caller thread cleaning things up
        if (shutdownRequested.compareAndSet(false, true)) {

            if (!completeCall) {
                return;
            }

            // close API response stream
            ServerCallStreamObserver<SubscribeDataResponse> serverCallStreamObserver =
                    (ServerCallStreamObserver<SubscribeDataResponse>) responseObserver;
            if (!serverCallStreamObserver.isCancelled()) {
                logger.debug(
                        "SourceMonitor.close() calling responseObserver.onCompleted id: {}",
                        responseObserver.hashCode());
                responseObserver.onCompleted();
            } else {
                logger.debug(
                        "SourceMonitor.close() responseObserver already closed id: {}",
                        responseObserver.hashCode());
            }
        }
    }
}
