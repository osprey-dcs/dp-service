package com.ospreydcs.dp.service.ingestionstream.handler.monitor;

import com.google.protobuf.InvalidProtocolBufferException;
import com.ospreydcs.dp.grpc.v1.common.*;
import com.ospreydcs.dp.grpc.v1.ingestion.SubscribeDataResponse;
import com.ospreydcs.dp.grpc.v1.ingestionstream.DataEventOperation;
import com.ospreydcs.dp.grpc.v1.ingestionstream.PvConditionTrigger;
import com.ospreydcs.dp.grpc.v1.ingestionstream.SubscribeDataEventRequest;
import com.ospreydcs.dp.grpc.v1.ingestionstream.SubscribeDataEventResponse;
import com.ospreydcs.dp.service.common.config.ConfigurationManager;
import com.ospreydcs.dp.service.common.model.ResultStatus;
import com.ospreydcs.dp.service.common.protobuf.DataTimestampsUtility;
import com.ospreydcs.dp.service.common.protobuf.TimestampUtility;
import com.ospreydcs.dp.service.ingest.utility.IngestionServiceClientUtility;
import com.ospreydcs.dp.service.ingestionstream.handler.IngestionStreamHandler;
import com.ospreydcs.dp.service.ingestionstream.handler.interfaces.IngestionStreamHandlerInterface;
import com.ospreydcs.dp.service.ingestionstream.service.IngestionStreamServiceImpl;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * This class manages subscriptions for the subscribeDataEvent() API. Each subscription request specifies one or more
 * PvConditionTriggers, which define when events should be triggered for the subscription, and a DataEventOperation,
 * which specifies the action be taken when an event is triggered.
 *
 * This class classifies PVs associated with the subscription as either trigger or target PVs.  Trigger PVs are those
 * used in the subscriptions PvConditionTriggers.  Target PVs are included in the subscription's DataEventOperation.
 *
 * The EventMonitor subscribes via the Ingestion Service's subscribeData() API for all the PVs associated with the
 * subscription, trigger or target, via the subscribeDataCallManager.  Data received in the subscribeData() response
 * stream is dispatched to the handleSubscribeDataResult() method.  That method determines whether arriving data is for
 * trigger or target PVs.
 *
 * Data arriving for trigger PVs is sent to ColumnTriggerUtility.checkColumnTrigger() to check if a column data vector
 * triggers the event defined by the corresponding PvConditionTrigger. The TriggeredEventManager tracks active events
 * that are triggered for the subscription.
 *
 * Data arriving for target PVs is buffered via the DataBufferManager.  When an event is triggered for the subscription,
 * the data that is buffered for the target PVs is dispatched in the subscribeDataEvent() response stream.  Data flushed
 * from the buffer manager is delivered to the handleTargetPvData() method (via processBufferedData()).  That method
 * checks to see if there is an active triggered event whose time window overlaps the timestamp of the buffered data to
 * determine when to send data in the response stream.
 */
public class EventMonitor {

    // EventMonitor constants
    private static final long DEFAULT_MAX_MESSAGE_SIZE_BYTES = 4096000L; // 4MB message size limit
    private static final String CFG_KEY_MAX_MESSAGE_SIZE_BYTES = "IngestionStreamHandler.EventMonitor.maxMessageSizeBytes";

    // DataBuffer constants
    private static final long DEFAULT_FLUSH_INTERVAL_MILLIS = 500L; // 500ms flush interval
    private static final String CFG_KEY_FLUSH_INTERVAL_MILLIS = "IngestionStreamHandler.EventMonitor.DataBuffer.flushIntervalMillis";
    private static final long DEFAULT_MAX_BUFFER_BYTES = 512 * 1024L; // 512KB max buffer size
    private static final String CFG_KEY_MAX_BUFFER_BYTES = "IngestionStreamHandler.EventMonitor.DataBuffer.maxBufferBytes";
    private static final int DEFAULT_MAX_BUFFER_ITEMS = 50; // 50 max items
    private static final String CFG_KEY_MAX_BUFFER_ITEMS = "IngestionStreamHandler.EventMonitor.DataBuffer.maxBufferItems";
    private static final long DEFAULT_BUFFER_AGE_LIMIT_NANOS = DataBuffer.DataBufferConfig.secondsToNanos(2); // 2 seconds max item age
    private static final String CFG_KEY_BUFFER_AGE_LIMIT_NANOS = "IngestionStreamHandler.EventMonitor.DataBuffer.ageLimitNanos";
    private static final long DEFAULT_BUFFER_AGE_CUSHION_NANOS = DataBuffer.DataBufferConfig.secondsToNanos(1); // 1 second cushion added to negative trigger time offset buffer age limit
    private static final String CFG_KEY_BUFFER_AGE_CUSHION_NANOS = "IngestionStreamHandler.EventMonitor.DataBuffer.ageCushionNanos";

    // TriggeredEventManager constants
    private static final long DEFAULT_EVENT_EXPIRATION_NANOS = DataBuffer.DataBufferConfig.secondsToNanos(5);
    private static final String CFG_KEY_EVENT_EXPIRATION_NANOS = "IngestionStreamHandler.EventMonitor.TriggeredEventManager.eventExpirationNanos";
    private static final long DEFAULT_EVENT_CLEANUP_INTERVAL_MILLIS = 5000L;
    private static final String CFG_KEY_EVENT_CLEANUP_INTERVAL_MILLIS = "IngestionStreamHandler.EventMonitor.TriggeredEventManager.eventCleanupIntervalMillis";

    // static variables
    private static final Logger logger = LogManager.getLogger();

    // instance variables
    protected final SubscribeDataEventRequest.NewSubscription requestSubscription;
    public final StreamObserver<SubscribeDataEventResponse> responseObserver;
    private final IngestionStreamHandlerInterface handler;
    protected final Map<String, PvConditionTrigger> pvTriggerMap = new HashMap<>();
    protected final Set<String> targetPvNames = new HashSet<>();
    protected final DataBufferManager bufferManager;
    protected final TriggeredEventManager triggeredEventManager;
    protected final SubscribeDataCallManager subscribeDataCallManager;
    private final AtomicBoolean shutdownRequested = new AtomicBoolean(false);

    // configuration accessors
    protected static ConfigurationManager configMgr() {
        return ConfigurationManager.getInstance();
    }

    private long getMaxMessageSizeBytes() {
        return configMgr().getConfigLong(CFG_KEY_MAX_MESSAGE_SIZE_BYTES, DEFAULT_MAX_MESSAGE_SIZE_BYTES);
    }

    private long getFlushIntervalMillis() {
        return configMgr().getConfigLong(CFG_KEY_FLUSH_INTERVAL_MILLIS, DEFAULT_FLUSH_INTERVAL_MILLIS);
    }

    private long getMaxBufferBytes() {
        return configMgr().getConfigLong(CFG_KEY_MAX_BUFFER_BYTES, DEFAULT_MAX_BUFFER_BYTES);
    }

    private int getMaxBufferItems() {
        return configMgr().getConfigInteger(CFG_KEY_MAX_BUFFER_ITEMS, DEFAULT_MAX_BUFFER_ITEMS);
    }

    private long getBufferAgeLimitNanos() {
        return configMgr().getConfigLong(CFG_KEY_BUFFER_AGE_LIMIT_NANOS, DEFAULT_BUFFER_AGE_LIMIT_NANOS);
    }

    private long getBufferAgeCushionNanos() {
        return configMgr().getConfigLong(CFG_KEY_BUFFER_AGE_CUSHION_NANOS, DEFAULT_BUFFER_AGE_CUSHION_NANOS);
    }

    private long getEventExpirationNanos() {
        return configMgr().getConfigLong(CFG_KEY_EVENT_EXPIRATION_NANOS, DEFAULT_EVENT_EXPIRATION_NANOS);
    }

    private long getCleanupIntervalMillis() {
        return configMgr().getConfigLong(CFG_KEY_EVENT_CLEANUP_INTERVAL_MILLIS, DEFAULT_EVENT_CLEANUP_INTERVAL_MILLIS);
    }

    public EventMonitor(
            SubscribeDataEventRequest.NewSubscription requestSubscription,
            StreamObserver<SubscribeDataEventResponse> responseObserver,
            IngestionStreamHandler handler,
            IngestionServiceClientUtility.IngestionServiceGrpcClient ingestionServiceGrpcClient
    ) {
        this.requestSubscription = requestSubscription;
        this.responseObserver = responseObserver;
        this.handler = handler;
        this.subscribeDataCallManager = new SubscribeDataCallManager(this, handler, ingestionServiceGrpcClient);

        // use negative offset value from request to determine buffer data age limit (plus a cushion)
        long negativeOffset = 0L;
        if (requestSubscription.hasOperation()) {
            final DataEventOperation operation = requestSubscription.getOperation();
            if (operation.hasWindow()) {
                final DataEventOperation.DataEventWindow window = operation.getWindow();
                if (window.hasTimeInterval()) {
                    final DataEventOperation.DataEventWindow.TimeInterval interval = window.getTimeInterval();
                    if (interval.getOffset() < 0) {
                        negativeOffset = Math.abs(interval.getOffset());
                        negativeOffset = negativeOffset + getBufferAgeCushionNanos();
                    }
                }
            }
        }

        // Take the maximum of (negative offset + cushion) and the default buffer age limit to set the bufferAgeLimit.
        // Note that when the offset in the request is non-negative, the value of negativeOffset is zero, and we use
        // the default buffer age limit.
        long bufferAgeLimit = Math.max(negativeOffset, getBufferAgeLimitNanos());

        // create buffer config using age limit
        final DataBuffer.DataBufferConfig dataBufferConfig = new DataBuffer.DataBufferConfig(
                getFlushIntervalMillis(),
                getMaxBufferBytes(),
                getMaxBufferItems(),
                bufferAgeLimit);

        // Create buffer manager with callback to process data
        this.bufferManager = new DataBufferManager(this::processBufferedData, dataBufferConfig);

        // Create and start triggered event manager
        TriggeredEventManager.TriggeredEventManagerConfig eventManagerConfig =
            new TriggeredEventManager.TriggeredEventManagerConfig(
                    getEventExpirationNanos(),
                    getCleanupIntervalMillis());
        this.triggeredEventManager = new TriggeredEventManager(eventManagerConfig);
        this.triggeredEventManager.start();

        this.initialize(requestSubscription);
    }

    private void initialize(SubscribeDataEventRequest.NewSubscription request) {

        // initialize pvTriggerMap from request
        for (PvConditionTrigger trigger : request.getTriggersList()) {
            pvTriggerMap.put(trigger.getPvName(), trigger);
        }

        // initialize targetPvNames from request
        targetPvNames.addAll(request.getOperation().getTargetPvsList());
    }

    public void handleReject(String errorMsg) {

        if (!safeToSendResponse()) {
            return;
        }

        logger.debug("handleReject msg: {}", errorMsg);

        // dispatch reject message but don't close response stream with onCompleted()
        IngestionStreamServiceImpl.sendSubscribeDataEventResponseReject(errorMsg, responseObserver);

        initiateShutdown();
    }

    public void handleError(
            String errorMsg
    ) {
        if (!safeToSendResponse()) {
            return;
        }

        logger.debug("handleError msg: {}", errorMsg);

        // dispatch error message but don't close response stream with onCompleted()
        IngestionStreamServiceImpl.sendSubscribeDataEventResponseError(errorMsg, responseObserver);

        initiateShutdown();
    }

    private boolean safeToSendResponse() {
        if (shutdownRequested.get()) {
            return false;
        }
        
        ServerCallStreamObserver<SubscribeDataEventResponse> serverCallStreamObserver =
                (ServerCallStreamObserver<SubscribeDataEventResponse>) responseObserver;
        return !serverCallStreamObserver.isCancelled();
    }

    public void initiateShutdown() {
        // remove monitor from manager
        handler.terminateEventMonitor(this);
    }

    /**
     * As {@link #initiateShutdown()}, for a caller about to end the subscriber's call with a
     * status (issue #320); see {@link #shutdownWithoutCompleting()}.
     */
    public void initiateShutdownWithoutCompleting() {
        handler.terminateEventMonitorWithoutCompleting(this);
    }

    private Set<String> triggerPvNames() {
        return pvTriggerMap.keySet();
    }

    private Set<String> targetPvNames() {
        return targetPvNames;
    }

    public Set<String> getPvNames() {
        final Set<String> pvNames = new HashSet<>();
        // add names for trigger PVs
        pvNames.addAll(triggerPvNames());
        // add names for target PVs
        pvNames.addAll(targetPvNames());
        return pvNames;
    }

    public ResultStatus initiateSubscription() {
        return subscribeDataCallManager.initiateSubscription();
    }

    /**
     * Handles data arriving via the subscribeData() API response stream for all the trigger and target PVs included
     * in this data event subscription.  Responses containing subscription data are dispatched to
     * handleSubscribeDataResult().
     *
     * @param subscribeDataResponse
     */
    public void handleSubscribeDataResponse(SubscribeDataResponse subscribeDataResponse) {
        // Early exit if shutdown requested or stream closed
        if (!safeToSendResponse()) {
            return;
        }
        
        logger.debug(
                "handleSubscribeDataResponse type: {} id: {}",
                subscribeDataResponse.getResultCase().name(),
                this.hashCode());

        switch (subscribeDataResponse.getResultCase()) {
            case EXCEPTIONALRESULT -> {
                logger.debug("received exceptional result");
                handleExceptionalResult(subscribeDataResponse.getExceptionalResult());
            }
            case ACKRESULT -> {
                logger.trace("received ack result");
                // nothing to do
            }
            case SUBSCRIBEDATARESULT -> {
                logger.trace("received subscribeData result");
                handleSubscribeDataResult(subscribeDataResponse.getSubscribeDataResult());
            }
            case RESULT_NOT_SET -> {
                logger.trace("received result not set");
                handleError("result not set in SubscribeDataResponse");
            }
        }
    }

    public void handleExceptionalResult(ExceptionalResult exceptionalResult) {
        handleError(exceptionalResult.getMessage());
    }

    private void handleTriggeredEvent(
            Timestamp triggerTimestamp,
            PvConditionTrigger trigger,
            DataValue dataValue
    ) {
        if (!safeToSendResponse()) {
            return;
        }

        // only add an event to triggered event list if the request includes a DataOperation
        if (requestSubscription.hasOperation()) {
            final TriggeredEvent triggeredEvent = new TriggeredEvent(
                triggerTimestamp, 
                trigger, 
                requestSubscription.getOperation(), 
                dataValue,
                triggeredEventManager.getConfig().getExpirationDelayNanos()
            );
            this.triggeredEventManager.addTriggeredEvent(triggeredEvent);
        }

        // send an event message in the response stream
        IngestionStreamServiceImpl.sendSubscribeDataEventResponseEvent(
                triggerTimestamp,
                trigger,
                dataValue,
                this.responseObserver);
    }

    /**
     * Receives data flushed from the DataBufferManager. Checks if the data overlaps the DataEventOperation for any
     * active triggered events, and if so dispatches DataBuckets in this subscription's response stream containing the
     * data columns flushed from the buffer.
     *
     * @param pvName
     * @param bufferedDataList
     */
    private void handleTargetPvData(
            String pvName,
            List<DataBuffer.BufferedData> bufferedDataList
    ) {
        if (bufferedDataList.isEmpty()) {
            return;
        }

        // iterate through each triggered event, dispatching messages in the response stream for data targeting that event
        List<TriggeredEvent> activeEvents = this.triggeredEventManager.getActiveEvents();
        for (TriggeredEvent triggeredEvent : activeEvents) {

            final List<DataBucket> currentDataBuckets = new ArrayList<>();
            long currentMessageSize = 0;
            final long baseMessageOverhead = 200; // Base overhead for EventData message structure

            // iterate through each data item, check if the data time targets the triggeredEvent
            for (DataBuffer.BufferedData bufferedData : bufferedDataList) {

                // only dispatch bufferedData in response stream if the data time targets this TriggeredEvent
                if ( ! triggeredEvent.isTargetedByData(bufferedData)) {
                    continue;
                }

                final DataBucket dataBucket = bufferedData.getDataBucket();
                final long bucketSize = bufferedData.getEstimatedSize();

                // Check if adding this bucket would exceed message size limit
                if (!currentDataBuckets.isEmpty() &&
                        (currentMessageSize + bucketSize + baseMessageOverhead) > getMaxMessageSizeBytes()) {

                    // Send current batch and start a new one
                    sendDataEventMessage(triggeredEvent.getEvent(), currentDataBuckets);
                    currentDataBuckets.clear();
                    currentMessageSize = 0;
                }

                currentDataBuckets.add(dataBucket);
                currentMessageSize += bucketSize;

                logger.debug("Added DataBucket for PV: {}, current message size: {} bytes, {} buckets",
                        pvName, currentMessageSize, currentDataBuckets.size());
            }

            // Send any remaining data buckets
            if (!currentDataBuckets.isEmpty()) {
                sendDataEventMessage(triggeredEvent.getEvent(), currentDataBuckets);
            }
        }
    }

    private void sendDataEventMessage(
            SubscribeDataEventResponse.Event event,
            List<DataBucket> dataBuckets
    ) {
        if (!safeToSendResponse()) {
            return;
        }

        if (dataBuckets.isEmpty()) {
            logger.debug("sendDataEventMessage received empty dataBuckets list");
            return;
        }

        // Create EventData with TriggeredEvent placeholder and DataBuckets
        SubscribeDataEventResponse.EventData eventData = SubscribeDataEventResponse.EventData.newBuilder()
                .setEvent(event)
                .addAllDataBuckets(dataBuckets)
                .build();

        IngestionStreamServiceImpl.sendSubscribeDataEventResponseEventData(eventData, responseObserver);

        logger.debug("Sent EventData message with {} data buckets", dataBuckets.size());
    }

    /**
     * Handles incoming data from the subscribeData() API response stream for the trigger and target PVs associated with
     * this subscription. The result messages in the response stream contain DataBuckets passed along from the
     * data ingestion stream. Each DataBucket contains a single column of one of the supported protobuf column data types.
     *
     * Each DataBucket is processed and handled appropriately depending on whether the associated PV is a trigger PV,
     * target PV, or both.
     *
     * @param result
     */
    private void handleSubscribeDataResult(SubscribeDataResponse.SubscribeDataResult result) {
        for (DataBucket dataBucket : result.getDataBucketsList()) {
            final String pvName = dataBucket.getPvName();

            // handle trigger PV buckets
            final PvConditionTrigger pvConditionTrigger = pvTriggerMap.get(pvName);
            if (pvConditionTrigger != null) {
                ColumnTriggerResult columnTriggerResult =
                        ColumnTriggerUtility.checkColumnTrigger(pvConditionTrigger, dataBucket);
                if (columnTriggerResult.isError()) {
                    handleError(columnTriggerResult.errorMsg());
                }
                // handle events triggered by column, list might be empty
                for (ColumnTriggerEvent event : columnTriggerResult.columnTriggerEvents()) {
                    handleTriggeredEvent(event.triggerTimestamp(), event.trigger(), event.dataValue());
                }
            }

            // handle target PV buckets
            // Buffer the data for target PVs instead of processing immediately
            if (targetPvNames().contains(pvName)) {
                bufferManager.bufferData(pvName, dataBucket);
            }
        }
    }

    /**
     * Handles data flushed from the DataBufferManager by dispatching it to handleTargetPvData().
     *
     * @param pvName
     * @param results
     */
    private void processBufferedData(String pvName, List<DataBuffer.BufferedData> results) {

        if (targetPvNames().contains(pvName)) {
            // handle target PVs
            handleTargetPvData(pvName, results);

        } else {
            // this shouldn't happen, indicates we subscribed the EventMonitor to the wrong PVs...
            final String errorMsg = "unexpected PV received by EventMonitor: " + pvName;
            handleError(errorMsg);
        }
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
     * gated on the same flag ({@code safeToSendResponse()}), which is set before the teardown, so
     * the flush the buffer manager makes on its way down sends nothing. A send that had already
     * passed the gate can still reach the call (osprey-dcs/dp-service#340).
     *
     * <p>The teardown waits up to 5 s for each of two schedulers to end, so the status that
     * follows can be delayed by that much. They are normally idle.
     */
    public void shutdownWithoutCompleting() {
        shutdown(false);
    }

    private void shutdown(boolean completeCall) {

        // use AtomicBoolean flag to control cancel, we only need one caller thread cleaning things up
        if (shutdownRequested.compareAndSet(false, true)) {

            logger.debug("shutdown id: {} completeCall: {}", responseObserver.hashCode(), completeCall);

            // terminate subscribeData() subscription
            subscribeDataCallManager.terminateSubscription();

            // shutdown DataBufferManager
            if (bufferManager != null) {
                bufferManager.shutdown();
            }

            // shutdown TriggeredEventManager
            if (triggeredEventManager != null) {
                triggeredEventManager.shutdown();
            }

            if (!completeCall) {
                return;
            }

            // close API response stream
            logger.debug("closing subscribeData() API subscription id: {}", responseObserver.hashCode());
            ServerCallStreamObserver<SubscribeDataEventResponse> serverCallStreamObserver =
                    (ServerCallStreamObserver<SubscribeDataEventResponse>) responseObserver;
            if (!serverCallStreamObserver.isCancelled()) {
                logger.debug(
                        "requestShutdown() calling responseObserver.onCompleted id: {}",
                        responseObserver.hashCode());
                responseObserver.onCompleted();
            } else {
                logger.debug(
                        "requestShutdown() responseObserver already closed id: {}",
                        responseObserver.hashCode());
            }
        }
    }

}
