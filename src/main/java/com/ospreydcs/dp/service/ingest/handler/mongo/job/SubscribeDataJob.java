package com.ospreydcs.dp.service.ingest.handler.mongo.job;

import com.ospreydcs.dp.grpc.v1.ingestion.SubscribeDataRequest;
import com.ospreydcs.dp.grpc.v1.ingestion.SubscribeDataResponse;
import com.ospreydcs.dp.service.common.config.ConfigurationManager;
import com.ospreydcs.dp.service.common.handler.HandlerJob;
import com.ospreydcs.dp.service.ingest.handler.mongo.SourceMonitorManager;
import com.ospreydcs.dp.service.ingest.handler.mongo.client.MongoIngestionClientInterface;
import com.ospreydcs.dp.service.ingest.handler.mongo.dispatch.SubscribeDataDispatcher;
import com.ospreydcs.dp.service.ingest.model.SourceMonitor;
import com.ospreydcs.dp.service.query.handler.mongo.client.MongoQueryClientInterface;
import io.grpc.stub.StreamObserver;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collection;
import java.util.HashSet;
import java.util.Set;

public class SubscribeDataJob extends HandlerJob {

    // static variables
    private static final Logger logger = LogManager.getLogger();

    // instance variables
    private final SubscribeDataRequest request;
    private final StreamObserver<SubscribeDataResponse> responseObserver;
    private final SourceMonitor monitor;
    private final SourceMonitorManager manager;
    private final MongoIngestionClientInterface mongoIngestionClient;
    private final MongoQueryClientInterface mongoQueryClient;
    private final SubscribeDataDispatcher dispatcher;

    // configuration constants
    public static final String CFG_KEY_VALIDATE_PVS = "IngestionHandler.SourceMonitor.validatePvs";
    public static final boolean DEFAULT_VALIDATE_PVS = true;

    public SubscribeDataJob(
            SubscribeDataRequest request,
            StreamObserver<SubscribeDataResponse> responseObserver,
            SourceMonitor monitor,
            SourceMonitorManager manager,
            MongoIngestionClientInterface mongoIngestionClient,
            MongoQueryClientInterface mongoQueryClient
    ) {
        this.request = request;
        this.responseObserver = responseObserver;
        this.monitor = monitor;
        this.manager = manager;
        this.mongoIngestionClient = mongoIngestionClient;
        this.mongoQueryClient = mongoQueryClient;
        this.dispatcher = new SubscribeDataDispatcher(responseObserver, request);
    }

    protected static ConfigurationManager configMgr() {
        return ConfigurationManager.getInstance();
    }

    protected boolean getConfigValidatePvs() {
        return configMgr().getConfigBoolean(CFG_KEY_VALIDATE_PVS, DEFAULT_VALIDATE_PVS);
    }

    @Override
    protected StreamObserver<?> responseObserver() {
        return responseObserver;
    }

    /**
     * Releases the {@code SourceMonitor} the handler registered before it enqueued this job
     * (issue #320), without completing the call the worker is about to end with a status.
     */
    @Override
    protected void releaseOnFailure() {
        manager.terminateMonitorWithoutCompleting(monitor);
    }

    @Override
    public void execute() {
        
        logger.debug("executing SubscribeDataJob id: {}", this.responseObserver.hashCode());

        if (getConfigValidatePvs()) {
            // validate that request PVs exist in archive using a cheap existence check (distinct on
            // the pvName index) rather than the full stat aggregation, which sorts and groups over
            // every bucket for each PV and grows expensive as the archive grows.
            final Set<String> uniquePvNames = new HashSet<>(request.getNewSubscription().getPvNamesList());
            final Collection<String> existingPvNames = mongoQueryClient.executeQueryPvExistence(uniquePvNames);

            // check for error executing mongo query
            if (existingPvNames == null) {
                final String errorMsg = "database error checking existence of PV names: " + uniquePvNames.toString();
                logger.debug(errorMsg + " sending error response id: " + this.responseObserver.hashCode());
                dispatcher.sendError(errorMsg);
                return;
            }

            // remove each existing pv from the set, and make sure the set ends up empty
            uniquePvNames.removeAll(existingPvNames);

            // we should have removed all the pv names from the set of unique names, e.g., each one exists
            if (!uniquePvNames.isEmpty()) {
                final String errorMsg = "PV names not found in archive: " + uniquePvNames.toString();
                logger.debug(errorMsg + " sending reject response id: " + this.responseObserver.hashCode());
                dispatcher.sendReject(errorMsg);
                return;
            }
        }

        // send an ack message in the response stream
        dispatcher.sendAck();
    }
}
