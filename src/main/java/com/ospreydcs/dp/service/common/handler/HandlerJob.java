package com.ospreydcs.dp.service.common.handler;

import io.grpc.stub.StreamObserver;

/**
 * Base class for the units of work executed by a {@link QueueHandlerBase} worker pool.
 *
 * <p>The two timing fields here are written and read by {@code QueueHandlerBase} alone (issue
 * #212, D2), so that every job type in every service is measured by one piece of code and a
 * job added later cannot forget to be instrumented. Subclasses do not touch them; the query
 * service reads {@link #getQueueWaitNanos()} through {@code QueryTelemetry} to attribute the
 * queue stage of a request.
 */
public abstract class HandlerJob {

    /**
     * When this job was constructed, which is immediately before it is enqueued — every handler
     * builds the job and hands it straight to {@code enqueueJob()}. Measured on
     * {@link System#nanoTime()}, so it is comparable only against other readings from the same
     * source, never against wall-clock time.
     */
    private final long createdNanos = System.nanoTime();

    /** Set by the worker before {@link #execute()}; see {@link #getQueueWaitNanos()}. */
    private long queueWaitNanos = 0;

    public abstract void execute();

    /**
     * The caller's response stream, or null when this job has no caller to answer (issue #320).
     *
     * <p>{@code QueueHandlerBase} ends this call with a gRPC status when the job throws out of
     * {@link #execute()} or is discarded, so that the caller is not left waiting on a call nobody
     * will answer. <b>Abstract on purpose</b>: a job type does not compile until its author has
     * said where its caller is. A default of null would make that safety net opt-in, and every
     * hang it replaces was a place where nobody had opted in.
     *
     * <p>Returns the same observer on every call and does no work: it is called from the worker's
     * catch block, which must not throw. Null is right only for a job whose caller was answered
     * before the job was enqueued, and each null return says why in a comment.
     */
    protected abstract StreamObserver<?> responseObserver();

    /**
     * Releases what the handler set up for this job before it was enqueued, when the job has
     * thrown out of {@link #execute()} or been discarded (issue #320). A no-op by default.
     *
     * <p><b>Runs before the caller's call is ended with a status, and must not close that call
     * itself.</b> The order matters for a subscription: its monitor gates every send on its
     * shutdown flag, so the flag is set here first, and no publisher then sends on a call the
     * status has closed. A monitor is therefore shut down through its
     * {@code shutdownWithoutCompleting()}, never {@code requestShutdown()}, which would complete
     * the call with OK and the client would see a subscription that ended normally.
     *
     * <p>May be called on a worker or, for a discarded job, on the enqueueing thread. Anything it
     * throws is logged and the status is still sent.
     */
    protected void releaseOnFailure() {
        // no-op by default; a job whose handler registered something for it overrides
    }

    /**
     * Called by {@code QueueHandlerBase} when a job is discarded without ever running -- today
     * only when {@code enqueueJob} is interrupted during shutdown.
     *
     * <p>Exists so a dropped job is not silently absent from the metrics. Without this hook the
     * request would appear in no counter at all: the query jobs complete their telemetry from
     * {@code execute()}, which never runs. A request that vanished is exactly the one an operator
     * needs to see, so the default is a no-op only for job types that carry no telemetry. The
     * caller is answered separately, with {@code UNAVAILABLE} (#320; see {@code enqueueJob}).
     */
    public void discarded() {
        // no-op by default; job types carrying telemetry override to record the outcome
    }

    public long getCreatedNanos() {
        return createdNanos;
    }

    /**
     * Nanos this job waited between construction and the start of {@link #execute()}. Valid only
     * once the worker has started the job; zero before that.
     */
    public long getQueueWaitNanos() {
        return queueWaitNanos;
    }

    void setQueueWaitNanos(long queueWaitNanos) {
        this.queueWaitNanos = queueWaitNanos;
    }
}
