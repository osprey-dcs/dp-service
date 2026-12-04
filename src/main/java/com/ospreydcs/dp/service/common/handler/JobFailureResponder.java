package com.ospreydcs.dp.service.common.handler;

import com.ospreydcs.dp.service.common.config.SecretRedactor;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Ends the call of a job that failed without answering it (issue #320).
 *
 * <p>When a throwable escapes a job's {@code execute()}, nothing has told the caller, whose call
 * would stay open until the client's own timeout. The worker hands the job here, and the call is
 * ended with the gRPC status {@code INTERNAL}. A status, not the method's own error response,
 * because a status needs no per-method response builder: one piece of code covers every job type,
 * including ones written later. A job that classifies its own failure still sends its method's
 * response; this is the floor under that.
 *
 * <p><b>The call itself records whether it has been answered.</b> Measured on grpc 1.65.1:
 * {@code onError()} on a call the job already completed throws {@code IllegalStateException} and
 * reaches no client, so no dispatcher needs answered-already state. {@code onError()} on a
 * cancelled call returns normally, unlike {@code onNext()} (#326), so there is no cancellation
 * check here.
 *
 * <p><b>Nothing here throws anything but a fatal error</b> ({@link QueueHandlerBase#isFatal}),
 * which is rethrown for the caller to end the process with. The caller is a worker's catch block,
 * and a throw out of that ends the worker (#314).
 */
final class JobFailureResponder {

    private static final Logger logger = LogManager.getLogger();

    /** What became of the attempt to end a job's call. */
    enum Outcome {
        /** The call was ended with the status. */
        ANSWERED,
        /** The call had already been closed, by the job or by another thread; nothing was sent. */
        ALREADY_CLOSED,
        /** The job has no caller to answer. */
        NO_CALLER,
        /** The attempt itself failed; the caller's call is in an unknown state. */
        FAILED
    }

    /**
     * The longest description sent, in bytes of UTF-8. Bytes, not characters: gRPC percent-encodes
     * the description in the {@code grpc-message} trailer, three bytes for every byte outside
     * printable ASCII, and a client refuses trailers over its metadata limit (8 KiB by default in
     * grpc-java). At this bound the encoded description is at most 3,072 bytes. A bound in
     * characters would not hold: 1,024 three-byte characters encode to 9,216 bytes.
     */
    static final int MAX_DESCRIPTION_UTF8_BYTES = 1024;

    /** Sent when describing the throwable itself threw. */
    static final String FALLBACK_DESCRIPTION = "internal error; the failure could not be described";

    static final String DISCARDED_DESCRIPTION = "service is shutting down";

    private JobFailureResponder() {
    }

    /** Ends the call of a job that threw {@code throwable} out of {@code execute()}. */
    static Outcome respond(HandlerJob job, Throwable throwable) {
        return close(job, Status.INTERNAL, describe(jobName(job), throwable));
    }

    /**
     * Ends the call of a job that was discarded before it ran, which happens only during
     * shutdown. {@code UNAVAILABLE}: the request was never attempted, so a retry is correct.
     */
    static Outcome respondDiscarded(HandlerJob job) {
        return close(job, Status.UNAVAILABLE, DISCARDED_DESCRIPTION);
    }

    private static Outcome close(HandlerJob job, Status status, String description) {
        try {
            final StreamObserver<?> observer = job.responseObserver();
            if (observer == null) {
                return Outcome.NO_CALLER;
            }
            observer.onError(status.withDescription(description).asRuntimeException());
            return Outcome.ANSWERED;
        } catch (IllegalStateException alreadyClosed) {
            return Outcome.ALREADY_CLOSED;
        } catch (Throwable failure) {
            rethrowIfFatal(failure);
            try {
                logger.warn("could not end the call of {} with {}: {}",
                        jobName(job), status.getCode(), failure.toString(), failure);
            } catch (Throwable reportingFailure) {
                rethrowIfFatal(reportingFailure);
            }
            return Outcome.FAILED;
        }
    }

    /**
     * Builds the status description: the job, then the throwable, with secrets redacted (a driver
     * exception can quote a connection string, #316) and cut to
     * {@link #MAX_DESCRIPTION_UTF8_BYTES}. A throwable's {@code toString()} is arbitrary code, so
     * a failure to build it yields {@link #FALLBACK_DESCRIPTION}.
     */
    static String describe(String jobName, Throwable throwable) {
        try {
            final String described = "internal error in " + jobName + ": " + throwable;
            return truncateUtf8(SecretRedactor.redact(described), MAX_DESCRIPTION_UTF8_BYTES);
        } catch (Throwable failure) {
            rethrowIfFatal(failure);
            return FALLBACK_DESCRIPTION;
        }
    }

    /** Cuts {@code value} to at most {@code maxBytes} of UTF-8, never inside a code point. */
    static String truncateUtf8(String value, int maxBytes) {
        int bytes = 0;
        int index = 0;
        while (index < value.length()) {
            final int codePoint = value.codePointAt(index);
            final int width = (codePoint < 0x80) ? 1 : (codePoint < 0x800) ? 2 : (codePoint < 0x10000) ? 3 : 4;
            if (bytes + width > maxBytes) {
                return value.substring(0, index);
            }
            bytes += width;
            index += Character.charCount(codePoint);
        }
        return value;
    }

    private static String jobName(HandlerJob job) {
        return job.getClass().getSimpleName();
    }

    private static void rethrowIfFatal(Throwable throwable) {
        if (QueueHandlerBase.isFatal(throwable)) {
            throw (VirtualMachineError) throwable;
        }
    }
}
