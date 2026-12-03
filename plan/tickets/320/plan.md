# dp-service #320: end the call with a status error when a throwable escapes a job

Follow-on to #314.

## Overview

When a throwable escapes a job's `execute()`, the `QueueHandlerBase` worker logs it and takes the
next job. Nothing is sent to the caller, whose call stays open until the client's own timeout: 60
seconds in the Java client, for ever in a client that set none. The caller then learns only that
it timed out.

This ticket makes the worker end that call with the gRPC status `INTERNAL` and a description of
what failed. It applies to every job type in every service, and to job types added later, without
a per-method implementation.

For a client the change is that a request which used to hang now fails promptly with a status
error. That status is new on these methods: until now every failure a handler reported arrived as
an OK response carrying an `ExceptionalResult`. A job that classifies its own failure still does
that. The status is what a client gets when the job did not.

For an operator these failures become visible as `grpc_status="INTERNAL"` on gRPC's own server
metrics, where before they were only a log line. No proto change, no schema migration, no
configuration.

## Background: triage findings

Verified against `de535df`.

### 1. The premises hold

- `QueueHandlerBase.handleWorkerThrowable()` (`QueueHandlerBase.java:159`) logs "threw out of
  execute(), job dropped without dispatching" and returns. It receives the `HandlerJob`, which
  exposes nothing about its caller: `HandlerJob` has `execute()`, `discarded()` and two timing
  fields.
- There are 44 job classes: 39 extend `HandlerJob` directly, and 5 extend `ExportDataJobBase`
  or its two abstract subclasses. Eight contain any catch for an unchecked exception. Three of
  those are the query jobs (`QueryV2Job`, `QueryDataJob`, `QueryTableJob`), whose
  `catch (RuntimeException | Error)` marks the telemetry and rethrows. The rest are
  `ExportDataJobBase` (two sites, #248), `GetPvMetadataJob`, `SavePvMetadataJob`, and the
  telemetry guard in `IngestDataJob`, which is not around the job's work.
- The Java client's observers wait `ApiResponseObserverBase.DEFAULT_AWAIT_TIMEOUT_SECONDS` (60)
  and then record "timed out waiting for finishLatch". No server code sets a deadline.
- The five earlier instances the issue lists are each recorded in `CLAUDE.md`. Each was fixed
  where it was found, by a catch at that site.

### 2. The proposal as filed costs one implementation per job class

The issue proposed a `failed(Throwable)` hook that each job type implements by sending its
method's error response through its dispatcher. `Dispatcher` is an empty class
(`common/handler/Dispatcher.java`); the 43 dispatchers share no error method, and the error
response of each method is a different generated type built by a different static helper. So the
hook is written 39 times, and each dispatcher needs new state recording whether it has already
answered, which is the issue's own first concern. The issue has been updated.

### 3. What gRPC does with `onError()` after each response state

Measured on this classpath (grpc 1.65.1, a Netty server on a loopback port, the generated
`DpQueryService` stubs), with `onError(Status.INTERNAL…asRuntimeException())` called from a thread
other than the gRPC thread, as a worker would:

| State when the job throws | `onError` on the server | The client sees |
|---|---|---|
| Unary, nothing sent | returns | `INTERNAL` with the description |
| Unary, `onNext` and `onCompleted` done | throws `IllegalStateException: call already closed` | the original response, status OK |
| Unary, `onNext` without `onCompleted` | returns | `INTERNAL` |
| Stream, one message sent | returns | one message, then `INTERNAL` |
| Stream, `onCompleted` done | throws `IllegalStateException: call already closed` | the complete stream, status OK |
| Stream, client cancelled, no cancel handler | returns | nothing |
| Stream, client cancelled, cancel handler registered | returns | nothing |

So the call itself records whether it has been closed. A second close is refused with an
exception and does not reach the client. `onError()` on a cancelled call does not throw, unlike
`onNext()` (#326), so no cancellation check is needed before it.

Not measured: a description longer than the client's metadata limit (see D4), and `onError()`
racing another thread's `onNext()` on the same observer (see D6).

### 4. Three job types have more than a stream to end

- `SubscribeDataJob` (ingestion): `MongoIngestionHandler.handleSubscribeData()` registers a
  `SourceMonitor` with the manager before it enqueues the job
  (`MongoIngestionHandler.java:146`). A job that throws leaves the monitor registered.
- `SubscribeDataEventJob` (ingestion stream): `IngestionStreamHandler` registers an
  `EventMonitor` before it enqueues the job (`IngestionStreamHandler.java:88`).
- `EventMonitorSubscribeDataResponseJob`: handles one message of the internal `subscribeData`
  stream that feeds an `EventMonitor`. Its caller is the `subscribeDataEvent` client, reached
  through `eventMonitor.responseObserver`. A throw here today drops that one message and the
  subscription carries on without it, so the client's event data is silently incomplete.

`EventMonitor.requestShutdown()` ends by calling `responseObserver.onCompleted()` unless the call
is cancelled (`EventMonitor.java:493`). After the worker has closed the call with a status,
`isCancelled()` is still false and that `onCompleted()` throws `IllegalStateException`.

### 5. `IngestDataJob` has no caller to answer

Ingestion acknowledges on enqueue, so by the time the job runs its response has gone out, and the
job holds no observer. `dp.ingest.requests` already records such a request as `error`, since the
outcome defaults to `error` and is recorded in a `finally`.

## Design decisions

### D1. The worker ends the call with a gRPC status; jobs do not send a method error response

For the reasons in findings 2 and 3. It is one piece of code for every job type, and a job type
added later is covered when it is written.

Rejected: the per-job hook of the issue as filed (finding 2). Rejected: an `ExceptionalResult`
built generically by reflection over the response type, which would keep the wire shape but
depends on every response message having the same field layout, and would still need the
answered-already state, because a second `onNext` on a completed call is the same
`IllegalStateException` and on an uncompleted unary call is a protocol error.

`ReadinessGate` (#293) is the precedent: it ends calls with `UNAVAILABLE` because a status needs
no per-method response builder.

### D2. `INTERNAL`

It is the status gRPC itself uses for a server-side failure and the one clients do not retry by
default. That is right for a throwable nobody classified: the same request is likely to throw
again. `UNKNOWN` says less. `UNAVAILABLE` invites a retry.

### D3. `HandlerJob` gets an abstract `responseObserver()`, and may return null

```java
/** The caller's response stream, or null when this job has no caller to answer. */
protected abstract StreamObserver<?> responseObserver();
```

Abstract, so that a new job type does not compile until its author has decided. A default of
null would make the safety net opt-in, which is how each of the earlier hangs was left open.

Null is a legitimate answer, for `IngestDataJob` only (finding 5), and each null return carries a
comment saying why.

Rejected: passing the observer to a `HandlerJob` constructor. It touches the same 39 classes and
the 42 construction sites as well, and `QueryV2Job` does not hold its observer (its dispatcher
does).

### D4. The description names the job and the throwable, redacted and bounded

`"internal error in <JobSimpleName>: <throwable.toString()>"`, passed through
`SecretRedactor.redact()` and cut to 1,024 characters.

- The existing error responses already carry `ex.getMessage()` to the client, so this exposes
  nothing new in kind. The redactor is there because a driver exception can quote a connection
  string (#316).
- The status description travels in the response trailers, and a client refuses trailers over
  its metadata limit (8 KiB by default in grpc-java; from the documentation, not measured here).
  An oversized description would turn the status the client was meant to read into a different
  failure. Task 6 measures it.
- Building the description runs `toString()` on an arbitrary throwable, which can itself throw.
  It is built under its own catch, and the fallback is a constant string.

### D5. The response is attempted from `handleWorkerThrowable()`, after the log call, and cannot throw

`CLAUDE.md` (Handler Workers Must Outlive Their Jobs): the handler the worker's catch calls must
never throw. So the three steps (build the description, call `onError()`, run the job's cleanup
hook of D7) are each under their own `catch (Throwable)`. A fatal error raised in any of them
goes to `reportFatalAndExit()`, as it does from the log call today.

- **A fatal throwable is not answered.** The process halts. An `onError()` first would allocate
  on an exhausted heap and delay the halt.
- **`IllegalStateException` from `onError()` means the job had already closed the call** and is
  logged at debug. Anything else thrown there is logged at warn.
- **The existing log line stays the first step** and changes its wording, since "dropped without
  dispatching" is no longer the whole of it. The line after the attempt says which of three
  things happened: the caller was sent `INTERNAL`, the call was already closed, or the job has
  no caller.

The logic goes in a package-private class in `common/handler`, `JobFailureResponder`, so that it
can be tested against a real gRPC server without a handler around it.

### D6. `queryDataBidiStream` is included, with a known race

`QueryDataBidiStreamDispatcher` serializes its own sends under `cursorLock`, and gRPC threads
call `next()` and `close()` on it after the job has returned. The worker's `onError()` is outside
that lock. If the job throws while a gRPC thread is inside `sendNextResponse()`, two threads use
one `StreamObserver`, which gRPC does not support.

Accepted. The job throws from `handleResult()`, which is the first send; a concurrent `next()`
needs the client to have sent a cursor request before receiving the first response. The
alternative, leaving bidi out, keeps the hang on a path that has it today. The method is due for
removal (osprey-dcs/data-platform#106). A later `next()` on the closed call throws
`IllegalStateException` on the gRPC thread, which gRPC logs.

### D7. A job may release what its handler registered: `HandlerJob.afterFailure()`

A no-op by default, called by the worker after the response attempt, under its own catch. The
three subscription job types override it (finding 4):

- `SubscribeDataJob`: `manager.terminateMonitor(monitor)`.
- `SubscribeDataEventJob` and `EventMonitorSubscribeDataResponseJob`:
  `eventMonitor.initiateShutdown()`.

The status is sent first and the cleanup second. In the other order `requestShutdown()` would
complete the call with OK, and the client would see a subscription that ended normally.

`EventMonitor.requestShutdown()` and `SourceMonitor.requestShutdown()` must then tolerate a call
that is already closed: the final `onCompleted()` goes under a catch for `IllegalStateException`.

**A throw while handling one subscription message ends the subscription.** This is a behavior
change for `EventMonitorSubscribeDataResponseJob`: today the message is dropped and the
subscription continues with a gap the client cannot see. Ending it with `INTERNAL` is the loud
outcome, and it matches what `EventMonitor.handleError()` already does for the errors it
classifies, which is to send an error and shut the monitor down. This is the decision that most
needs a reviewer's eye.

### D8. A discarded job is answered with `UNAVAILABLE`

`enqueueJob()` discards a job when the enqueueing thread is interrupted, which happens during
shutdown. Its caller is in the same position as the caller of a failed job. The same responder
answers it, with `UNAVAILABLE` and "service is shutting down": the request was never attempted,
so a retry elsewhere is correct. The call is made on the enqueueing thread, which is the gRPC
thread for that call, after `job.discarded()` has recorded the telemetry.

Since #331 the stop cancels open calls anyway, so this changes little in practice. It is included
because leaving it out would leave one documented path on which a caller is knowingly not
answered.

### D9. No new metric, and no change to `dp.outcome`

- The query jobs already record `error` before they rethrow, and `dp.ingest.requests` defaults
  to `error`. Those stay as they are, including the query jobs' catch-and-rethrow.
- In a deployed service the failures now appear in `grpc.server.call.duration` and
  `grpc.server.call.started` under `grpc_status="INTERNAL"`, per method. Before this they were
  `OK` or never finished.
- A `dp.handler.job.failures` counter was considered and left out: the gRPC status carries the
  same count with the method attached, and the attribute vocabulary stays as it is (D8 of #212).
  The gap is a job with no caller, which today is only `IngestDataJob` and is already counted.

The in-process server of the integration tests produces no `grpc.server.*` series, so the tests
assert on the client's status, not on that metric.

### D10. Existing catches stay

A job that catches an unchecked exception and sends its method's error response gives the client
a classified failure in the documented shape. `ExportDataJobBase`'s two catches, the
`cursor()` catches (#271), and `SampleRowMerger`'s wrapping (#274) are not removed, and
`CLAUDE.md` keeps asking for them. The status is the floor under them.

## Implementation tasks

### Task 1: `JobFailureResponder` (`common/handler/JobFailureResponder.java`, new)

Package-private, static methods, no state.

- `static Outcome respond(HandlerJob job, Throwable throwable)`: returns `NO_CALLER` when
  `job.responseObserver()` is null; otherwise builds the D4 description and calls
  `observer.onError(Status.INTERNAL.withDescription(d).asRuntimeException())`. Returns
  `ANSWERED`, or `ALREADY_CLOSED` on `IllegalStateException`, or `FAILED` on anything else
  non-fatal. A fatal throwable from any step is rethrown to the caller, which owns the exit.
- `static Outcome respondDiscarded(HandlerJob job)`: the same with `UNAVAILABLE` (D8).
- `static String describe(String jobName, Throwable throwable)`: D4, with the constant fallback.
  `MAX_DESCRIPTION_CHARS = 1024`.

### Task 2: `HandlerJob`

- Add the abstract `responseObserver()` (D3) and the no-op `afterFailure()` (D7), each with
  Javadoc stating the contract: `responseObserver()` returns the same observer every time and
  does no work; `afterFailure()` runs after the status has been sent.
- Update the Javadoc of `discarded()`, which says the caller is never answered.

### Task 3: `QueueHandlerBase`

- `handleWorkerThrowable()`: after the existing log call, for a non-null job, call
  `JobFailureResponder.respond()`, log the outcome (D5), then `job.afterFailure()`. Each under
  its own `catch (Throwable)` that sends a fatal error to `reportFatalAndExit()` and drops
  anything else. Reword the first log line and the method's Javadoc.
- `enqueueJob()`: after `job.discarded()`, call `respondDiscarded()` under a
  `catch (Throwable)`. Update the method's Javadoc, which says the stream is never answered.
- `executeJob()`'s Javadoc ("a job that throws never dispatches") gets the same correction.

### Task 4: `responseObserver()` on every job (39 classes)

- The 34 direct subclasses that hold a `responseObserver` field return it.
- `ExportDataJobBase`: `handlerRequest.responseObserver`. Its five subclasses inherit it.
- `QueryV2Job`: add `abstract StreamObserver<?> responseObserver()` to `QueryV2Dispatcher`,
  implemented by the four concrete V2 dispatchers (two inherit it from
  `AbstractQuerySamplesDispatcher`), and return `dispatcher.responseObserver()`.
- `SubscribeDataEventJob`, `EventMonitorSubscribeDataResponseJob`:
  `eventMonitor.responseObserver`.
- `IngestDataJob`: null, with the comment of D3.
- Test job classes under `src/test` that extend `HandlerJob` get the method too; most return
  null.

### Task 5: the subscription jobs' cleanup (D7)

- `afterFailure()` on `SubscribeDataJob`, `SubscribeDataEventJob` and
  `EventMonitorSubscribeDataResponseJob`.
- `EventMonitor.requestShutdown()` and `SourceMonitor.requestShutdown()`: catch `IllegalStateException`
  around the final `onCompleted()`, logged at debug.
- Confirm by reading `SourceMonitorManager.terminateMonitor()` and
  `EventMonitorManager.terminateMonitor()` that each is safe to call for a monitor whose
  subscription was never initiated, which is the state a failed `SubscribeDataEventJob` leaves.
  If either is not, fix it here and record it in this plan.

### Task 6: tests

- `JobFailureResponderTest` (`src/test/java/.../common/handler/`), against a real in-process or
  loopback gRPC server and generated stubs, one case per row of the table in finding 3. It
  asserts both sides: the responder's `Outcome` and what the client received. Also: a null
  observer; a throwable whose `toString()` throws; a description with a connection string in it
  (redacted); and a 100,000-character message, asserting that the client receives `INTERNAL`
  with a description of at most 1,024 characters. Run that last case once with the cut removed
  to record in this plan what an oversized description does.
- `QueueHandlerBaseWorkerSurvivalTest`: a job that throws with a `FakeServerCallStreamObserver`
  is answered with `INTERNAL` and the worker takes the next job; a job whose `onError()` throws,
  and a job whose `afterFailure()` throws, each leave the worker alive; a fatal throwable is not
  answered; the order is status, then `afterFailure()`.
- A discarded job is answered `UNAVAILABLE` (in `QueueHandlerBaseLifecycleTest` or beside the
  existing discard test, wherever that is).
- One test through a real handler, per service family that has its own job shape: a `Mockito`
  client that throws an unchecked exception from the lookup, asserting the client's
  `StatusRuntimeException` is `INTERNAL` and arrives well inside the 60 s await. Annotation
  (`GetDataSetJob`), query (`QueryV2Job`, asserting `dp.outcome=error` is still recorded once),
  and export.
- `subscribeDataEvent`: a throw from `EventMonitor.handleSubscribeDataResponse()` ends the
  client's stream with `INTERNAL` and removes the monitor from the manager.
- Each new regression test is run once with the fix reverted, to confirm it fails by timing out
  and not for another reason.
- Search the existing tests for any that assert the old behavior (a latch that is expected to
  time out, the old log wording) and update them.

### Task 7: documentation

- `CLAUDE.md`:
  - Handler Workers Must Outlive Their Jobs: replace "a non-fatal throwable out of a job still
    leaves the caller's stream unanswered" with the new behavior and its invariants (the
    responder cannot throw; fatal is not answered; `responseObserver()` is abstract on purpose;
    status first, cleanup second; existing catches stay, D10).
  - The passages that describe an escape as a hang (#235 lookup helpers, #248 ObjectId, #271
    `cursor()` catch, #274 mid-read failure, the telemetry section) stay as the history they
    are, with the consequence corrected where it is stated in the present tense: an escape is
    now an unclassified `INTERNAL`, which is still worse than the method's error response.
  - Service Framework Pattern and the Annotation CRUD step list: a new job implements
    `responseObserver()`.
- `doc/metrics.md`: `grpc_status="INTERNAL"` as the signal for an unhandled job failure, with
  the PromQL, and the note that the dp metrics still count the request as `error`.
- `doc/release-notes/NEXT.md`: a #320 section. Client-visible: these methods can now end with
  the status `INTERNAL`; a client that handled only the response payload should handle a status
  error, which every gRPC client library surfaces. `subscribeDataEvent` ends on an internal
  failure where it used to continue with a gap.
- The in-code comments that say the caller's stream hangs (`QueryV2Job`, `QueryDataJob`,
  `ExportDataJobBase`, `IngestDataJob`) are corrected where they describe present behavior.

## Out of scope

- **Converting the status into each method's `ExceptionalResult`.** D1. No ticket; reopen only
  if a client cannot handle a status error.
- **Counting RPC-layer validation rejects**, the other request class the dp metrics do not see.
  `CLAUDE.md` names it as a follow-on; no ticket yet.
- **`subscribeData`'s reject and error responses do not complete the stream or release the
  monitor** (`IngestionServiceImpl.sendSubscribeDataResponseReject()` calls only `onNext`).
  Existing behavior, noticed during triage, not changed here. No ticket yet; file one if the
  reviewer agrees it is a defect.
- **Whether an `IngestDataJob` that throws leaves a `requestStatus` document.** Not checked. The
  job has no caller to answer, so it is outside this ticket; it belongs with any follow-up on
  ingestion failure reporting.
- **Removing `queryDataBidiStream`**: osprey-dcs/data-platform#106.
- **`queryTable` and tabular export memory**: osprey-dcs/dp-service#321.

## Dependencies and sequencing

- Nothing blocks this. It needs no dp-grpc change and no release of another repo.
- Tasks 1 to 3 are one commit that does not compile without Task 4, so Tasks 1 to 4 land
  together; Task 5 depends on them; Task 6 can be written alongside each.
- It does not depend on #321 or on data-platform#106, and neither depends on it.
- **To check before the release that carries this, not before the merge:** that dp-desktop-app
  and dp-python-lib report a gRPC status error from these methods usefully. Not verified here.
  Both already had to handle `UNAVAILABLE` from the readiness gate (#293), so a handler for
  status errors should exist; if either shows a bare stack trace, that is a ticket in that repo.
- The dp-grpc proto comments describe failures only as `ExceptionalResult`. A sentence there
  about `INTERNAL` and `UNAVAILABLE` is worth adding in dp-grpc's next documentation change; it
  does not gate this.

## Open risks

- **The description limit (D4) is from documentation**, and Task 6 measures it. If a client
  fails differently than expected on an oversized trailer, the 1,024 cut already keeps this
  change clear of it; the measurement is to record the reason for the constant.
- **Monitor termination for a never-initiated subscription** (Task 5) has not been read through.
- **The bidi race (D6)** is accepted without a test, since it needs two threads inside one
  observer at a chosen moment.
