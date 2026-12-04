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

A description longer than the client's metadata limit was measured during the implementation
(see D4). Not measured: `onError()` racing another thread's `onNext()` on the same observer (see D6 for the bidi stream and D7 for
the subscriptions, where it is the likelier case).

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
is cancelled (`EventMonitor.java:493`), and `SourceMonitor.requestShutdown()` does the same
(`SourceMonitor.java:115`). After a call has been closed with a status, `isCancelled()` is still
false and that `onCompleted()` throws `IllegalStateException`.

**These observers already have several writers.** `SourceMonitor.publishDataBucket()` is called
from every ingestion worker that handles a request naming a subscribed PV, with no lock
(`SourceMonitorManager.publishDataSubscriptions()`). An `EventMonitor` sends from every
ingestion-stream worker handling one of its messages and from its buffer flush thread. Each send
is guarded by `safeToSendResponse()`, which reads the monitor's `shutdownRequested` flag and
`isCancelled()` and then sends: a check followed by an act, with nothing between them. So gRPC's
one-writer rule for a `StreamObserver` is already broken on these two streams, and a send that
passes the check just before `requestShutdown()` completes the call already throws
`IllegalStateException` in the sender today. This ticket does not introduce that, and D7 is
written so as not to widen it.

Both terminations are safe for a monitor whose subscription was never initiated, which is the
state a failed `SubscribeDataEventJob` leaves: `SubscribeDataCallManager.terminateSubscription()`
tests its call for null (`SubscribeDataCallManager.java:100`), and a `SourceMonitor` is always
registered before its job is built. Both `shutdown()` calls an `EventMonitor` makes on the way
(`DataBufferManager`, `TriggeredEventManager`) wait up to 5 s for their scheduler to end.

### 5. `IngestDataJob` has no caller to answer

Ingestion acknowledges on enqueue, so by the time the job runs its response has gone out, and the
job holds no observer. `dp.ingest.requests` already records such a request as `error`, since the
outcome defaults to `error` and is recorded in a `finally`.

### 6. A bidi stream's cursor is closed only by the client

`QueryDataBidiStreamDispatcher` keeps its Mongo cursor across calls. It is closed when the cursor
is exhausted, or by `QueryDataBidiStreamRequestObserver`'s `onError()` and `onCompleted()`, which
gRPC calls when the client cancels or half-closes. A call that hangs today is therefore cleaned
up when the client gives up and cancels. When the *server* closes a call, grpc-java does not
call the request observer (measured during the implementation on grpc 1.65.1 over Netty: a bidi
call the server ends with `onError()`, the client not having half-closed, makes neither
`onError()` nor `onCompleted()` on the request observer;
`testServerSideCloseOfABidiCallDoesNotReachTheRequestObserver`), so a call the worker ends with a status would leave the cursor, and on a
multi-class request its session, open until the server times it out. `close()` on the dispatcher
also dereferences `mongoCursor` without a null test (`QueryDataBidiStreamDispatcher.java:200`).

### 7. An error on the internal `subscribeData` stream does not release the acknowledgment wait

`SubscribeDataEventJob` calls the ingestion service's `subscribeData` and waits up to a minute
on `EventMonitorSubscribeDataResponseObserver.ackLatch` for the first response
(`awaitAckLatch()`). Only `onNext()` counts the latch down. `onError()` and `onCompleted()`
enqueue a job and nothing else (`EventMonitorSubscribeDataResponseObserver.java:107`), so when
the internal call ends with a status the ingestion-stream worker waits out the minute. That job,
on another worker if one is free, sends the client an error and shuts the monitor down, so the
client is usually answered promptly; the worker is not released. This is reachable today through
the readiness gate's `UNAVAILABLE` (#293). This ticket makes it the ordinary outcome of a failed
`SubscribeDataJob`, which used to send nothing at all.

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
`SecretRedactor.redact()` and cut, on a code point boundary, to at most 1,024 bytes of UTF-8.

- The existing error responses already carry `ex.getMessage()` to the client, so this exposes
  nothing new in kind. The redactor is there because a driver exception can quote a connection
  string (#316).
- The status description travels in the response trailers, and a client refuses trailers over
  its metadata limit (8 KiB by default in grpc-java). An oversized description turns the status
  the client was meant to read into a different failure. Measured during the implementation
  (grpc 1.65.1, Netty both ends): a 100,000-character ASCII description, and equally one of
  1,024 euro signs, reaches the client as
  `INTERNAL: RST_STREAM closed stream. HTTP/2 error code: PROTOCOL_ERROR`. The code is still
  `INTERNAL`, by coincidence of what the client reports for a reset stream, and nothing of what
  failed arrives. Both are pinned as tests in `JobFailureResponderTest`.
- **The bound is on bytes, not characters.** gRPC percent-encodes the description
  (`grpc-message`): every byte outside printable ASCII becomes three. A three-byte character
  therefore costs nine bytes in the trailer, and 1,024 of them would be 9,216, over the limit
  the cut exists to stay under. 1,024 bytes of UTF-8 are at most 3,072 in the trailer.
- Building the description runs `toString()` on an arbitrary throwable, which can itself throw.
  It is built under its own catch, and the fallback is a constant string.

### D5. The response is attempted from `handleWorkerThrowable()`, after the log call, and cannot throw

`CLAUDE.md` (Handler Workers Must Outlive Their Jobs): the handler the worker's catch calls must
never throw. So the three steps, in this order (run the job's release hook of D7, build the
description, call `onError()`), are each under their own `catch (Throwable)`. A fatal error
raised in any of them goes to `reportFatalAndExit()`, as it does from the log call today. A
non-fatal throw from the release hook is logged and the status is still sent.

- **A fatal throwable is not answered.** The process halts. An `onError()` first would allocate
  on an exhausted heap and delay the halt.
- **`IllegalStateException` from `onError()` means the call was already closed**, by the job
  or, on a subscription, by another thread shutting the monitor down. It is logged at debug.
  Anything else thrown there is logged at warn.
- **The existing log line stays the first step** and changes its wording, since "dropped without
  dispatching" is no longer the whole of it. The line after the attempt says which of three
  things happened: the caller was sent `INTERNAL`, the call was already closed, or the job has
  no caller.

The logic goes in a package-private class in `common/handler`, `JobFailureResponder`, so that it
can be tested against a real gRPC server without a handler around it.

### D6. `queryDataBidiStream` is included, with a known race, and its cursor is closed

`QueryDataBidiStreamDispatcher` serializes its own sends under `cursorLock`, and gRPC threads
call `next()` and `close()` on it after the job has returned. The worker's `onError()` is outside
that lock. If the job throws while a gRPC thread is inside `sendNextResponse()`, two threads use
one `StreamObserver`, which gRPC does not support.

Accepted. The job throws from `handleResult()`, which is the first send; a concurrent `next()`
needs the client to have sent a cursor request before receiving the first response. The
alternative, leaving bidi out, keeps the hang on a path that has it today. The method is due for
removal (osprey-dcs/data-platform#106). A later `next()` on the closed call throws
`IllegalStateException` on the gRPC thread, which gRPC logs.

The cursor is a separate matter from the race and is not accepted (finding 6). `QueryDataJob`
implements the release hook of D7 by closing its dispatcher when that is the bidi dispatcher.
`QueryDataBidiStreamDispatcher.close()` takes `cursorLock`, so it waits for a send in progress,
and gets the null test it lacks: a job can fail before any cursor was assigned.

### D7. A job releases what its handler registered, before the status: `HandlerJob.releaseOnFailure()`

A no-op by default, called by the worker **before** the response attempt, under its own catch.
Its contract: release what the handler set up for this job, and do not close the caller's call.
Four job types override it:

- `SubscribeDataJob`: shut its `SourceMonitor` down without completing the call, and remove it
  from the manager.
- `SubscribeDataEventJob` and `EventMonitorSubscribeDataResponseJob`: the same for the
  `EventMonitor`.
- `QueryDataJob`: close the bidi dispatcher's cursor (D6).

**The monitor is silenced first and the status sent second.** Both monitors gate every send on
their `shutdownRequested` flag (finding 4). In the other order there is a stretch, between the
worker's `onError()` and the cleanup setting that flag, in which every publisher still passes
the check and calls `onNext()` on a call that is closed: an `IllegalStateException` in an
unrelated `IngestDataJob`, or on the buffer flush thread. Setting the flag first leaves only the
send that had already passed the check, which is the race that exists today against
`requestShutdown()`'s own `onCompleted()`.

That needs a shutdown that does not complete the call, since `requestShutdown()` would end it
with OK and the client would see a subscription that ended normally:

- `SourceMonitor` and `EventMonitor` each get `shutdownWithoutCompleting()`. It shares the
  compare-and-set on `shutdownRequested` and the teardown with `requestShutdown()` and leaves
  out the final `onCompleted()`. Whichever of the two wins the compare-and-set is the only one
  to act, so a later `requestShutdown()` from the manager's own shutdown does nothing and no
  `onCompleted()` reaches a closed call. If `requestShutdown()` won, the call is completed and
  the worker's status is refused as already closed (D5), which is correct: the subscription had
  ended.
- Each manager gets `terminateMonitorWithoutCompleting()`, which calls the monitor's method
  **before** any test of the manager's own `shutdownRequested`, then removes the monitor.
  `SourceMonitorManager.terminateMonitor()` returns early when the manager is shutting down,
  and a hook that went through it would leave the flag unset and the status sent.

Costs, accepted:

- **The status can be delayed by the teardown.** An `EventMonitor`'s teardown shuts down two
  schedulers and waits up to 5 s for each (finding 4). They are normally idle and return at
  once. The bound is 10 s on a path that hangs for 60 s today.
- **The remaining race is not closed.** A send that passed `safeToSendResponse()` before the
  flag was set can still reach the call after the status. Closing it means serializing every
  send on each monitor with its shutdown, which is a change to both monitors' send paths and
  not to failure handling (osprey-dcs/dp-service#340).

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
so a retry elsewhere is correct. The call is made on the enqueueing thread, after
`job.discarded()` has recorded the telemetry and after `job.releaseOnFailure()` (D7), which a
discarded subscription job needs as much as a failed one: its monitor was registered before the
enqueue.

The enqueueing thread is the gRPC thread of the call being ended for every job type but one.
`EventMonitorSubscribeDataResponseJob` is enqueued from the callback thread of the internal
`subscribeData` client call, and the call it ends is the `subscribeDataEvent` client's. That is
the several-writers situation of finding 4 again, during shutdown, with the monitor silenced
first.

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

### D10. An error on the internal `subscribeData` stream releases the acknowledgment wait

Finding 7. `EventMonitorSubscribeDataResponseObserver.onError()` and `onCompleted()` record the
error and count `ackLatch` down before they enqueue their job, as `onNext()` does for an
exceptional result. `initiateSubscription()` then returns the error at once and
`SubscribeDataEventJob` rejects the subscription, where it used to hold a worker for a minute.

The client is answered once, by whichever of two paths runs first: the job's reject carrying the
recorded message, or the queued job's `handleError()`. The second finds the monitor shut down
and sends nothing. Both are the method's own `ExceptionalResult` followed by a normal end of
stream, not a status: the ingestion-stream service classified this failure itself. The message
does not carry the ingestion service's status description; `onError()` logs it, with the
exception object (it logs `getMessage()` at debug today).

Included here, though the defect is older than this ticket, because without it "a failed job
ends the call promptly" is false for the worker on the other side of the one call a dp service
makes to another.

### D11. Existing catches stay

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
  `MAX_DESCRIPTION_UTF8_BYTES = 1024`, cut on a code point boundary.

### Task 2: `HandlerJob`

- Add the abstract `responseObserver()` (D3) and the no-op `releaseOnFailure()` (D7), each with
  Javadoc stating the contract: `responseObserver()` returns the same observer every time and
  does no work; `releaseOnFailure()` runs before the status is sent, for a failed job and for a
  discarded one, and must not close the caller's call.
- Update the Javadoc of `discarded()`, which says the caller is never answered.

### Task 3: `QueueHandlerBase`

- `handleWorkerThrowable()`: after the existing log call, for a non-null job, call
  `job.releaseOnFailure()`, then `JobFailureResponder.respond()`, and log the outcome (D5).
  Each under its own `catch (Throwable)` that sends a fatal error to `reportFatalAndExit()` and
  logs anything else. Reword the first log line and the method's Javadoc.
- `enqueueJob()`: after `job.discarded()`, call `job.releaseOnFailure()` and then
  `respondDiscarded()`, each under a `catch (Throwable)`. Update the method's Javadoc, which
  says the stream is never answered.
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

### Task 5: the release hooks (D6, D7) and the acknowledgment wait (D10)

- `SourceMonitor` and `EventMonitor`: `shutdownWithoutCompleting()`, sharing one private method
  with `requestShutdown()` so that the compare-and-set and the teardown are written once.
- `SourceMonitorManager` and `EventMonitorManager`: `terminateMonitorWithoutCompleting()`, the
  monitor's method first and unconditionally, then the removal.
- `releaseOnFailure()` on `SubscribeDataJob`, `SubscribeDataEventJob` and
  `EventMonitorSubscribeDataResponseJob`, calling the manager's new method.
- `releaseOnFailure()` on `QueryDataJob`: close the dispatcher when it is a
  `QueryDataBidiStreamDispatcher`. Add the null test to that class's `close()`.
- `EventMonitorSubscribeDataResponseObserver.onError()` and `onCompleted()`: set `isError`, add
  the message, count `ackLatch` down, then enqueue the job as now. Log the throwable with the
  exception object.

### Task 6: tests

- `JobFailureResponderTest` (`src/test/java/.../common/handler/`), against a real in-process or
  loopback gRPC server and generated stubs, one case per row of the table in finding 3. It
  asserts both sides: the responder's `Outcome` and what the client received. Also: a null
  observer; a throwable whose `toString()` throws; a description with a connection string in it
  (redacted); and a 100,000-character message, once in ASCII and once in a three-byte character
  (the euro sign), asserting that the client receives `INTERNAL` with a description of at most
  1,024 UTF-8 bytes that ends on a whole character. **The two size cases run on a Netty server**:
  the in-process transport is not expected to enforce a metadata limit, so it cannot show the
  failure the cut prevents. Run them once with the cut removed, and the euro case once with the
  cut at 1,024 characters, to record in this plan what an oversized description does.
- On the same Netty server, a bidi call the server ends with `onError()` while the client has
  not half-closed: record whether the request observer's `onError()` or `onCompleted()` is
  called (finding 6). If it is, the hook on `QueryDataJob` stays, as the close that does not
  depend on it, and the finding is corrected.
- `QueueHandlerBaseWorkerSurvivalTest`: a job that throws with a `FakeServerCallStreamObserver`
  is answered with `INTERNAL` and the worker takes the next job; a job whose `onError()` throws,
  and a job whose `releaseOnFailure()` throws, each leave the worker alive, and the second is
  still answered; a fatal throwable is not answered; the order is `releaseOnFailure()`, then
  the status.
- A discarded job is released and then answered `UNAVAILABLE` (in
  `QueueHandlerBaseLifecycleTest` or beside the existing discard test, wherever that is).
- `SourceMonitor` and `EventMonitor`, each with a `FakeServerCallStreamObserver`:
  `shutdownWithoutCompleting()` does not complete the call, a send after it is not made, and a
  `requestShutdown()` after it does not complete the call either; in the other order the call
  is completed once.
- `queryDataBidiStream`: a job that throws after its cursor was assigned leaves the cursor
  closed; one that throws before any cursor was assigned does not throw from the hook.
- `EventMonitorSubscribeDataResponseObserver`: `onError()` and `onCompleted()` before any
  `onNext()` each release `awaitAckLatch()` at once with `isError()` true.
- One test through a real handler, per service family that has its own job shape: a `Mockito`
  client that throws an unchecked exception from the lookup, asserting the client's
  `StatusRuntimeException` is `INTERNAL` and arrives well inside the 60 s await. Annotation
  (`GetDataSetJob`), query (`QueryV2Job`, asserting `dp.outcome=error` is still recorded once),
  and export.
- `subscribeDataEvent`: a throw from `EventMonitor.handleSubscribeDataResponse()` ends the
  client's stream with `INTERNAL` and removes the monitor from the manager.
- `subscribeData`: a `SubscribeDataJob` whose PV lookup throws ends the stream with `INTERNAL`,
  removes the monitor from the manager, and a later ingestion request naming its PV publishes
  nothing to it and does not throw.
- Each new regression test is run once with the fix reverted, to confirm it fails by timing out
  and not for another reason.
- Search the existing tests for any that assert the old behavior (a latch that is expected to
  time out, the old log wording) and update them.

### Task 7: documentation

- `CLAUDE.md`:
  - Handler Workers Must Outlive Their Jobs: replace "a non-fatal throwable out of a job still
    leaves the caller's stream unanswered" with the new behavior and its invariants (the
    responder cannot throw; fatal is not answered; `responseObserver()` is abstract on purpose;
    `releaseOnFailure()` runs first and must not close the call, and a monitor is silenced
    before the status is sent; the description is bounded in bytes; existing catches stay,
    D11). Also that the two subscription observers have several writers, and what is and is not
    done about it.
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
- **Serializing the sends on `SourceMonitor` and `EventMonitor` with their shutdown.** Finding 4
  and D7: the check in `safeToSendResponse()` and the send are not one step, so a send can
  reach a call another thread has just closed, and two workers can be inside one observer.
  Existing behavior, narrowed as far as failure handling can narrow it. osprey-dcs/dp-service#340.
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
  together; Task 5 depends on them, except its last item (D10), which depends on nothing; Task 6
  can be written alongside each.
- It does not depend on #321 or on data-platform#106, and neither depends on it.
- **To check before the release that carries this, not before the merge:** that dp-desktop-app
  and dp-python-lib report a gRPC status error from these methods usefully. Not verified here.
  Both already had to handle `UNAVAILABLE` from the readiness gate (#293), so a handler for
  status errors should exist; if either shows a bare stack trace, that is a ticket in that repo.
- The dp-grpc proto comments describe failures only as `ExceptionalResult`. A sentence there
  about `INTERNAL` and `UNAVAILABLE` is worth adding in dp-grpc's next documentation change; it
  does not gate this.

## Open risks

- **The status waits for an `EventMonitor`'s teardown (D7)**, up to 10 s if both schedulers are
  busy. It did not show in the tests. If it shows in use, the teardown after the flag can move
  behind the status; the flag cannot.
- **The bidi race (D6) and the remaining subscription race (D7)** are accepted without a test,
  since each needs two threads inside one observer at a chosen moment.

The two risks that rested on documentation or memory, the description limit and the bidi request
observer, were measured during the implementation; see D4 and finding 6.

## Departures from the plan as merged

Recorded in the implementation PR, as the workflow asks.

- **The handler-level tests assert on a fake observer, not on a client's
  `StatusRuntimeException`** (Task 6). `JobFailureThroughHandlersTest` builds each production
  handler over a client that throws and asserts that `INTERNAL` was sent to a
  `FakeServerCallStreamObserver` within 10 s. What a real call does with that status is
  `JobFailureResponderTest`'s subject, against a Netty server, so a second real server per
  handler would have shown nothing more.
- **The measurements are tests, not one-off runs.** Task 6 asked for the oversized cases to be
  run once with the cut removed. They are permanent tests that send the uncut description
  directly, so the reason for the constant fails loudly if gRPC's limit changes.
- **`subscribeDataEvent`'s job-throws test enqueues the message job directly** on a real
  `IngestionStreamHandler`, with an `EventMonitor` whose message handling throws. The monitor's
  removal from its manager is asserted in a separate case on `EventMonitorManager`, which gained
  a package-private `monitorCount()` for it.
- **`IngestionStreamHandlerInterface` gained `terminateEventMonitorWithoutCompleting()`**, and
  `EventMonitor` an `initiateShutdownWithoutCompleting()` beside `initiateShutdown()`:
  `EventMonitorSubscribeDataResponseJob` holds only the monitor, which reaches its manager
  through the handler.
- **An end-to-end `subscribeDataEvent` test** the plan did not list: a request against an
  ingestion endpoint nothing listens on is answered once, with the waiting job's reject, and its
  stream ended. It passes without the latch fix, since the client was then answered once by the
  queued job; the two observer tests are what pin the latch.
- **D10 enqueues no error job while the acknowledgment is awaited** (PR #341 review). The plan
  had `onError()` and `onCompleted()` count the latch down and then enqueue their job as before,
  with the client "answered once, by whichever of two paths runs first". With the latch released
  the two paths run at once on two workers, both pass `safeToSendResponse()` before either sets
  the flag, and the client is sent a reject and an error. The end-to-end test failed that way on
  every run made by itself. The waiting `SubscribeDataEventJob` is now the only reporter in that
  state; after the first response the job is enqueued as before.
- **The same holds for an exceptional first response** (second PR #341 review). `onNext()` has
  always released the latch and enqueued a job for the ingestion service's reject, the usual way
  a subscription fails (a PV not in the archive), with the same two reporters; the defect is
  older than this ticket and D10 cited it as the model. Measured against an ingestion stub that
  rejects: 29 of 30 subscriptions were sent a reject and then an error. `onNext()` now enqueues
  no job for that first response. Its test starts the subscriptions one at a time: started
  together they occupy the workers, the second reporter's job waits in the queue until the
  reject has shut the monitor down, and the test passes without the fix.
- **The discard path guards its steps with `catch (Throwable)`** and sends a fatal error to the
  exit hook (PR #341 review), as the worker's catch does; it caught `RuntimeException` only.
- **Each regression test was run with the fix disabled** (the worker's release and status steps,
  and the latch release). 11 failed, each by its own timeout or missing step, and none for
  another reason. The bidi cursor close was disabled separately and its test failed on the
  missing `close()`.
